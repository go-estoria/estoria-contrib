package checkpointstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	pgcheckpointstore "github.com/go-estoria/estoria-contrib/postgres/checkpointstore"
	"github.com/go-estoria/estoria/eventstore"
	esmemory "github.com/go-estoria/estoria/eventstore/memory"
	"github.com/go-estoria/estoria/projection"
	"github.com/go-estoria/estoria/projection/processor"
	"github.com/go-estoria/estoria/typeid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	waitTimeout = 15 * time.Second
	shortPoll   = 5 * time.Millisecond
)

// txEnv is a Postgres database holding the checkpoint table and the tables the
// transactional tests' handlers write to.
type txEnv struct {
	pool    *pgxpool.Pool
	store   *pgcheckpointstore.CheckpointStore
	holdKey int64
}

// templateSchema holds the statements, separated by ";;", that every test
// database starts with, besides the default checkpoint table:
//
//   - fold_row(projection, position): rows a handler writes, keyed by both.
//   - unique_row(key): deferred-unique, so a duplicate fails at commit.
//   - immediate_row(key): immediate-unique, so a duplicate fails at statement.
//   - held_row(projection, position): fold_row-shaped, with a deferred trigger
//     that waits on the database's hold key when its transaction commits.
const templateSchema = `CREATE TABLE fold_row (projection text NOT NULL, position bigint NOT NULL, note text NOT NULL DEFAULT '', PRIMARY KEY (projection, position));;
CREATE TABLE unique_row (key text NOT NULL, CONSTRAINT unique_row_key UNIQUE (key) DEFERRABLE INITIALLY DEFERRED);;
CREATE TABLE immediate_row (key text PRIMARY KEY);;
CREATE TABLE held_row (projection text NOT NULL, position bigint NOT NULL, PRIMARY KEY (projection, position));;
CREATE FUNCTION hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	PERFORM pg_advisory_xact_lock(current_setting('app.hold_key')::bigint);
	RETURN NULL;
END $$;;
CREATE CONSTRAINT TRIGGER held_row_hold AFTER INSERT ON held_row
	DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_commit()`

// newTxEnv returns a database of its own, with a checkpoint store over it
// configured by opts.
func newTxEnv(t *testing.T, opts ...pgcheckpointstore.Option) *txEnv {
	t.Helper()

	db := newDatabase(t)

	store, err := pgcheckpointstore.New(db.pool, opts...)
	if err != nil {
		t.Fatalf("creating checkpoint store: %v", err)
	}

	if _, err := db.pool.Exec(t.Context(), store.Schema()); err != nil {
		t.Fatalf("creating checkpoint table: %v", err)
	}

	return &txEnv{pool: db.pool, store: store, holdKey: db.holdKey}
}

// holdCommits makes every commit of a transaction that wrote to held_row wait
// until the returned release function runs.
func (e *txEnv) holdCommits(t *testing.T) (release func()) {
	t.Helper()

	conn, err := e.pool.Acquire(t.Context())
	if err != nil {
		t.Fatalf("acquiring connection to hold commits: %v", err)
	}

	if _, err := conn.Exec(t.Context(), `SELECT pg_advisory_lock($1)`, e.holdKey); err != nil {
		conn.Release()
		t.Fatalf("taking the hold lock: %v", err)
	}

	released := false
	release = func() {
		if released {
			return
		}

		released = true

		defer conn.Release()

		if _, err := conn.Exec(context.WithoutCancel(t.Context()), `SELECT pg_advisory_unlock($1)`, e.holdKey); err != nil {
			t.Errorf("releasing the hold lock: %v", err)
		}
	}

	t.Cleanup(release)

	return release
}

// waitBlocked waits until n backends are blocked on a lock.
func (e *txEnv) waitBlocked(t *testing.T, n int) {
	t.Helper()

	waitFor(t, func() bool {
		var blocked int
		if err := e.pool.QueryRow(t.Context(),
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`,
		).Scan(&blocked); err != nil {
			t.Fatalf("counting blocked backends: %v", err)
		}

		return blocked >= n
	})
}

func (e *txEnv) count(t *testing.T, query string, args ...any) int {
	t.Helper()

	var n int
	if err := e.pool.QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatalf("counting rows with %q: %v", query, err)
	}

	return n
}

// checkpointPosition returns the committed checkpoint position, or false if
// the projection has no committed checkpoint.
func (e *txEnv) checkpointPosition(t *testing.T, id projection.ID) (int64, bool) {
	t.Helper()

	var position int64

	err := e.pool.QueryRow(t.Context(),
		`SELECT position FROM projection_checkpoint WHERE projection_name = $1 AND projection_version = $2`,
		id.Name, id.Version,
	).Scan(&position)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false
	} else if err != nil {
		t.Fatalf("reading checkpoint for %s: %v", id, err)
	}

	return position, true
}

func newEventStore(t *testing.T, n int) *esmemory.EventStore {
	t.Helper()

	store, err := esmemory.NewEventStore()
	if err != nil {
		t.Fatalf("creating event store: %v", err)
	}

	events := make([]*eventstore.WritableEvent, 0, n)
	for range n {
		events = append(events, &eventstore.WritableEvent{Type: "foldtest", Data: []byte(`{}`)})
	}

	if _, err := store.AppendStream(t.Context(), typeid.NewV4("foldtest"), events, eventstore.AppendStreamOptions{}); err != nil {
		t.Fatalf("appending %d events: %v", n, err)
	}

	return store
}

func newTxProcessor(
	t *testing.T,
	events eventstore.GlobalReader,
	env *txEnv,
	id projection.ID,
	handler projection.EventHandler,
	opts ...processor.Option,
) *processor.Processor {
	t.Helper()

	p, err := processor.New(events, env.store, id, handler,
		append([]processor.Option{
			processor.WithPollInterval(shortPoll),
			processor.WithTransactionalCheckpoints(),
		}, opts...)...)
	if err != nil {
		t.Fatalf("creating processor: %v", err)
	}

	return p
}

// run starts the processor in the background. The returned channel receives
// Run's result exactly once. At cleanup the processor is canceled and joined, so
// the pool is never closed under a running processor.
func run(t *testing.T, p *processor.Processor) (context.CancelFunc, <-chan error) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	finished := make(chan struct{})

	go func() {
		defer close(finished)

		done <- p.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()

		select {
		case <-finished:
		case <-time.After(closeTimeout):
			t.Error("timed out waiting for the processor to stop")
		}
	})

	return cancel, done
}

// runToEnd runs the processor until Run returns on its own and returns its
// error, failing the test if it keeps running.
func runToEnd(t *testing.T, p *processor.Processor) error {
	t.Helper()

	_, done := run(t, p)

	return waitDone(t, done)
}

func waitDone(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for Run to return")

		return nil
	}
}

func waitCaughtUp(t *testing.T, p *processor.Processor) {
	t.Helper()

	select {
	case <-p.CaughtUp():
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for the processor to catch up")
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(waitTimeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for condition")
		}

		time.Sleep(5 * time.Millisecond)
	}
}
