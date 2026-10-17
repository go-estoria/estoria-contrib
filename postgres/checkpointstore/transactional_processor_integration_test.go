package checkpointstore_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-estoria/estoria"
	"github.com/go-estoria/estoria-contrib/postgres/pgxtx"
	"github.com/go-estoria/estoria/eventstore"
	"github.com/go-estoria/estoria/projection"
	"github.com/go-estoria/estoria/projection/processor"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	errHandler       = errors.New("handler failed")
	errNoTransaction = errors.New("handler requires a transactional processor")
)

// txHandler adapts fn to a handler that runs with the window's transaction and
// fails when there is none.
func txHandler(fn func(tx pgx.Tx, event *eventstore.Event) error) projection.EventHandler {
	return projection.EventHandlerFunc(func(ctx context.Context, event *eventstore.Event) error {
		tx, ok := pgxtx.FromContext(ctx)
		if !ok {
			return errNoTransaction
		}

		return fn(tx, event)
	})
}

func insertFoldRow(ctx context.Context, tx pgxtx.Executor, id projection.ID, event *eventstore.Event) error {
	_, err := tx.Exec(ctx, `INSERT INTO fold_row (projection, position) VALUES ($1, $2)`, id.Name, *event.GlobalPosition)

	return err
}

// Case 1: a window's projection row and its checkpoint commit together or not
// at all, and no other connection sees either before the commit. A deferred
// unique constraint makes the server refuse the commit after the checkpoint
// save has succeeded, and a deferred trigger holds the commit open with both
// the handler's write and the checkpoint save executed.
func TestCheckpointStore_Integration_WindowAtomicity(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)

	t.Run("a handler error rolls back its window and leaves earlier checkpoints", func(t *testing.T) {
		id := projection.ID{Name: "rolled_back", Version: 1}
		events := newEventStore(t, 2)

		var (
			handled   int
			committed int64
		)

		p := newTxProcessor(t, events, env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
			handled++

			if err := insertFoldRow(t.Context(), tx, id, event); err != nil {
				return err
			}

			if handled == 1 {
				committed = *event.GlobalPosition

				return nil
			}

			return errHandler
		}))

		if err := runToEnd(t, p); !errors.Is(err, errHandler) {
			t.Fatalf("want Run to return the handler error, got %v", err)
		}

		if positions := queryPositions(t, env, id); !slices.Equal(positions, []int64{committed}) {
			t.Errorf("want only the first event's row %d to persist, got %v", committed, positions)
		}

		if position, ok := env.checkpointPosition(t, id); !ok || position != committed {
			t.Errorf("want the checkpoint to stay at the first event's position %d, got %d (present: %t)", committed, position, ok)
		}
	})

	t.Run("a commit the server refuses persists neither", func(t *testing.T) {
		id := projection.ID{Name: "refused", Version: 1}
		events := newEventStore(t, 1)

		var handled atomic.Bool

		p := newTxProcessor(t, events, env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
			if err := insertFoldRow(t.Context(), tx, id, event); err != nil {
				return err
			}

			if _, err := tx.Exec(t.Context(), `INSERT INTO unique_row (key) VALUES ('refused'), ('refused')`); err != nil {
				return err
			}

			handled.Store(true)

			return nil
		}))

		err := runToEnd(t, p)
		if err == nil || errors.Is(err, errNoTransaction) {
			t.Fatalf("want Run to return the commit error, got %v", err)
		}

		if !handled.Load() {
			t.Error("want the handler to have returned nil for the event, so the failure is the commit's")
		}

		if !strings.Contains(err.Error(), "committing checkpoint") {
			t.Errorf("want the error wrapped as a commit failure, got %v", err)
		}

		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Errorf("want a unique violation from the commit, got %v", err)
		}

		if n := env.count(t, `SELECT count(*) FROM fold_row WHERE projection = $1`, id.Name); n != 0 {
			t.Errorf("want no projection rows after a refused commit, got %d", n)
		}

		if _, ok := env.checkpointPosition(t, id); ok {
			t.Error("want no checkpoint after a refused commit")
		}

		select {
		case <-p.CaughtUp():
			t.Error("want CaughtUp to stay open after a refused commit")
		default:
		}
	})

	t.Run("a commit publishes both, and not before it completes", func(t *testing.T) {
		id := projection.ID{Name: "committed", Version: 1}
		events := newEventStore(t, 1)
		release := env.holdCommits(t)

		p := newTxProcessor(t, events, env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
			_, err := tx.Exec(t.Context(), `INSERT INTO held_row (projection, position) VALUES ($1, $2)`, id.Name, *event.GlobalPosition)

			return err
		}))

		_, done := run(t, p)

		env.waitBlocked(t, 1)

		if n := env.count(t, `SELECT count(*) FROM held_row WHERE projection = $1`, id.Name); n != 0 {
			t.Errorf("want the projection row invisible before commit, got %d", n)
		}

		if _, ok := env.checkpointPosition(t, id); ok {
			t.Error("want the checkpoint invisible before commit")
		}

		select {
		case <-p.CaughtUp():
			t.Error("want CaughtUp to stay open while the commit is held")
		default:
		}

		release()
		waitCaughtUp(t, p)

		if n := env.count(t, `SELECT count(*) FROM held_row WHERE projection = $1`, id.Name); n != 1 {
			t.Errorf("want one projection row after commit, got %d", n)
		}

		if position, ok := env.checkpointPosition(t, id); !ok || position != p.CaughtUpPosition() {
			t.Errorf("want the checkpoint at %d after commit, got %d (present: %t)", p.CaughtUpPosition(), position, ok)
		}

		select {
		case err := <-done:
			t.Fatalf("want Run to keep running, got %v", err)
		default:
		}
	})
}

// Case 2: an event reads, through the transaction, what an earlier event of
// the same window wrote, across a batch boundary.
func TestCheckpointStore_Integration_ReadYourWritesAcrossBatches(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)
	id := projection.ID{Name: "read_your_writes", Version: 1}
	events := newEventStore(t, 2)

	var (
		mu         sync.Mutex
		handled    int
		sawInTx    int
		sawOnPool  int
		observeErr error
	)

	p := newTxProcessor(t, events, env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
		mu.Lock()
		defer mu.Unlock()

		handled++
		if handled == 1 {
			return insertFoldRow(t.Context(), tx, id, event)
		}

		if err := tx.QueryRow(t.Context(), `SELECT count(*) FROM fold_row WHERE projection = $1`, id.Name).Scan(&sawInTx); err != nil {
			observeErr = err

			return err
		}

		if err := env.pool.QueryRow(t.Context(), `SELECT count(*) FROM fold_row WHERE projection = $1`, id.Name).Scan(&sawOnPool); err != nil {
			observeErr = err

			return err
		}

		return insertFoldRow(t.Context(), tx, id, event)
	}),
		processor.WithCheckpointEvery(2),
		processor.WithBatchSize(1),
	)

	cancel, done := run(t, p)
	waitCaughtUp(t, p)
	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()

	if observeErr != nil {
		t.Fatalf("observing from the second event: %v", observeErr)
	}

	if handled != 2 {
		t.Fatalf("want 2 events handled, got %d", handled)
	}

	if sawInTx != 1 {
		t.Errorf("want the second event to read the first event's row through the transaction, saw %d rows", sawInTx)
	}

	if sawOnPool != 0 {
		t.Errorf("want the first event's row invisible on the pool mid-window, saw %d rows", sawOnPool)
	}

	if n := env.count(t, `SELECT count(*) FROM fold_row WHERE projection = $1`, id.Name); n != 2 {
		t.Errorf("want both rows committed, got %d", n)
	}
}

// Case 3: after a real SQL error under continue-on-error, the aborted
// transaction is discarded, the skipped position is checkpointed in a fresh
// one, and the next event processes normally.
func TestCheckpointStore_Integration_ContinueAfterSQLError(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)
	id := projection.ID{Name: "continue_after_error", Version: 1}
	events := newEventStore(t, 3)

	var handled []int64

	p := newTxProcessor(t, events, env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
		handled = append(handled, *event.GlobalPosition)
		if err := insertFoldRow(t.Context(), tx, id, event); err != nil {
			return err
		}

		if len(handled) == 2 {
			_, err := tx.Exec(t.Context(), `INSERT INTO immediate_row (key) VALUES ('dup'), ('dup')`)

			return err
		}

		return nil
	}),
		processor.WithContinueOnHandlerError(true),
	)

	cancel, done := run(t, p)
	waitCaughtUp(t, p)
	cancel()

	if err := waitDone(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("want Run to stop only on cancellation, got %v", err)
	}

	if len(handled) != 3 {
		t.Fatalf("want 3 events handled, got %v", handled)
	}

	if positions := queryPositions(t, env, id); !slices.Equal(positions, []int64{handled[0], handled[2]}) {
		t.Errorf("want rows for the first and third events %d and %d, got positions %v", handled[0], handled[2], positions)
	}

	if n := env.count(t, `SELECT count(*) FROM immediate_row`); n != 0 {
		t.Errorf("want the failed event's writes rolled back, got %d rows", n)
	}

	if position, ok := env.checkpointPosition(t, id); !ok || position != p.CaughtUpPosition() {
		t.Errorf("want the checkpoint at %d, got %d (present: %t)", p.CaughtUpPosition(), position, ok)
	}
}

// Case 4: a handler panic after a write rolls the window back during
// unwinding and leaves the connection usable: an orphaned transaction would
// still hold the unique key and make a later insert of it wait.
func TestCheckpointStore_Integration_HandlerPanicRollsBack(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)
	id := projection.ID{Name: "panics", Version: 1}
	events := newEventStore(t, 1)

	p := newTxProcessor(t, events, env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
		if _, err := tx.Exec(t.Context(), `INSERT INTO immediate_row (key) VALUES ('panic')`); err != nil {
			return err
		}

		if err := insertFoldRow(t.Context(), tx, id, event); err != nil {
			return err
		}

		panic("handler panic")
	}))

	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	panicked := make(chan any, 1)

	go func() {
		defer func() { panicked <- recover() }()

		_ = p.Run(runCtx)
	}()

	select {
	case recovered := <-panicked:
		if recovered == nil {
			t.Fatal("want the handler's panic to propagate out of Run")
		}
	case <-time.After(waitTimeout):
		cancel()

		select {
		case <-panicked:
		case <-time.After(closeTimeout):
		}

		t.Fatal("timed out waiting for the handler's panic to propagate out of Run")
	}

	if n := env.count(t, `SELECT count(*) FROM fold_row WHERE projection = $1`, id.Name); n != 0 {
		t.Errorf("want no projection rows after the panic, got %d", n)
	}

	if _, ok := env.checkpointPosition(t, id); ok {
		t.Error("want no checkpoint after the panic")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	if _, err := env.pool.Exec(ctx, `INSERT INTO immediate_row (key) VALUES ('panic')`); err != nil {
		t.Errorf("want the panicked window's row lock released, got %v", err)
	}

	if acquired := env.pool.Stat().AcquiredConns(); acquired != 0 {
		t.Errorf("want every connection returned to the pool, got %d acquired", acquired)
	}
}

// Case 5: updated_at is stamped when the checkpoint is saved, not when the
// window's transaction began. A cadence above the event count makes the head's
// commit the window's only save, and the long poll interval keeps an idle
// touch from overwriting it.
func TestCheckpointStore_Integration_UpdatedAtTracksSaveTime(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	const windowDuration = 600 * time.Millisecond

	env := newTxEnv(t)
	id := projection.ID{Name: "slow_window", Version: 1}
	events := newEventStore(t, 1)

	var began time.Time

	p := newTxProcessor(t, events, env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
		if err := tx.QueryRow(t.Context(), `SELECT now()`).Scan(&began); err != nil {
			return err
		}

		time.Sleep(windowDuration)

		return insertFoldRow(t.Context(), tx, id, event)
	}),
		processor.WithCheckpointEvery(2),
		processor.WithPollInterval(time.Hour),
	)

	cancel, done := run(t, p)
	waitCaughtUp(t, p)
	cancel()
	<-done

	checkpoint, err := env.store.Load(t.Context(), id)
	if err != nil {
		t.Fatalf("loading checkpoint: %v", err)
	}

	var now time.Time
	if err := env.pool.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&now); err != nil {
		t.Fatalf("reading the database clock: %v", err)
	}

	if saved := checkpoint.UpdatedAt.Sub(began); saved < windowDuration-100*time.Millisecond {
		t.Errorf("want updated_at near the save, at least %s after Begin, got %s after", windowDuration, saved)
	}

	if checkpoint.UpdatedAt.After(now) {
		t.Errorf("want updated_at no later than %s, got %s", now, checkpoint.UpdatedAt)
	}
}

// Case 6: two processors over one projection ID are not fenced. The second
// waits for the first's row lock, commits after it, and moves the checkpoint
// backward. The first runs at a cadence above its event count, so the head's
// commit is its only save and holds the checkpoint row while the commit is held.
func TestCheckpointStore_Integration_ConcurrentProcessorsAreNotFenced(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)
	id := projection.ID{Name: "contended", Version: 1}
	release := env.holdCommits(t)

	first := newTxProcessor(t, newEventStore(t, 3), env, id, txHandler(func(tx pgx.Tx, event *eventstore.Event) error {
		_, err := tx.Exec(t.Context(), `INSERT INTO held_row (projection, position) VALUES ($1, $2)`, id.Name, *event.GlobalPosition)

		return err
	}),
		processor.WithCheckpointEvery(4),
		processor.WithPollInterval(time.Hour),
	)

	second := newTxProcessor(t, newEventStore(t, 1), env, id, txHandler(func(pgx.Tx, *eventstore.Event) error {
		return nil
	}))

	_, firstDone := run(t, first)

	env.waitBlocked(t, 1)

	_, secondDone := run(t, second)

	env.waitBlocked(t, 2)

	select {
	case <-second.CaughtUp():
		t.Fatal("want the second processor held behind the first's row lock")
	default:
	}

	release()
	waitCaughtUp(t, first)
	waitCaughtUp(t, second)

	if first.CaughtUpPosition() <= second.CaughtUpPosition() {
		t.Fatalf("want the first processor ahead of the second, got %d and %d", first.CaughtUpPosition(), second.CaughtUpPosition())
	}

	position, ok := env.checkpointPosition(t, id)
	if !ok || position != second.CaughtUpPosition() {
		t.Errorf("want the later commit to move the checkpoint back to %d, got %d (present: %t)", second.CaughtUpPosition(), position, ok)
	}

	for name, done := range map[string]<-chan error{"first": firstDone, "second": secondDone} {
		select {
		case err := <-done:
			t.Errorf("want the %s processor to keep running, got %v", name, err)
		default:
		}
	}
}

func queryPositions(t *testing.T, env *txEnv, id projection.ID) []int64 {
	t.Helper()

	rows, err := env.pool.Query(t.Context(), `SELECT position FROM fold_row WHERE projection = $1 ORDER BY position`, id.Name)
	if err != nil {
		t.Fatalf("querying projection rows: %v", err)
	}

	positions, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		t.Fatalf("collecting projection rows: %v", err)
	}

	return positions
}

// captureLogger records the messages logged at error level.
type captureLogger struct {
	mu     sync.Mutex
	errors []string
}

func (l *captureLogger) Debug(string, ...any) {}
func (l *captureLogger) Info(string, ...any)  {}
func (l *captureLogger) Warn(string, ...any)  {}

func (l *captureLogger) Error(msg string, _ ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.errors = append(l.errors, msg)
}

func (l *captureLogger) With(...any) estoria.Logger      { return l }
func (l *captureLogger) WithGroup(string) estoria.Logger { return l }

func (l *captureLogger) errorMessages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.errors...)
}

// Canceling the run while a handler statement is in flight makes pgx close the
// connection, which ends the transaction. Run stops with the context's error,
// logs no rollback failure, and returns the connection to the pool.
func TestCheckpointStore_Integration_CanceledStatementEndsCleanly(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)
	id := projection.ID{Name: "canceled_statement", Version: 1}
	events := newEventStore(t, 1)
	log := &captureLogger{}

	p := newTxProcessor(t, events, env, id, projection.EventHandlerFunc(func(ctx context.Context, _ *eventstore.Event) error {
		tx, ok := pgxtx.FromContext(ctx)
		if !ok {
			return errNoTransaction
		}

		_, err := tx.Exec(ctx, `SELECT pg_sleep(60)`)

		return err
	}), processor.WithLogger(log))

	cancel, done := run(t, p)

	waitFor(t, func() bool {
		return env.count(t, `SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND pid <> pg_backend_pid() AND query LIKE 'SELECT pg_sleep(60)%'`) > 0
	})

	cancel()

	if err := waitDone(t, done); !errors.Is(err, context.Canceled) {
		t.Errorf("want Run to return the context's error, got %v", err)
	}

	if messages := log.errorMessages(); len(messages) != 0 {
		t.Errorf("want no error logged on shutdown, got %q", messages)
	}

	waitFor(t, func() bool { return env.pool.Stat().AcquiredConns() == 0 })
}
