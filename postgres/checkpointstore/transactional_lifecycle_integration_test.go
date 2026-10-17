package checkpointstore_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-estoria/estoria-contrib/postgres/pgxtx"
	"github.com/go-estoria/estoria/eventstore"
	"github.com/go-estoria/estoria/projection"
	"github.com/go-estoria/estoria/projection/lifecycle"
	"github.com/go-estoria/estoria/projection/processor"
	"github.com/jackc/pgx/v5"
)

// txExecHandler is txHandler for a handler that needs only the Executor surface.
func txExecHandler(fn func(tx pgxtx.Executor, event *eventstore.Event) error) projection.EventHandler {
	return txHandler(func(tx pgx.Tx, event *eventstore.Event) error { return fn(tx, event) })
}

// Case 7: a lifecycle rebuild over transactional checkpoints and a Postgres
// read model is not certified while the head window's commit is held, and is
// certified and promotable once the commit completes. A cadence above the
// stream length keeps the whole replay in one window, which the head commits.
func TestCheckpointStore_Integration_LifecycleCertifiesAfterCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	const domainEvents = 3

	env := newTxEnv(t)
	events := newEventStore(t, domainEvents)
	target := projection.ID{Name: "orders", Version: 1}
	table := fmt.Sprintf("%s_v%d", target.Name, target.Version)

	orchestrator, err := lifecycle.NewOrchestrator(lifecycle.Config{
		Events:      events,
		Checkpoints: env.store,
		Handler: func(id projection.ID) (projection.EventHandler, error) {
			return txExecHandler(func(tx pgxtx.Executor, event *eventstore.Event) error {
				if event.StreamID.Type == lifecycle.StreamType {
					return nil
				}

				_, err := tx.Exec(t.Context(),
					`INSERT INTO held_row (projection, position) VALUES ($1, $2)`, table, *event.GlobalPosition)

				return err
			}), nil
		},
		LifecycleEvents: events,
	},
		lifecycle.WithProcessorOptions(
			processor.WithPollInterval(2*time.Millisecond),
			processor.WithTransactionalCheckpoints(),
			processor.WithCheckpointEvery(1000),
		),
		lifecycle.WithReconcileInterval(10*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("creating orchestrator: %v", err)
	}

	release := env.holdCommits(t)

	rebuild, err := orchestrator.Begin(t.Context(), target.Name, "initial build")
	if err != nil {
		t.Fatalf("beginning rebuild: %v", err)
	}

	runCtx, cancel := context.WithCancel(t.Context())

	runDone := make(chan error, 1)
	runFinished := make(chan struct{})

	go func() {
		defer close(runFinished)

		runDone <- rebuild.Run(runCtx)
	}()

	t.Cleanup(func() {
		cancel()

		select {
		case <-runFinished:
		case <-time.After(closeTimeout):
			t.Error("timed out waiting for the rebuild to stop")
		}
	})

	env.waitBlocked(t, 1)

	for range 30 {
		if phase := rebuild.State().Attempt.Phase; phase == lifecycle.PhaseCaughtUp || phase == lifecycle.PhasePromoted {
			t.Fatalf("want the rebuild uncertified while the head commit is held, got phase %s", phase)
		}

		time.Sleep(10 * time.Millisecond)
	}

	if err := rebuild.Promote(t.Context()); err == nil {
		t.Errorf("want Promote refused while the head commit is held, got %v", err)
	}

	if n := env.count(t, `SELECT count(*) FROM held_row WHERE projection = $1`, table); n != 0 {
		t.Errorf("want the read model invisible before commit, got %d rows", n)
	}

	if _, ok := env.checkpointPosition(t, target); ok {
		t.Error("want no checkpoint before commit")
	}

	release()
	waitFor(t, func() bool { return rebuild.State().Attempt.Phase == lifecycle.PhaseCaughtUp })

	if n := env.count(t, `SELECT count(*) FROM held_row WHERE projection = $1`, table); n != domainEvents {
		t.Errorf("want %d read model rows once certified, got %d", domainEvents, n)
	}

	if _, ok := env.checkpointPosition(t, target); !ok {
		t.Error("want a durable checkpoint once certified")
	}

	if err := rebuild.Promote(t.Context()); err != nil {
		t.Fatalf("promoting the certified rebuild: %v", err)
	}

	if phase := rebuild.State().Attempt.Phase; phase != lifecycle.PhasePromoted {
		t.Errorf("want phase %s after promotion, got %s", lifecycle.PhasePromoted, phase)
	}

	cancel()

	if err := waitDone(t, runDone); !errors.Is(err, context.Canceled) {
		t.Fatalf("want Run to return the context's error on cancellation, got %v", err)
	}
}
