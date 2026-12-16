package checkpointstore_test

import (
	"context"
	"errors"
	"testing"

	pgcheckpointstore "github.com/go-estoria/estoria-contrib/postgres/checkpointstore"
	"github.com/go-estoria/estoria-contrib/postgres/pgxtx"
	"github.com/go-estoria/estoria/projection"
	"github.com/go-estoria/estoria/projection/checkpointstore"
	"github.com/jackc/pgx/v5"
)

type ctxKey struct{}

func TestCheckpointStore_Integration_TransactionContext(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)

	ctx := context.WithValue(t.Context(), ctxKey{}, "marker")

	tx, err := env.store.Begin(ctx)
	if err != nil {
		t.Fatalf("beginning transaction: %v", err)
	}

	t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })

	if got := tx.Context().Value(ctxKey{}); got != "marker" {
		t.Errorf("want a context derived from the one passed to Begin, got value %v", got)
	}

	pgTx, ok := pgxtx.FromContext(tx.Context())
	if !ok {
		t.Fatal("want the pgx transaction on the transaction's context, got none")
	}

	if _, err := pgTx.Exec(t.Context(), `SELECT 1`); err != nil {
		t.Fatalf("querying through the transaction: %v", err)
	}

	if _, ok := pgxtx.FromContext(t.Context()); ok {
		t.Error("want no transaction on the context passed to Begin")
	}
}

func TestCheckpointStore_Integration_BeginHonorsContext(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if tx, err := env.store.Begin(ctx); err == nil {
		_ = tx.Rollback(t.Context())

		t.Error("want an error beginning a transaction on a canceled context, got nil")
	}
}

// A commit the server refuses ends the transaction, and Rollback must still
// report success: the processor defers it unconditionally. A transaction that
// cannot commit may also refuse the checkpoint save; the commit must fail
// either way.
func TestCheckpointStore_Integration_RollbackAfterFailedCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	env := newTxEnv(t)

	for _, tc := range []struct {
		name string
		// fail leaves the transaction in a state where Commit cannot succeed.
		fail func(t *testing.T, tx pgx.Tx)
	}{
		{
			name: "deferred constraint violated at commit",
			fail: func(t *testing.T, tx pgx.Tx) {
				t.Helper()

				for range 2 {
					if _, err := tx.Exec(t.Context(), `INSERT INTO unique_row (key) VALUES ('k')`); err != nil {
						t.Fatalf("inserting deferred-unique row: %v", err)
					}
				}
			},
		},
		{
			name: "transaction aborted by a statement error",
			fail: func(t *testing.T, tx pgx.Tx) {
				t.Helper()

				if _, err := tx.Exec(t.Context(), `INSERT INTO immediate_row (key) VALUES ('k'), ('k')`); err == nil {
					t.Fatal("want a unique violation, got nil")
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := projection.ID{Name: "failed_commit", Version: 1}

			tx, err := env.store.Begin(t.Context())
			if err != nil {
				t.Fatalf("beginning transaction: %v", err)
			}

			t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })

			pgTx, ok := pgxtx.FromContext(tx.Context())
			if !ok {
				t.Fatal("want the pgx transaction on the transaction's context")
			}

			tc.fail(t, pgTx)

			_ = tx.Save(t.Context(), id, 5)

			if err := tx.Commit(t.Context()); err == nil {
				t.Fatal("want an error committing, got nil")
			}

			if err := tx.Rollback(t.Context()); err != nil {
				t.Errorf("want nil from Rollback after a failed Commit, got %v", err)
			}

			if _, err := env.store.Load(t.Context(), id); !errors.Is(err, checkpointstore.ErrCheckpointNotFound) {
				t.Errorf("want ErrCheckpointNotFound after a failed commit, got %v", err)
			}

			if n := env.count(t, `SELECT count(*) FROM unique_row`); n != 0 {
				t.Errorf("want no rows after a failed commit, got %d", n)
			}

			if _, err := env.pool.Exec(t.Context(), `SELECT 1`); err != nil {
				t.Errorf("want a usable pool after a failed commit, got %v", err)
			}

			if acquired := env.pool.Stat().AcquiredConns(); acquired != 0 {
				t.Errorf("want every connection returned to the pool, got %d acquired", acquired)
			}
		})
	}
}

func TestCheckpointStore_Integration_WithTxOptions(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Parallel()

	for _, tc := range []struct {
		name string
		opts []pgcheckpointstore.Option
		want string
	}{
		{name: "default", want: "read committed"},
		{
			name: "serializable",
			opts: []pgcheckpointstore.Option{pgcheckpointstore.WithTxOptions(pgx.TxOptions{IsoLevel: pgx.Serializable})},
			want: "serializable",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newTxEnv(t, tc.opts...)

			tx, err := env.store.Begin(t.Context())
			if err != nil {
				t.Fatalf("beginning transaction: %v", err)
			}

			t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })

			pgTx, ok := pgxtx.FromContext(tx.Context())
			if !ok {
				t.Fatal("want the pgx transaction on the transaction's context, got none")
			}

			var got string
			if err := pgTx.QueryRow(t.Context(), `SHOW transaction_isolation`).Scan(&got); err != nil {
				t.Fatalf("reading isolation level: %v", err)
			}

			if got != tc.want {
				t.Errorf("want isolation level %q, got %q", tc.want, got)
			}
		})
	}
}
