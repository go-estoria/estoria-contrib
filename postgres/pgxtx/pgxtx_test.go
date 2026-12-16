package pgxtx_test

import (
	"context"
	"testing"

	"github.com/go-estoria/estoria-contrib/postgres/pgxtx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// fakeTx satisfies pgx.Tx through the embedded nil interface; the tests never
// call it, so only its identity matters.
type fakeTx struct {
	pgx.Tx
}

type fakeExecutor struct{}

func (fakeExecutor) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (fakeExecutor) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, nil }

func (fakeExecutor) QueryRow(context.Context, string, ...any) pgx.Row { return nil }

func TestFromContext_RoundTripsThroughWithTx(t *testing.T) {
	t.Parallel()

	tx := &fakeTx{}

	got, ok := pgxtx.FromContext(pgxtx.WithTx(t.Context(), tx))
	if !ok {
		t.Fatal("want a transaction on the context, got none")
	}

	if got != pgx.Tx(tx) {
		t.Errorf("want the transaction passed to WithTx, got %v", got)
	}
}

func TestFromContext_ReportsAbsenceForNilTransaction(t *testing.T) {
	t.Parallel()

	if tx, ok := pgxtx.FromContext(pgxtx.WithTx(t.Context(), nil)); ok || tx != nil {
		t.Errorf("want no transaction after WithTx with nil, got %v, %t", tx, ok)
	}
}

func TestFromContext_ReportsAbsence(t *testing.T) {
	t.Parallel()

	if tx, ok := pgxtx.FromContext(t.Context()); ok || tx != nil {
		t.Errorf("want no transaction on a bare context, got %v, %t", tx, ok)
	}
}

func TestExecutorFrom(t *testing.T) {
	t.Parallel()

	tx := &fakeTx{}
	fallback := fakeExecutor{}

	t.Run("returns the transaction when present", func(t *testing.T) {
		t.Parallel()

		got := pgxtx.ExecutorFrom(pgxtx.WithTx(t.Context(), tx), fallback)
		if got != pgxtx.Executor(tx) {
			t.Errorf("want the context's transaction, got %v", got)
		}
	})

	t.Run("returns the fallback otherwise", func(t *testing.T) {
		t.Parallel()

		got := pgxtx.ExecutorFrom(t.Context(), fallback)
		if got != pgxtx.Executor(fallback) {
			t.Errorf("want the fallback, got %v", got)
		}
	})
}
