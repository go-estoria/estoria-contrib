// Package pgxtx carries a pgx transaction on a context, so a projection
// handler can find the transaction a transactional checkpoint store opened for
// its checkpoint window.
package pgxtx

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type txKey struct{}

// FromContext returns the transaction a TransactionalStore placed on ctx.
func FromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(pgx.Tx)

	return tx, ok && tx != nil
}

// An Executor is the pgx surface both *pgxpool.Pool and pgx.Tx satisfy.
type Executor interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ExecutorFrom returns the transaction on ctx when present, else fallback. A
// handler whose correctness requires the transaction should use FromContext
// and fail when it is absent.
func ExecutorFrom(ctx context.Context, fallback Executor) Executor {
	if tx, ok := FromContext(ctx); ok {
		return tx
	}

	return fallback
}

// WithTx returns ctx carrying tx. It is for TransactionalStore implementations
// and tests, not for handlers.
func WithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, txKey{}, tx)
}
