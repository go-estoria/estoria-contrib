package checkpointstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-estoria/estoria-contrib/postgres/pgxtx"
	"github.com/go-estoria/estoria/projection"
	"github.com/go-estoria/estoria/projection/checkpointstore"
	"github.com/jackc/pgx/v5"
)

// Begin opens a transaction on the store's pool with the options set by
// WithTxOptions. The transaction's context carries the pgx transaction for
// retrieval with pgxtx.FromContext, and its Save writes the checkpoint within
// it.
func (s *CheckpointStore) Begin(ctx context.Context) (checkpointstore.Transaction, error) {
	tx, err := s.pool.BeginTx(ctx, s.txOpts)
	if err != nil {
		return nil, fmt.Errorf("beginning transaction: %w", err)
	}

	return &transaction{
		store: s,
		tx:    tx,
		ctx:   pgxtx.WithTx(ctx, tx),
	}, nil
}

// transaction is an open pgx transaction on a CheckpointStore's pool.
type transaction struct {
	store *CheckpointStore
	tx    pgx.Tx
	ctx   context.Context //nolint:containedctx
}

// Context returns the context passed to Begin carrying the pgx transaction.
func (t *transaction) Context() context.Context {
	return t.ctx
}

// Save records position as the projection's checkpoint within the transaction.
func (t *transaction) Save(ctx context.Context, id projection.ID, position int64) error {
	return t.store.upsert(ctx, t.tx, id, position)
}

// Commit commits the transaction and returns pgx's error unchanged; an error
// does not say whether the server committed.
func (t *transaction) Commit(ctx context.Context) error {
	return t.tx.Commit(ctx)
}

// Rollback rolls the transaction back. It returns nil once the transaction has
// ended for any reason, including when its connection has been closed.
func (t *transaction) Rollback(ctx context.Context) error {
	err := t.tx.Rollback(ctx)
	if err == nil || errors.Is(err, pgx.ErrTxClosed) || t.tx.Conn().IsClosed() {
		return nil
	}

	return err
}

var _ checkpointstore.Transaction = (*transaction)(nil)
