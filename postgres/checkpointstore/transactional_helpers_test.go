package checkpointstore_test

import (
	"testing"

	pgcheckpointstore "github.com/go-estoria/estoria-contrib/postgres/checkpointstore"
	"github.com/jackc/pgx/v5/pgxpool"
)

// txEnv is a Postgres database holding the checkpoint table and the tables the
// transactional tests write to.
type txEnv struct {
	pool  *pgxpool.Pool
	store *pgcheckpointstore.CheckpointStore
}

// newTxEnv starts a Postgres container with the checkpoint table and these
// tables:
//
//   - unique_row(key): deferred-unique, so a duplicate fails at commit.
//   - immediate_row(key): immediate-unique, so a duplicate fails at statement.
func newTxEnv(t *testing.T, opts ...pgcheckpointstore.Option) *txEnv {
	t.Helper()

	pool, err := createPostgresContainer(t)
	if err != nil {
		t.Fatalf("failed to create Postgres container: %v", err)
	}

	store, err := pgcheckpointstore.New(pool, opts...)
	if err != nil {
		t.Fatalf("creating checkpoint store: %v", err)
	}

	for _, stmt := range []string{
		store.Schema(),
		`CREATE TABLE unique_row (key text NOT NULL, CONSTRAINT unique_row_key UNIQUE (key) DEFERRABLE INITIALLY DEFERRED)`,
		`CREATE TABLE immediate_row (key text PRIMARY KEY)`,
	} {
		if _, err := pool.Exec(t.Context(), stmt); err != nil {
			t.Fatalf("setting up database: %v", err)
		}
	}

	return &txEnv{pool: pool, store: store}
}

func (e *txEnv) count(t *testing.T, query string, args ...any) int {
	t.Helper()

	var n int
	if err := e.pool.QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatalf("counting rows with %q: %v", query, err)
	}

	return n
}
