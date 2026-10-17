package checkpointstore_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pgcheckpointstore "github.com/go-estoria/estoria-contrib/postgres/checkpointstore"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

const (
	templateDatabase = "estoria_template"
	closeTimeout     = 15 * time.Second
)

// The package shares one Postgres container, started by the first test that
// needs a database. Each test gets its own database cloned from a template that
// already holds the schema, so tests are isolated from one another, including
// in their advisory locks, which are per database.
var (
	harnessOnce      sync.Once
	errHarness       error
	harnessContainer testcontainers.Container
	harnessConfig    *pgxpool.Config
	harnessAdmin     *pgxpool.Pool
	cloneMu          sync.Mutex
	databaseCount    atomic.Int64
)

func TestMain(m *testing.M) {
	code := m.Run()

	if harnessAdmin != nil {
		closeBounded(harnessAdmin)
	}

	if harnessContainer != nil {
		if err := testcontainers.TerminateContainer(harnessContainer); err != nil {
			fmt.Fprintf(os.Stderr, "terminating Postgres container: %v\n", err)

			if code == 0 {
				code = 1
			}
		}
	}

	os.Exit(code)
}

// testDatabase is a database private to one test.
type testDatabase struct {
	pool *pgxpool.Pool

	// holdKey is the advisory lock key the database's commit-hold trigger waits on.
	holdKey int64
}

// newDatabase returns a fresh database cloned from the template, with a pool
// that is closed, bounded, when the test ends.
func newDatabase(t *testing.T) *testDatabase {
	t.Helper()

	harnessOnce.Do(func() { errHarness = startHarness() })

	if errHarness != nil {
		t.Fatalf("starting Postgres: %v", errHarness)
	}

	n := databaseCount.Add(1)
	name := fmt.Sprintf("t_%d", n)

	cloneDatabase(t, name)

	if _, err := harnessAdmin.Exec(t.Context(),
		fmt.Sprintf(`ALTER DATABASE %s SET app.hold_key = '%d'`, name, n)); err != nil {
		t.Fatalf("setting the hold key: %v", err)
	}

	cfg := harnessConfig.Copy()
	cfg.ConnConfig.Database = name

	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatalf("creating pool for %s: %v", name, err)
	}

	t.Cleanup(func() {
		if !closeBounded(pool) {
			t.Errorf("pool for %s did not close: a connection is still acquired", name)
		}
	})

	return &testDatabase{pool: pool, holdKey: n}
}

// cloneDatabase creates name from the template, retrying while the server still
// counts the template's last connection.
func cloneDatabase(t *testing.T, name string) {
	t.Helper()

	cloneMu.Lock()
	defer cloneMu.Unlock()

	deadline := time.Now().Add(closeTimeout)

	for {
		_, err := harnessAdmin.Exec(t.Context(), fmt.Sprintf(`CREATE DATABASE %s TEMPLATE %s`, name, templateDatabase))
		if err == nil {
			return
		}

		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "55006" || time.Now().After(deadline) {
			t.Fatalf("creating database %s: %v", name, err)
		}

		time.Sleep(20 * time.Millisecond)
	}
}

// closeBounded closes the pool, reporting false if it was still open after
// closeTimeout, as it is when a connection is never released.
func closeBounded(pool *pgxpool.Pool) bool {
	closed := make(chan struct{})

	go func() {
		pool.Close()
		close(closed)
	}()

	select {
	case <-closed:
		return true
	case <-time.After(closeTimeout):
		return false
	}
}

func startHarness() error {
	ctx := context.Background()

	container, err := postgres.Run(ctx, "postgres:17",
		postgres.WithUsername("username"),
		postgres.WithPassword("password"),
		postgres.WithDatabase("estoria"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return fmt.Errorf("starting container: %w", err)
	}

	harnessContainer = container

	connStr, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return fmt.Errorf("getting connection string: %w", err)
	}

	harnessConfig, err = pgxpool.ParseConfig(connStr)
	if err != nil {
		return fmt.Errorf("parsing connection string: %w", err)
	}

	harnessAdmin, err = pgxpool.NewWithConfig(ctx, harnessConfig)
	if err != nil {
		return fmt.Errorf("creating admin pool: %w", err)
	}

	if _, err := harnessAdmin.Exec(ctx, `CREATE DATABASE `+templateDatabase); err != nil {
		return fmt.Errorf("creating template database: %w", err)
	}

	templateConfig := harnessConfig.Copy()
	templateConfig.ConnConfig.Database = templateDatabase

	templatePool, err := pgxpool.NewWithConfig(ctx, templateConfig)
	if err != nil {
		return fmt.Errorf("creating template pool: %w", err)
	}

	defer closeBounded(templatePool)

	store, err := pgcheckpointstore.New(templatePool)
	if err != nil {
		return fmt.Errorf("creating checkpoint store: %w", err)
	}

	for _, stmt := range strings.Split(templateSchema, ";;") {
		if _, err := templatePool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("setting up template database: %w", err)
		}
	}

	if _, err := templatePool.Exec(ctx, store.Schema()); err != nil {
		return fmt.Errorf("creating checkpoint table: %w", err)
	}

	return nil
}
