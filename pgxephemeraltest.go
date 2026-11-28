package pgxephemeraltest

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/internaltesting"
)

var (
	_ Executor = (*pgx.Conn)(nil)
	_ Executor = (*pgxpool.Pool)(nil)
)

var DefaultCleanupTimeout = time.Second * 15 //nolint:gochecknoglobals

// Executor is an interface common to pgx.Conn and pgxpool.Pool.
type Executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error)
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
	Begin(context.Context) (pgx.Tx, error)
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

// FactoryOption is an option to configure PoolFactory and TxFactory.
type FactoryOption func(*factoryOptions)

// WithCleanupTimeout sets the timeout for cleaning up a database after
// a test is complete.
func WithCleanupTimeout(timeout time.Duration) FactoryOption {
	return func(config *factoryOptions) { config.cleanupTimeout = timeout }
}

// WithKeepDatabaseOnFailure controls whether a failed test's database is kept
// for debugging. The default is true; setting it to false drops the database.
func WithKeepDatabaseOnFailure(keep bool) FactoryOption {
	return func(config *factoryOptions) { config.shouldKeepDatabaseOnFailure = keep }
}

// WithLazyInitialization controls whether PoolFactory template initialization is
// deferred until the first Pool call, using the test's context. The default is
// false (eager). Derived factories inherit this setting unless overridden.
// It has no effect on TxFactory.
func WithLazyInitialization(lazy bool) FactoryOption {
	return func(config *factoryOptions) { config.isLazyInit = lazy }
}

// WithMaintenancePool enables reuse of up to maxConns connections to the
// maintenance database. Zero (the default) opens a connection per operation.
// Set this on the root PoolFactory; derived factories share the same pool and
// cannot change its size. Close the root after all tests using it have cleaned
// up. This option does not affect test pools or TxFactory.
func WithMaintenancePool(maxConns int32) FactoryOption {
	return func(config *factoryOptions) { config.maintenanceMaxConns = maxConns }
}

// assertNoError is a helper function that asserts that an error is nil.
func assertNoError(t internaltesting.TB, err error, m ...string) {
	t.Helper()

	if err != nil {
		m := strings.Join(m, " ")
		if m != "" {
			err = fmt.Errorf("%s: %w", m, err)
		}

		t.Fatal(err)
	}
}
