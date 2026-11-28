package pgxephemeraltest_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.segfaultmedaddy.com/pgxephemeraltest/v2"
	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/testutil"
)

type maintenanceTracer struct {
	database     string
	connections  atomic.Int32
	pid          atomic.Uint32
	cancelUnlock atomic.Bool
}

func (tr *maintenanceTracer) TraceConnectStart(ctx context.Context, data pgx.TraceConnectStartData) context.Context {
	if data.ConnConfig.Database == tr.database {
		tr.connections.Add(1)
	}

	return ctx
}

func (*maintenanceTracer) TraceConnectEnd(context.Context, pgx.TraceConnectEndData) {}

func (tr *maintenanceTracer) TraceQueryStart(
	ctx context.Context,
	conn *pgx.Conn,
	data pgx.TraceQueryStartData,
) context.Context {
	if conn.Config().Database == tr.database {
		tr.pid.Store(conn.PgConn().PID())

		if strings.HasPrefix(data.SQL, "SELECT pg_advisory_unlock(") && tr.cancelUnlock.Swap(false) {
			ctx, cancel := context.WithCancel(ctx)
			cancel()

			return ctx
		}
	}

	return ctx
}

func (*maintenanceTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

//nolint:tparallel // Wait for the subtest's database cleanup before checking maintenance state.
func TestPoolFactory_MaintenancePool(t *testing.T) {
	t.Parallel()

	config := testutil.PoolConfig(t)
	tracer := &maintenanceTracer{database: config.ConnConfig.Database}
	config.ConnConfig.Tracer = tracer
	config.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		if !strings.HasPrefix(conn.Config().Database, pgxephemeraltest.DatabasePrefix) {
			return fmt.Errorf("test pool hook ran in the maintenance database %q", conn.Config().Database)
		}

		return nil
	}

	root, err := pgxephemeraltest.NewPoolFactory(t.Context(), config, testutil.NewKVMigrator(),
		pgxephemeraltest.WithMaintenancePool(1))
	require.NoError(t, err)
	t.Cleanup(root.Close)

	child, err := root.Derive(t.Context(), testutil.NewNoopMigrator())
	require.NoError(t, err)
	child.Close() // A child does not own the maintenance pool.
	grandchild, err := child.Derive(t.Context(), testutil.NewNoopMigrator())
	require.NoError(t, err)

	t.Run("each checkout creates a different database", func(t *testing.T) {
		first := root.Pool(t)
		second := grandchild.Pool(t)
		require.NotEqual(t, first.Config().ConnConfig.Database, second.Config().ConnConfig.Database)
	}) // Wait for both database cleanups before inspecting maintenance state.

	assert.Equal(t, int32(1), tracer.connections.Load(), "expected one reused maintenance session")
	pid := tracer.pid.Load()
	require.NotZero(t, pid)
	observer := testutil.Conn(t)

	var locks int

	err = observer.QueryRow(t.Context(),
		"SELECT count(*) FROM pg_locks WHERE pid = $1 AND locktype = 'advisory'", int64(pid)).Scan(&locks)
	require.NoError(t, err)
	assert.Zero(t, locks, "no advisory locks should remain on the idle connection")

	_, err = root.Derive(t.Context(), testutil.NewNoopMigrator(), pgxephemeraltest.WithMaintenancePool(2))
	require.ErrorContains(t, err, "maintenance pool size must be set on the root factory")

	root.Close()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var active int

		err := observer.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", int64(pid)).
			Scan(&active)
		assert.NoError(c, err)
		assert.Zero(c, active)
	}, 5*time.Second, 10*time.Millisecond)

	_, err = grandchild.Derive(t.Context(), testutil.NewNoopMigrator())
	require.ErrorContains(t, err, "closed pool")
}

func TestPoolFactory_MaintenancePoolDiscardsSessionOnUnlockError(t *testing.T) {
	t.Parallel()

	config := testutil.PoolConfig(t)
	tracer := &maintenanceTracer{database: config.ConnConfig.Database}
	config.ConnConfig.Tracer = tracer
	root, err := pgxephemeraltest.NewPoolFactory(t.Context(), config, testutil.NewKVMigrator(),
		pgxephemeraltest.WithMaintenancePool(1))
	require.NoError(t, err)
	t.Cleanup(root.Close)

	pid := tracer.pid.Load()
	tracer.cancelUnlock.Store(true)

	migrator := testutil.NewNoopMigrator()
	_, err = root.Derive(t.Context(), migrator)
	require.ErrorContains(t, err, "failed to release lock")
	require.ErrorIs(t, err, context.Canceled)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err = root.Derive(ctx, migrator)
	require.NoError(t, err, "the next session must be able to take the same advisory lock")
	assert.NotEqual(t, pid, tracer.pid.Load(), "a session with uncertain lock state must not be reused")
}
