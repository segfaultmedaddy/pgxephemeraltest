package pgxephemeraltest_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"go.segfaultmedaddy.com/pgxephemeraltest/v2"
	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/testutil"
)

// BenchmarkTx_NewInstance assesses the performance of initialization of a new
// testing transaction.
func BenchmarkTx_NewInstance(b *testing.B) {
	config := testutil.PoolConfig(b)
	config.MaxConns = int32(b.N) //#nosec

	pool, err := pgxpool.NewWithConfig(b.Context(), config)
	require.NoError(b, err)

	b.Cleanup(pool.Close)

	f := pgxephemeraltest.NewTxFactory(pool)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = f.Tx(b)
		}
	})
}

// BenchmarkPool_Template assesses the performance of the pool factory creation,
// that includes connection to the database for maintenance, initializing
// the template database.
func BenchmarkPool_Template(b *testing.B) {
	for b.Loop() {
		_, err := pgxephemeraltest.NewPoolFactory(b.Context(), testutil.PoolConfig(b), testutil.NewKVMigrator())
		require.NoError(b, err)
	}
}

// BenchmarkPool_NewInstance assesses the performance of creating a new instance of
// pool with ignoring the template database creation time.
func BenchmarkPool_NewInstance(b *testing.B) {
	f, err := pgxephemeraltest.NewPoolFactory(b.Context(), testutil.PoolConfig(b), testutil.NewKVMigrator())
	require.NoError(b, err)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = f.Pool(b)
		}
	})
}

type benchmarkPoolTB struct {
	*testing.B

	cleanup func()
}

func (tb *benchmarkPoolTB) Cleanup(cleanup func()) { tb.cleanup = cleanup }

// BenchmarkPool_Lifecycle includes both provisioning and cleanup of each database.
func BenchmarkPool_Lifecycle(b *testing.B) {
	for _, mode := range []struct {
		name     string
		maxConns int32
	}{
		{name: "per_operation", maxConns: 0},
		{name: "pooled", maxConns: 1},
	} {
		b.Run(mode.name, func(b *testing.B) {
			f, err := pgxephemeraltest.NewPoolFactory(
				b.Context(), testutil.PoolConfig(b), testutil.NewKVMigrator(),
				pgxephemeraltest.WithMaintenancePool(mode.maxConns),
			)
			require.NoError(b, err)
			b.Cleanup(f.Close)

			tb := &benchmarkPoolTB{B: b}
			for b.Loop() {
				_ = f.Pool(tb)
				tb.cleanup()
			}
		})
	}
}
