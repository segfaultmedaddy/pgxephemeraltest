package pgxephemeraltest_test

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"go.segfaultmedaddy.com/pgxephemeraltest/v2"
	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/testutil"
)

func TestTxFactory(t *testing.T) {
	t.Parallel()

	// Arrange
	pf, err := pgxephemeraltest.NewPoolFactoryFromConnString(
		t.Context(),
		testutil.ConnString(t),
		testutil.NewKVMigrator(),
	)
	require.NoError(t, err)
	t.Cleanup(pf.Close)

	txf := pgxephemeraltest.NewTxFactory(pf.Pool(t))

	t.Run("it creates isolated transactions", func(t *testing.T) {
		t.Parallel()

		// Arrange
		tx1 := txf.Tx(t)
		tx2 := txf.Tx(t)

		k1, k2 := strconv.Itoa(rand.Int()), strconv.Itoa(rand.Int()) //#nosec:G404
		v1, v2 := strconv.Itoa(rand.Int()), strconv.Itoa(rand.Int()) //#nosec:G404

		// Act
		_, err = tx1.Exec(t.Context(), "INSERT INTO kv (key, value) VALUES ($1, $2)", k1, v1)
		require.NoError(t, err)

		_, err = tx2.Exec(t.Context(), "INSERT INTO kv (key, value) VALUES ($1, $2)", k2, v2)
		require.NoError(t, err)

		// Assert
		r1, err := tx1.Query(t.Context(), "SELECT * FROM kv")
		require.NoError(t, err)
		testutil.AssertKVRows(t, r1, []testutil.KV{{Key: k1, Value: v1}})

		r2, err := tx2.Query(t.Context(), "SELECT * FROM kv")
		require.NoError(t, err)
		testutil.AssertKVRows(t, r2, []testutil.KV{{Key: k2, Value: v2}})
	})
}

func TestTxFactory_Parallel(t *testing.T) {
	t.Parallel()

	// Arrange
	p, err := pgxpool.New(t.Context(), testutil.ConnString(t))
	require.NoError(t, err)
	t.Cleanup(p.Close)

	f := pgxephemeraltest.NewTxFactory(p)

	for i := range 5 {
		t.Run(fmt.Sprintf("pool %d", i), func(t *testing.T) {
			t.Parallel()

			// Arrange
			tx := f.Tx(t)
			expectedValue := strconv.Itoa(i)

			_, err := tx.Exec(t.Context(), testutil.KVSchema)
			require.NoError(t, err)

			// Act
			_, err = tx.Exec(
				t.Context(),
				"INSERT INTO kv (key, value) VALUES ($1, $2)",
				"key",
				expectedValue,
			)
			require.NoError(t, err)

			// Assert
			rows, err := tx.Query(t.Context(), "SELECT * FROM kv")
			require.NoError(t, err)
			testutil.AssertKVRows(t, rows, []testutil.KV{{Key: "key", Value: expectedValue}})
		})
	}
}

func TestNewTxFactoryFromConnStringPingsDatabase(t *testing.T) {
	t.Parallel()

	_, cleanup, err := pgxephemeraltest.NewTxFactoryFromConnString(
		t.Context(),
		"postgres://test:test@127.0.0.1:1/postgres?connect_timeout=1",
	)

	require.Error(t, err)
	require.Nil(t, cleanup)
	require.ErrorContains(t, err, "failed to ping database")
}
