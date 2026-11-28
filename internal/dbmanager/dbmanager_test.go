package dbmanager_test

import (
	"crypto/sha256"
	"encoding/base64"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/dbmanager"
	"go.segfaultmedaddy.com/pgxephemeraltest/v2/internal/testutil"
)

func TestTemplateName(t *testing.T) {
	t.Parallel()

	// Arrange
	config, err := pgx.ParseConfig("postgres://user:pass@localhost:5432/postgres")
	require.NoError(t, err)

	m1 := testutil.NewMigrator("", "h1")
	m2 := testutil.NewMigrator("", "h2")

	// Act
	templateName := dbmanager.TemplateName(config, m1)

	// Assert
	assert.Equal(t, templateName, dbmanager.TemplateName(config, m1))
	assert.NotEqual(t, templateName, dbmanager.TemplateName(config, m2))
	assert.True(t, strings.HasPrefix(templateName, dbmanager.TemplatePrefix))

	config2 := config.Copy()
	config2.User = "another"
	config2.Password = "another"

	assert.NotEqual(t, templateName, dbmanager.TemplateName(config2, m1))

	t.Run("it distinguishes credential and migration hash boundaries", func(t *testing.T) {
		t.Parallel()

		// Arrange
		identities := []struct {
			user     string
			password string
			hash     string
		}{
			{user: "ab", password: "c", hash: "d"},
			{user: "a", password: "bc", hash: "d"},
			{user: "a", password: "b", hash: "cd"},
		}

		// Act
		names := make(map[string]struct{}, len(identities))
		for _, identity := range identities {
			cfg := config.Copy()
			cfg.User = identity.user
			cfg.Password = identity.password
			name := dbmanager.TemplateName(cfg, testutil.NewMigrator("", identity.hash))
			names[name] = struct{}{}
		}

		// Assert
		assert.Len(t, names, len(identities), "credential and migration hash boundaries must be unambiguous")
	})

	t.Run("it retains the full digest within the identifier limit", func(t *testing.T) {
		t.Parallel()

		// Arrange
		cfg := config.Copy()
		cfg.User = strings.Repeat("user", 100)
		cfg.Password = strings.Repeat("password", 100)
		migrator := testutil.NewMigrator("", strings.Repeat("hash", 100))

		// Act
		name := dbmanager.TemplateName(cfg, migrator)

		// Assert
		assert.True(t, strings.HasPrefix(name, dbmanager.TemplatePrefix))
		assert.LessOrEqual(t, len(name), 63)

		digest, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(name, dbmanager.TemplatePrefix))
		require.NoError(t, err)
		assert.Len(t, digest, sha256.Size)
	})
}

func TestDerivedTemplateName(t *testing.T) {
	t.Parallel()

	t.Run("it distinguishes parent and migration hash boundaries", func(t *testing.T) {
		t.Parallel()

		// Arrange
		m1 := testutil.NewMigrator("", "bc")
		m2 := testutil.NewMigrator("", "c")

		// Act
		n1 := dbmanager.DerivedTemplateName("a", m1)
		n2 := dbmanager.DerivedTemplateName("ab", m2)

		// Assert
		assert.NotEqual(t, n1, n2, "parent and migration hash boundaries must be unambiguous")
	})

	t.Run("it retains the full digest within the identifier limit", func(t *testing.T) {
		t.Parallel()

		// Arrange
		parent := strings.Repeat("parent", 100)
		migrator := testutil.NewMigrator("", strings.Repeat("hash", 100))

		// Act
		name := dbmanager.DerivedTemplateName(parent, migrator)

		// Assert
		assert.True(t, strings.HasPrefix(name, dbmanager.TemplatePrefix))
		assert.LessOrEqual(t, len(name), 63)

		digest, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(name, dbmanager.TemplatePrefix))
		require.NoError(t, err)
		assert.Len(t, digest, sha256.Size)
	})
}

func TestDBManager(t *testing.T) {
	t.Parallel()

	// Arrange
	ctx := t.Context()
	config := testutil.PoolConfig(t)

	m, err := dbmanager.New(ctx, config)
	require.NoError(t, err)
	t.Cleanup(m.Close)

	t.Run("it rejects empty template names", func(t *testing.T) {
		t.Parallel()

		// Arrange
		dbName := "empty_template"

		// Act
		db, err := m.CreateDB(t.Context(), "", dbName)

		// Assert
		require.ErrorContains(t, err, "template name must not be empty")
		assert.Empty(t, db)
	})

	t.Run("it initializes template once and handles lifecycle", func(t *testing.T) {
		t.Parallel()

		// Arrange
		migrator := testutil.NewMigrator(
			testutil.KVSchema,
			"kv-"+strconv.FormatInt(rand.Int64(), 10),
		) // #nosec G404
		tpl := dbmanager.TemplateName(config.ConnConfig, migrator)
		dbName := "it_" + strconv.FormatInt(rand.Int64(), 10) // #nosec G404

		// Act
		err := m.Init(ctx, migrator, tpl)
		require.NoError(t, err)

		err = m.Init(ctx, migrator, tpl)
		require.NoError(t, err)

		createdDB, err := m.CreateDB(ctx, tpl, dbName)
		require.NoError(t, err)

		// Assert
		assert.Equal(t, int32(1), migrator.Calls(), "second Init call should reuse existing template")
		assert.Equal(t, dbmanager.DatabasePrefix+dbName, createdDB)

		conn := testutil.RequireConnect(ctx, t, config, createdDB)

		_, err = conn.Exec(ctx, "INSERT INTO kv (key, value) VALUES ($1, $2)", "foo", "bar")
		require.NoError(t, err)

		var value string

		err = conn.QueryRow(ctx, "SELECT value FROM kv WHERE key = $1", "foo").Scan(&value)
		require.NoError(t, err)
		assert.Equal(t, "bar", value)

		conn.Close(ctx)

		dbs, err := m.ListDBs(ctx)
		require.NoError(t, err)
		assert.Contains(t, dbs, dbmanager.DBInfo{Name: tpl, IsTemplate: true})
		assert.Contains(t, dbs, dbmanager.DBInfo{Name: createdDB, IsTemplate: false})

		err = m.DropDB(ctx, createdDB)
		require.NoError(t, err)

		testutil.RequireFailToConnect(
			ctx, t, config, createdDB,
			"connection should fail because the database was dropped",
		)

		err = m.DropDB(ctx, tpl)
		require.NoError(t, err)

		testutil.RequireFailToConnect(
			ctx, t, config, tpl,
			"connection should fail because the template database was dropped",
		)
	})

	t.Run("it drops multiple databases including templates", func(t *testing.T) {
		t.Parallel()

		// Arrange
		migrator := testutil.NewMigrator(
			testutil.KVSchema,
			"kv-bulk-"+strconv.FormatInt(rand.Int64(), 10),
		) // #nosec G404
		tpl := dbmanager.TemplateName(config.ConnConfig, migrator)
		db1Suffix := "bulk1_" + strconv.FormatInt(rand.Int64(), 10) // #nosec G404
		db2Suffix := "bulk2_" + strconv.FormatInt(rand.Int64(), 10) // #nosec G404

		require.NoError(t, m.Init(ctx, migrator, tpl))

		db1, err := m.CreateDB(ctx, tpl, db1Suffix)
		require.NoError(t, err)

		db2, err := m.CreateDB(ctx, tpl, db2Suffix)
		require.NoError(t, err)

		// Act
		err = m.DropDBs(ctx, []string{db1, db2, tpl})
		require.NoError(t, err)

		// Assert
		for _, db := range []string{db1, db2, tpl} {
			testutil.RequireFailToConnect(ctx, t, config, db)
		}
	})

	t.Run("it rejects unmanaged database names", func(t *testing.T) {
		t.Parallel()

		err := m.DropDBs(ctx, []string{"postgres"})
		require.Error(t, err)
		require.ErrorContains(t, err, "refusing to drop unmanaged database")
	})

	t.Run("it rejects missing managed database names", func(t *testing.T) {
		t.Parallel()

		err := m.DropDBs(ctx, []string{dbmanager.DatabasePrefix + "missing"})
		require.Error(t, err)
		require.ErrorContains(t, err, "not found")
	})

	t.Run("it rejects unmanaged database name for single drop", func(t *testing.T) {
		t.Parallel()

		err := m.DropDB(ctx, "postgres")
		require.Error(t, err)
		require.ErrorContains(t, err, "refusing to drop unmanaged database")
	})
}
