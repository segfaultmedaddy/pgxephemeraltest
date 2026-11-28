package dbmanager

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	TemplatePrefix = "pgepht_template_"
	DatabasePrefix = "pgepht_"

	maintenanceCleanupTimeout = 15 * time.Second
)

// Migrator applies the migration to the database.
//
// Migrator is used to apply migrations for the template database
// on db manager initialization, which is used for making copies of isolated
// ephemeral databases.
type Migrator interface {
	// Migrate applies migrations to the database.
	//
	// Migrate is typically run once during the db manager instantiation
	// for template database initialization.
	// For a derived template, the database already contains the parent's schema
	// and data. Migrate must commit its changes and leave no additional connections
	// to the database open when it returns.
	Migrate(context.Context, *pgx.Conn) error

	// Hash returns a unique identifier for a given migration set.
	//
	// Each unique identifier is used to uniquely identify database template in
	// the target database.
	// For a derived template, Hash identifies only the local migration; the parent
	// identity is included separately in the template name.
	Hash() string
}

// DBInfo holds information about a database.
type DBInfo struct {
	// Name is the name of the database.
	Name string `json:"name"`

	// IsTemplate indicates whether the database is a template database.
	IsTemplate bool `json:"isTemplate"`
}

// DBManager manages lifecycle of a set of ephemeral databases
// used for testing purposes.
//
// It helps to create a completely new database for each test allowing
// to run them in parallel without interfering with each other avoiding data
// leakage between tests.
//
// Each created database is prepared with applied migration provided by running
// provided migrator.
type DBManager struct {
	config          *pgxpool.Config
	maintenancePool *pgxpool.Pool
}

// New creates a DBManager with a maintenance connection pool. Connections are
// opened on demand. The caller must close the manager after use.
func New(
	ctx context.Context,
	config *pgxpool.Config,
) (*DBManager, error) {
	config = config.Copy()
	config.MinConns = 0
	config.MinIdleConns = 0
	// Maintenance used raw connections before pooling. Test pool callbacks
	// may depend on the migrated database and must not run here.
	config.BeforeConnect = nil
	config.AfterConnect = nil
	config.BeforeAcquire = nil //nolint:staticcheck // also clear the legacy hook
	config.PrepareConn = nil
	config.AfterRelease = nil
	config.BeforeClose = nil
	config.ShouldPing = nil

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create maintenance pool: %w", err)
	}

	return &DBManager{config: config, maintenancePool: pool}, nil
}

// Close closes the maintenance pool.
func (f *DBManager) Close() {
	f.maintenancePool.Close()
}

// Init creates a new template database owned by the supplied user.
func (f *DBManager) Init(ctx context.Context, migrator Migrator, tpl string) error {
	return f.InitFrom(ctx, migrator, tpl, "")
}

// InitFrom initializes tpl by cloning source and applying migrator. If source is
// empty, PostgreSQL's default template is used. Initialization is serialized by
// an advisory lock on tpl, held until the migration connection is closed and tpl
// is finalized. No advisory lock is taken on source.
//
// Managers sharing templates must connect to the same maintenance database,
// because PostgreSQL advisory locks are database-scoped.
func (f *DBManager) InitFrom(ctx context.Context, migrator Migrator, tpl, source string) (err error) {
	lease, err := f.maintenancePool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to acquire maintenance connection: %w", err)
	}
	defer lease.Release()

	mc := lease.Conn()
	// Linearize the creation of database template across multiple processes, since
	// it is a shared resource and can cause conflicts, when trying to initialize
	// it simultaneously.
	releaseLock, err := acquireLock(ctx, mc, tpl)
	if err != nil {
		// The server may have granted the lock before the client saw the error.
		return errors.Join(fmt.Errorf("pgxephemeraltest: failed to take lock: %w", err), closeConn(ctx, mc))
	}

	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), maintenanceCleanupTimeout)
		defer cancel()

		if unlockErr := releaseLock(cleanupCtx); unlockErr != nil {
			// Never return a session with uncertain advisory lock state to the pool.
			err = errors.Join(err, unlockErr, closeConn(ctx, mc))
		}
	}()

	if err := f.mkTemplate(ctx, mc, migrator, tpl, source); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to create database template: %w", err)
	}

	return nil
}

// CreateDB creates a new db ephemeral database and returns the database name.
func (f *DBManager) CreateDB(ctx context.Context, tpl string, db string) (string, error) {
	if tpl == "" {
		return "", errors.New("pgxephemeraltest: template name must not be empty")
	}

	db = DatabasePrefix + db

	if _, err := f.maintenancePool.Exec(ctx, strings.Join([]string{
		"CREATE DATABASE",
		pgx.Identifier{db}.Sanitize(),
		"TEMPLATE",
		pgx.Identifier{tpl}.Sanitize(),
		"OWNER",
		pgx.Identifier{f.config.ConnConfig.User}.Sanitize(),
	}, " ")); err != nil {
		return "", fmt.Errorf("pgxephemeraltest: failed to copy database template: %w", err)
	}

	return db, nil
}

// DropDB drops the db ephemeral database after testing.
func (f *DBManager) DropDB(ctx context.Context, db string) error {
	if !strings.HasPrefix(db, DatabasePrefix) && !strings.HasPrefix(db, TemplatePrefix) {
		return fmt.Errorf("pgxephemeraltest: refusing to drop unmanaged database %q", db)
	}

	if _, err := f.maintenancePool.Exec(ctx, alterDatabaseIsTemplate(db, false)); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to unset template flag: %w", err)
	}

	if _, err := f.maintenancePool.Exec(
		ctx,
		"DROP DATABASE "+pgx.Identifier{db}.Sanitize()+" WITH (FORCE)",
	); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to drop database %s: %w", db, err)
	}

	return nil
}

func (f *DBManager) DropDBs(ctx context.Context, dbs []string) error {
	if len(dbs) == 0 {
		return nil
	}

	for _, dbName := range dbs {
		if strings.HasPrefix(dbName, DatabasePrefix) || strings.HasPrefix(dbName, TemplatePrefix) {
			continue
		}

		return fmt.Errorf("pgxephemeraltest: refusing to drop unmanaged database %q", dbName)
	}

	listedKnownDBs, err := f.ListDBs(ctx)
	if err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to verify databases before drop: %w", err)
	}

	availableDBs := make(map[string]DBInfo, len(listedKnownDBs))
	for _, db := range listedKnownDBs {
		availableDBs[db.Name] = db
	}

	templates := make([]string, 0, len(dbs))
	for _, dbName := range dbs {
		info, ok := availableDBs[dbName]
		if !ok {
			return fmt.Errorf("pgxephemeraltest: database %q not found", dbName)
		}

		if info.IsTemplate {
			templates = append(templates, dbName)
		}
	}

	if len(templates) > 0 {
		for chunk := range slices.Chunk(templates, 256) {
			var b pgx.Batch
			for _, template := range chunk {
				b.Queue(alterDatabaseIsTemplate(template, false))
			}

			result := f.maintenancePool.SendBatch(ctx, &b)
			if err := result.Close(); err != nil {
				return fmt.Errorf("pgxephemeraltest: failed to unset template flags: %w", err)
			}
		}
	}

	for chunk := range slices.Chunk(dbs, 256) {
		var b pgx.Batch
		for _, dbName := range chunk {
			b.Queue(
				"DROP DATABASE " + pgx.Identifier{dbName}.Sanitize() + " WITH (FORCE)",
			)
		}

		result := f.maintenancePool.SendBatch(ctx, &b)
		if err := result.Close(); err != nil {
			return fmt.Errorf("pgxephemeraltest: failed to close batch results: %w", err)
		}
	}

	return nil
}

func (f *DBManager) ListDBs(ctx context.Context) ([]DBInfo, error) {
	rows, err := f.maintenancePool.Query(
		ctx,
		`SELECT datname, datistemplate
			FROM pg_database
			WHERE starts_with(datname, $1) OR starts_with(datname, $2)
			ORDER BY oid`,
		TemplatePrefix,
		DatabasePrefix,
	)
	if err != nil {
		return nil, fmt.Errorf("pgxephemeraltest: failed to list databases: %w", err)
	}
	defer rows.Close()

	var dbs []DBInfo

	for rows.Next() {
		var db DBInfo
		if err := rows.Scan(&db.Name, &db.IsTemplate); err != nil {
			return nil, fmt.Errorf("pgxephemeraltest: failed to scan database: %w", err)
		}

		dbs = append(dbs, db)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgxephemeraltest: failed while iterating databases: %w", err)
	}

	return dbs, nil
}

// mkTemplate creates a database template with migrations applied, or reuses an
// existing finalized template. The caller must hold its initialization lock on mc.
func (f *DBManager) mkTemplate(
	ctx context.Context,
	mc *pgx.Conn,
	migrator Migrator,
	template, source string,
) (err error) {
	// It is safe to check only if the database is marked as a template, since marking
	// it as a template is the last step in the process.
	var doesTemplateExists bool
	if err := mc.QueryRow(ctx, "SELECT exists(SELECT 1 FROM pg_database WHERE datname = $1 AND datistemplate = true)",
		template).
		Scan(&doesTemplateExists); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to check if template exists: %w", err)
	}

	if doesTemplateExists {
		return nil // Template already exists
	}

	// If template doesn't exist, it could fail at marking it as a template, yet
	// succeed at creating it. Let's try to clean it up.
	if _, err := mc.Exec(
		ctx,
		"DROP DATABASE IF EXISTS "+pgx.Identifier{template}.Sanitize()+" WITH (FORCE)",
	); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to drop existing database template: %w", err)
	}

	// Clean up a failed initialization while still holding the destination lock.
	// A process crash can still leave an unfinished database, recovered above.
	defer func() {
		if err == nil {
			return
		}

		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), maintenanceCleanupTimeout)
		defer cancel()

		if _, dropErr := mc.Exec(
			cleanupCtx,
			"DROP DATABASE IF EXISTS "+pgx.Identifier{template}.Sanitize()+" WITH (FORCE)",
		); dropErr != nil {
			err = errors.Join(
				err,
				fmt.Errorf("pgxephemeraltest: failed to clean up unfinished template: %w", dropErr),
			)
		}
	}()

	parts := []string{"CREATE DATABASE", pgx.Identifier{template}.Sanitize()}
	if source != "" {
		parts = append(parts, "TEMPLATE", pgx.Identifier{source}.Sanitize())
	}

	parts = append(parts, "OWNER", pgx.Identifier{f.config.ConnConfig.User}.Sanitize())
	if _, err := mc.Exec(ctx, strings.Join(parts, " ")); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to create database template: %w", err)
	}

	// Connect to the template database to run migrations in the newly created database.
	connConfig := f.config.ConnConfig.Copy()
	connConfig.Database = template

	tc, err := pgx.ConnectConfig(ctx, connConfig)
	if err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to connect to template database: %w", err)
	}
	defer func() { err = errors.Join(err, closeConn(ctx, tc)) }()

	if err := migrator.Migrate(ctx, tc); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to run migrations: %w", err)
	}

	// A template must have no connections before it can be cloned. Close before
	// publishing it as ready, and prevent direct connections to the cached template.
	if err := closeConn(ctx, tc); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to close template migration connection: %w", err)
	}

	if _, err := mc.Exec(ctx, alterDatabaseIsTemplate(template, true)); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to finalize database template: %w", err)
	}

	return nil
}

func closeConn(ctx context.Context, conn *pgx.Conn) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), maintenanceCleanupTimeout)
	defer cancel()

	if err := conn.Close(cleanupCtx); err != nil {
		return fmt.Errorf("pgxephemeraltest: failed to close database connection: %w", err)
	}

	return nil
}

func alterDatabaseIsTemplate(db string, isTemplate bool) string {
	parts := []string{
		"ALTER DATABASE",
		pgx.Identifier{db}.Sanitize(),
		"WITH IS_TEMPLATE",
		strconv.FormatBool(isTemplate),
	}
	if isTemplate {
		parts = append(parts, "ALLOW_CONNECTIONS false")
	}

	return strings.Join(parts, " ")
}

// acquireLock acquires a postgres advisory lock.
//
// The caller is responsible for releasing the lock by calling the returned function.
func acquireLock(
	ctx context.Context,
	conn *pgx.Conn,
	name string,
) (func(ctx context.Context) error, error) {
	h := fnv.New32()
	h.Write([]byte(name))
	lockNum := int64(h.Sum32())

	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1::BIGINT)", lockNum); err != nil {
		return nil, fmt.Errorf("pgxephemeraltest: failed to acquire lock: %w", err)
	}

	return func(ctx context.Context) error {
		var unlocked bool
		if err := conn.QueryRow(ctx, "SELECT pg_advisory_unlock($1::BIGINT)", lockNum).
			Scan(&unlocked); err != nil {
			return fmt.Errorf("pgxephemeraltest: failed to release lock: %w", err)
		}

		if !unlocked {
			return fmt.Errorf("pgxephemeraltest: advisory lock for %q was not held", name)
		}

		return nil
	}, nil
}

// TemplateName identifies the root credentials and migration set.
func TemplateName(config *pgx.ConnConfig, m Migrator) string {
	return templateName("pgxephemeraltest/root/v1", config.User, config.Password, m.Hash())
}

// DerivedTemplateName identifies both the parent template and the local migration.
// The parent's identity includes its own ancestry and the root credentials.
func DerivedTemplateName(parent string, m Migrator) string {
	return templateName("pgxephemeraltest/derived/v1", parent, m.Hash())
}

func templateName(fields ...string) string {
	h := sha256.New()
	for _, field := range fields {
		fmt.Fprintf(h, "%d:%s", len(field), field)
	}

	// Unpadded URL-safe Base64 encodes all 256 bits in 43 characters, keeping the
	// prefixed name at 59 bytes, below PostgreSQL's 63-byte identifier limit.
	return TemplatePrefix + base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}
