package risingwave

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	nurl "net/url"
	"sync/atomic"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	"github.com/lib/pq"
)

var _ database.Driver = (*RisingWave)(nil)

func init() {
	rw := &RisingWave{}
	database.Register("risingwave", rw)
	database.Register("rw", rw)
}

const (
	DefaultMigrationsTable = "schema_migrations"
)

var (
	ErrNoDatabaseName = errors.New("no database name")
	ErrNoSchema       = errors.New("no schema")
	ErrNilConfig      = errors.New("no config")
)

type Config struct {
	DatabaseName    string
	SchemaName      string
	MigrationsTable string
}

type RisingWave struct {
	db       *sql.DB
	conn     *sql.Conn
	isLocked atomic.Bool
	config   *Config
}

func WithInstance(db *sql.DB, config *Config) (database.Driver, error) {
	if config == nil {
		return nil, ErrNilConfig
	}

	ctx := context.Background()

	if err := db.PingContext(ctx); err != nil {
		return nil, err
	}

	if config.DatabaseName == "" {
		query := `SELECT CURRENT_DATABASE()`
		var databaseName sql.NullString
		if err := db.QueryRowContext(ctx, query).Scan(&databaseName); err != nil {
			return nil, &database.Error{OrigErr: err, Query: []byte(query)}
		}

		if len(databaseName.String) == 0 {
			return nil, ErrNoDatabaseName
		}

		config.DatabaseName = databaseName.String
	}

	if config.SchemaName == "" {
		query := `SELECT CURRENT_SCHEMA()`
		var schemaName string
		if err := db.QueryRow(query).Scan(&schemaName); err != nil {
			return nil, &database.Error{OrigErr: err, Query: []byte(query)}
		}

		if len(schemaName) == 0 {
			return nil, ErrNoSchema
		}

		config.SchemaName = schemaName
	}

	if len(config.MigrationsTable) == 0 {
		config.MigrationsTable = DefaultMigrationsTable
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}

	rw := &RisingWave{
		db:       db,
		conn:     conn,
		isLocked: atomic.Bool{},
		config:   config,
	}

	if err = rw.ensureVersionTable(); err != nil {
		return nil, err
	}

	return rw, nil
}

func (rw *RisingWave) Open(url string) (database.Driver, error) {
	purl, err := nurl.Parse(url)
	if err != nil {
		return nil, err
	}

	purl.Scheme = "postgres"

	//risingwave is wire-compatible with postgres
	db, err := sql.Open("postgres", migrate.FilterCustomQuery(purl).String())
	if err != nil {
		return nil, err
	}

	migrationsTable := purl.Query().Get("x-migrations-table")
	if len(migrationsTable) == 0 {
		migrationsTable = DefaultMigrationsTable
	}

	return WithInstance(db, &Config{
		MigrationsTable: migrationsTable,
	})
}

func (rw *RisingWave) Close() error {
	connErr := rw.conn.Close()
	var dbErr error
	if rw.db != nil {
		dbErr = rw.db.Close()
	}
	if connErr != nil || dbErr != nil {
		return fmt.Errorf("conn: %v, dbErr: %v", connErr, dbErr)
	}
	return nil
}

// RisingWave does not support advisory lock functions
func (rw *RisingWave) Lock() error {
	if swapped := rw.isLocked.CompareAndSwap(false, true); !swapped {
		return database.ErrLocked
	}

	return nil
}

func (rw *RisingWave) Unlock() error {
	if swapped := rw.isLocked.CompareAndSwap(true, false); !swapped {
		return database.ErrNotLocked
	}
	return nil
}

func (rw *RisingWave) Run(migration io.Reader) error {
	q, err := io.ReadAll(migration)
	if err != nil {
		return err
	}

	_, err = rw.conn.ExecContext(context.Background(), string(q))
	if err != nil {
		return database.Error{Err: "migration failed", OrigErr: err, Query: q}
	}
	// make the migration's writes visible before the next migration runs
	return rw.flush()
}

// flush waits until all pending writes are committed. RisingWave makes writes
// visible to reads only at the next checkpoint, without this, a read operation
// shortly after a write returns stale data
func (rw *RisingWave) flush() error {
	if _, err := rw.conn.ExecContext(context.Background(), `FLUSH`); err != nil {
		return &database.Error{OrigErr: err, Query: []byte(`FLUSH`)}
	}
	return nil
}

func (rw *RisingWave) SetVersion(version int, dirty bool) error {
	// use the same PK because MigrationsTable is created with ON CONFLICT OVERWRITE, guaranteeing the latest version is saved without using transactions
	q := `INSERT INTO ` + pq.QuoteIdentifier(rw.config.MigrationsTable) + ` (id, version, dirty) VALUES (1, $1, $2)`
	if _, err := rw.conn.ExecContext(context.Background(), q, version, dirty); err != nil {
		return &database.Error{OrigErr: err, Query: []byte(q)}
	}
	// make the new version visible to Version
	return rw.flush()
}

func (rw *RisingWave) Version() (version int, dirty bool, err error) {
	q := `SELECT version, dirty FROM ` + pq.QuoteIdentifier(rw.config.MigrationsTable) + ` LIMIT 1`
	err = rw.conn.QueryRowContext(context.Background(), q).Scan(&version, &dirty)
	switch {
	case err == sql.ErrNoRows:
		return database.NilVersion, false, nil
	case err != nil:
		if e, ok := err.(*pq.Error); ok {
			if e.Code.Name() == "undefined_table" {
				return database.NilVersion, false, nil
			}
		}
		return 0, false, &database.Error{OrigErr: err, Query: []byte(q)}
	default:
		return version, dirty, nil
	}
}

func (rw *RisingWave) Drop() error {
	// select all tables in the configured schema
	query := `SELECT table_name FROM information_schema.tables WHERE table_schema=(SELECT current_schema()) AND table_type='BASE TABLE'`
	tables, err := rw.conn.QueryContext(context.Background(), query)
	if err != nil {
		return &database.Error{OrigErr: err, Query: []byte(query)}
	}
	defer func() {
		if errClose := tables.Close(); errClose != nil {
			err = errors.Join(err, errClose)
		}
	}()

	// delete one table after another
	tableNames := make([]string, 0)
	for tables.Next() {
		var tableName string
		if err := tables.Scan(&tableName); err != nil {
			return err
		}
		if len(tableName) > 0 {
			tableNames = append(tableNames, tableName)
		}
	}
	if err := tables.Err(); err != nil {
		return &database.Error{OrigErr: err, Query: []byte(query)}
	}

	if len(tableNames) > 0 {
		// delete one by one ...
		for _, t := range tableNames {
			query = `DROP TABLE IF EXISTS ` + pq.QuoteIdentifier(t) + ` CASCADE`
			if _, err := rw.conn.ExecContext(context.Background(), query); err != nil {
				return &database.Error{OrigErr: err, Query: []byte(query)}
			}
		}
	}

	return nil
}

func (rw *RisingWave) ensureVersionTable() (err error) {
	if err = rw.Lock(); err != nil {
		return err
	}

	defer func() {
		if e := rw.Unlock(); e != nil {
			err = errors.Join(err, e)
		}
	}()

	// ON CONFLICT OVERWRITE is important here because of how entries with conflicting PKs are handled in RisingWave https://docs.risingwave.com/sql/commands/sql-create-table#pk-conflict-behavior
	// because only read-only transactions are supported, this is the safest alternative to ensure SetVersion stores data and avoids a crash window
	query := `CREATE TABLE IF NOT EXISTS ` + pq.QuoteIdentifier(rw.config.MigrationsTable) + ` (id INT PRIMARY KEY, version INT NOT NULL, dirty BOOL NOT NULL) ON CONFLICT OVERWRITE`
	if _, err = rw.conn.ExecContext(context.Background(), query); err != nil {
		return &database.Error{OrigErr: err, Query: []byte(query)}
	}
	return nil
}
