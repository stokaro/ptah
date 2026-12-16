// Package mysqlprofile samples MySQL-family metadata locks through Performance Schema.
package mysqlprofile

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/migration/internal/profiling"
)

type collector struct {
	*profiling.ObserverSession
	profiling.NoRewrites
	engine string
}

// Services registers the engine-owned collectors for MySQL and MariaDB.
func Services() []profiling.Service {
	return []profiling.Service{
		{Dialect: platform.MySQL, Open: openMySQL, CheckServer: checkServer},
		{Dialect: platform.MariaDB, Open: openMariaDB, CheckServer: checkServer},
	}
}

func openMySQL(ctx context.Context, url string) (profiling.Collector, error) {
	return open(ctx, url, platform.MySQL)
}

func openMariaDB(ctx context.Context, url string) (profiling.Collector, error) {
	return open(ctx, url, platform.MariaDB)
}

func open(ctx context.Context, url, engine string) (profiling.Collector, error) {
	session, err := profiling.ConnectObserver(ctx, url)
	if err != nil {
		return nil, err
	}
	return &collector{ObserverSession: session, engine: engine}, nil
}

// checkServer checks that metadata locks are visible without changing a global setting.
func checkServer(ctx context.Context, url string) error {
	session, err := profiling.ConnectObserver(ctx, url)
	if err != nil {
		return err
	}
	defer func() { _ = session.Close() }()
	var enabled bool
	var limit int64
	if err := session.QueryRowContext(ctx, `SELECT @@performance_schema, @@performance_schema_max_metadata_locks`).Scan(&enabled, &limit); err != nil {
		return err
	}
	if !enabled || limit == 0 {
		return &profiling.Refusal{Reason: "lock profiling requires Performance Schema with metadata lock capacity"}
	}
	var instrument string
	if err := session.QueryRowContext(ctx, `SELECT ENABLED FROM performance_schema.setup_instruments
WHERE NAME = 'wait/lock/metadata/sql/mdl'`).Scan(&instrument); err != nil {
		return fmt.Errorf("read metadata lock instrumentation: %w", err)
	}
	if instrument != "YES" {
		return &profiling.Refusal{Reason: "enable Performance Schema instrument wait/lock/metadata/sql/mdl to profile metadata locks"}
	}
	return nil
}

func (c *collector) Environment(ctx context.Context) (profiling.Environment, error) {
	environment := profiling.Environment{Engine: c.engine, Settings: make(map[string]string)}
	var isolationTimeout, lockTimeout, bufferPool int64
	err := c.QueryRowContext(ctx, `SELECT VERSION(), @@innodb_lock_wait_timeout, @@lock_wait_timeout, @@innodb_buffer_pool_size`).
		Scan(&environment.ServerVersion, &isolationTimeout, &lockTimeout, &bufferPool)
	environment.Settings["innodb_lock_wait_timeout"] = fmt.Sprint(isolationTimeout)
	environment.Settings["lock_wait_timeout"] = fmt.Sprint(lockTimeout)
	environment.Settings["innodb_buffer_pool_size"] = fmt.Sprint(bufferPool)
	environment.Settings["lock_scope"] = "metadata"
	return environment, err
}

const readRelations = `SELECT TABLE_SCHEMA, TABLE_NAME
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'
ORDER BY TABLE_NAME`

func scanRelation(rows *sql.Rows) (profiling.Relation, error) {
	var schema, table string
	if err := rows.Scan(&schema, &table); err != nil {
		return profiling.Relation{}, err
	}
	return profiling.Relation{Name: quote(schema) + "." + quote(table), Kind: profiling.RelationTable}, nil
}

func quote(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

func (c *collector) Relations(ctx context.Context) ([]profiling.Relation, error) {
	return profiling.ReadRows(ctx, c.ObserverSession, readRelations, scanRelation)
}

func (c *collector) RelationSizes() bool   { return false }
func (c *collector) RelationStorage() bool { return false }

func (c *collector) Fingerprint(ctx context.Context, exclude []string) (profiling.Fingerprints, error) {
	relations, err := c.Relations(ctx)
	if err != nil {
		return profiling.Fingerprints{}, err
	}
	var database string
	if err := c.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil {
		return profiling.Fingerprints{}, err
	}
	excluded := make(map[string]bool)
	for _, name := range exclude {
		var table string
		err := c.QueryRowContext(ctx, `SELECT COALESCE(MAX(TABLE_NAME), '') FROM information_schema.TABLES
WHERE TABLE_SCHEMA = DATABASE() AND (TABLE_NAME = ? OR CONCAT(TABLE_SCHEMA, '.', TABLE_NAME) = ?)`, name, name).Scan(&table)
		if err != nil {
			return profiling.Fingerprints{}, err
		}
		excluded[quote(database)+"."+quote(table)] = true
	}

	var result profiling.Fingerprints
	for _, relation := range relations {
		if excluded[relation.Name] {
			result.Excluded = append(result.Excluded, relation.Name)
			continue
		}
		fingerprint, err := profiling.FingerprintTable(ctx, c.ObserverSession, relation.Name)
		if err != nil {
			return profiling.Fingerprints{}, err
		}
		result.Tables = append(result.Tables, fingerprint)
	}
	return result, nil
}

const readLocks = `SELECT t.PROCESSLIST_ID, l.OBJECT_SCHEMA, l.OBJECT_NAME, l.LOCK_TYPE, l.LOCK_STATUS,
       COALESCE(t.PROCESSLIST_COMMAND, '')
FROM performance_schema.metadata_locks l
JOIN performance_schema.threads t ON t.THREAD_ID = l.OWNER_THREAD_ID
WHERE l.OBJECT_TYPE = 'TABLE' AND l.OBJECT_SCHEMA = DATABASE()
  AND t.PROCESSLIST_ID IS NOT NULL AND t.PROCESSLIST_ID <> CONNECTION_ID()
  AND l.LOCK_STATUS IN ('GRANTED', 'PENDING')
ORDER BY t.PROCESSLIST_ID, l.OBJECT_SCHEMA, l.OBJECT_NAME, l.LOCK_TYPE, l.LOCK_STATUS`

func (c *collector) Locks(ctx context.Context) ([]profiling.Lock, error) {
	return profiling.ReadRows(ctx, c.ObserverSession, readLocks, scanLock)
}

func scanLock(rows *sql.Rows) (profiling.Lock, error) {
	var lock profiling.Lock
	var schema, table, status, command string
	if err := rows.Scan(&lock.PID, &schema, &table, &lock.Mode, &status, &command); err != nil {
		return profiling.Lock{}, err
	}
	lock.LockType = "metadata"
	lock.RelationName = quote(schema) + "." + quote(table)
	lock.Object = lock.RelationName
	lock.Granted = status == "GRANTED"
	if command != "" && command != "Sleep" {
		lock.SessionState = profiling.SessionActive
	}
	switch lock.Mode {
	case "SHARED_READ_ONLY", "SHARED_NO_WRITE", "SHARED_NO_READ_WRITE", "EXCLUSIVE":
		lock.BlocksWrites = true
	}
	return lock, nil
}
