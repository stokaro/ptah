// Package sqlserverprofile samples locks and allocated pages in a SQL Server case.
package sqlserverprofile

import (
	"context"
	"database/sql"
	"slices"

	"ptah.run/core/platform"
	"ptah.run/migration/internal/profiling"
)

// Dialect is the dialect this collector serves.
const Dialect = platform.SQLServer

type collector struct {
	*profiling.ObserverSession
	profiling.NoRewrites
}

// Open connects an observer session to the case database.
func Open(ctx context.Context, url string) (profiling.Collector, error) {
	session, err := profiling.ConnectObserver(ctx, url)
	if err != nil {
		return nil, err
	}
	return &collector{ObserverSession: session}, nil
}

// CheckServer checks access to the lock DMV without installing instrumentation.
func CheckServer(ctx context.Context, url string) error {
	session, err := profiling.ConnectObserver(ctx, url)
	if err != nil {
		return err
	}
	defer func() { _ = session.Close() }()
	var allowed int
	err = session.QueryRowContext(ctx, `SELECT CASE
		WHEN HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER PERFORMANCE STATE') = 1
		OR HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE') = 1
		THEN 1 ELSE 0 END`).Scan(&allowed)
	if err != nil {
		return err
	}
	if allowed == 0 {
		return &profiling.Refusal{Reason: "SQL Server lock profiling needs permission to read sys.dm_tran_locks"}
	}
	return nil
}

func (c *collector) Environment(ctx context.Context) (profiling.Environment, error) {
	environment := profiling.Environment{Engine: Dialect, Settings: make(map[string]string)}
	var recovery, isolation, collation string
	err := c.QueryRowContext(ctx, `
SELECT CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion')), recovery_model_desc,
       snapshot_isolation_state_desc, collation_name
FROM sys.databases WHERE database_id = DB_ID()`).Scan(&environment.ServerVersion, &recovery, &isolation, &collation)
	environment.Settings["recovery_model"] = recovery
	environment.Settings["snapshot_isolation"] = isolation
	environment.Settings["collation"] = collation
	return environment, err
}

const readRelations = `SELECT t.object_id, QUOTENAME(s.name) + '.' + QUOTENAME(t.name),
	i.index_id, COALESCE(i.name, ''), SUM(p.used_page_count) * CONVERT(bigint, 8192)
FROM sys.tables t
JOIN sys.schemas s ON s.schema_id = t.schema_id
JOIN sys.indexes i ON i.object_id = t.object_id
JOIN sys.dm_db_partition_stats p ON p.object_id = t.object_id AND p.index_id = i.index_id
WHERE t.is_ms_shipped = 0
GROUP BY t.object_id, s.name, t.name, i.index_id, i.name
ORDER BY s.name, t.name, i.index_id`

func (c *collector) Relations(ctx context.Context) ([]profiling.Relation, error) {
	return profiling.ReadRows(ctx, c.ObserverSession, readRelations, scanRelation)
}

func scanRelation(rows *sql.Rows) (profiling.Relation, error) {
	var objectID, indexID int32
	var table, index string
	var bytes int64
	if err := rows.Scan(&objectID, &table, &indexID, &index, &bytes); err != nil {
		return profiling.Relation{}, err
	}
	if indexID <= 1 {
		return profiling.Relation{ID: objectIdentity(objectID), Name: table, Kind: profiling.RelationTable, Bytes: bytes}, nil
	}
	return profiling.Relation{Name: index, Kind: profiling.RelationIndex, Table: table, TableID: objectIdentity(objectID), Bytes: bytes}, nil
}

func (c *collector) RelationSizes() bool   { return true }
func (c *collector) RelationStorage() bool { return false }

func (c *collector) Fingerprint(ctx context.Context, exclude []string) (profiling.Fingerprints, error) {
	relations, err := c.Relations(ctx)
	if err != nil {
		return profiling.Fingerprints{}, err
	}
	excluded := make(map[uint32]bool)
	for _, name := range exclude {
		var id sql.NullInt32
		if err := c.QueryRowContext(ctx, "SELECT OBJECT_ID(@name, 'U')", sql.Named("name", name)).Scan(&id); err != nil {
			return profiling.Fingerprints{}, err
		}
		if id.Valid {
			excluded[objectIdentity(id.Int32)] = true
		}
	}
	var result profiling.Fingerprints
	for _, relation := range relations {
		if relation.Kind != profiling.RelationTable {
			continue
		}
		if excluded[relation.ID] {
			result.Excluded = append(result.Excluded, relation.Name)
			continue
		}
		// QUOTENAME in the catalog query quotes each part of the name.
		fingerprint, err := profiling.FingerprintTable(ctx, c.ObserverSession, relation.Name)
		if err != nil {
			return profiling.Fingerprints{}, err
		}
		result.Tables = append(result.Tables, fingerprint)
	}
	return result, nil
}

const readLocks = `SELECT l.request_session_id, l.resource_type,
       COALESCE(t.object_id, 0), COALESCE(QUOTENAME(s.name) + '.' + QUOTENAME(t.name), ''),
       CONCAT(l.resource_associated_entity_id, ':', l.resource_description), l.request_mode, l.request_status,
       COALESCE(r.blocking_session_id, 0), COALESCE(r.status, '')
FROM sys.dm_tran_locks l
LEFT JOIN sys.partitions p ON l.resource_type IN ('HOBT', 'KEY', 'PAGE', 'RID') AND p.hobt_id = l.resource_associated_entity_id
LEFT JOIN sys.tables t ON t.object_id = CASE WHEN l.resource_type = 'OBJECT'
                                            THEN l.resource_associated_entity_id ELSE p.object_id END
LEFT JOIN sys.schemas s ON s.schema_id = t.schema_id
LEFT JOIN sys.dm_exec_requests r ON r.session_id = l.request_session_id AND r.database_id = l.resource_database_id
WHERE l.resource_database_id = DB_ID() AND l.request_session_id <> @@SPID
  AND l.request_status IN ('GRANT', 'WAIT', 'CONVERT', 'LOW_PRIORITY_WAIT', 'LOW_PRIORITY_CONVERT')
ORDER BY l.request_session_id, l.resource_type, l.resource_associated_entity_id, l.resource_description, l.request_mode`

func (c *collector) Locks(ctx context.Context) ([]profiling.Lock, error) {
	return profiling.ReadRows(ctx, c.ObserverSession, readLocks, scanLock)
}

func scanLock(rows *sql.Rows) (profiling.Lock, error) {
	var lock profiling.Lock
	var relation int32
	var status, request string
	var blocker int
	if err := rows.Scan(&lock.PID, &lock.LockType, &relation, &lock.RelationName, &lock.Object, &lock.Mode,
		&status, &blocker, &request); err != nil {
		return profiling.Lock{}, err
	}
	lock.Relation = objectIdentity(relation)
	lock.Granted = status == "GRANT"
	if blocker > 0 && !lock.Granted {
		lock.BlockedBy = []int{blocker}
	}
	if request != "" {
		lock.SessionState = profiling.SessionActive
	}
	// The write-blocking duration limit covers table-wide locks. Row and page
	// locks still appear in the report with their own resource identifiers.
	lock.BlocksWrites = blocksTableWrites(lock.LockType, lock.Mode)
	return lock, nil
}

// objectIdentity keeps the bits of the server's signed object identifier.
func objectIdentity(id int32) uint32 {
	return uint32(int64(id) & 0xffffffff)
}

// Ordinary writes need IX on the table. Include bulk updates and combined
// modes that conflict with IX, even when the session holds no exclusive lock.
func blocksTableWrites(resource, mode string) bool {
	return resource == "OBJECT" && slices.Contains([]string{"S", "SIX", "U", "X", "Sch-M", "BU", "SIU", "UIX"}, mode)
}
