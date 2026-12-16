// Package pgprofile is the PostgreSQL collector the profiling workflow in
// migration/dbtest uses: one observer session, connected to the database the
// test run created for a case, that samples pg_locks, reads relation storage
// and sizes from the catalog, and records table rewrites with an event
// trigger it installs in that database.
//
// The event trigger is the only instrumentation, and it needs a superuser.
// Without one the install fails, the transaction it ran in rolls back, and the
// database is left exactly as the test made it; the workflow then reports
// rewrite evidence as unavailable rather than as zero rewrites.
package pgprofile

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/migration/internal/profiling"
)

// Dialect is the dialect this collector serves.
const Dialect = platform.Postgres

// Schema is the schema the rewrite recorder lives in. Relations in it are
// left out of every report.
const Schema = "ptah_profile"

// settings are the server settings that change how a schema change performs
// or whether it waits, reported with every profile so two profiles can be
// compared knowing what differed.
var settings = []string{
	"fsync",
	"full_page_writes",
	"lock_timeout",
	"maintenance_work_mem",
	"max_parallel_maintenance_workers",
	"max_wal_size",
	"shared_buffers",
	"statement_timeout",
	"synchronous_commit",
	"wal_level",
	"work_mem",
}

// userRelations restricts pg_namespace n to schemas the test owns.
const userRelations = `n.nspname NOT IN ('pg_catalog', 'information_schema', '` + Schema + `', 'ptah_profile_wal')
	AND n.nspname NOT LIKE 'pg\_toast%' AND n.nspname NOT LIKE 'pg\_temp\_%'`

// Open connects an observer session to the database url names.
func Open(ctx context.Context, url string) (profiling.Collector, error) {
	connection, err := dbschema.ConnectToDatabase(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("connect the profile observer: %w", err)
	}
	session, err := connection.Conn(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open the profile observer session: %w", err), connection.Close())
	}
	collector := &collector{connection: connection, session: session}
	if _, err := session.ExecContext(ctx,
		"SELECT set_config('application_name', $1, false)", profiling.ObserverApplicationName); err != nil {
		return nil, errors.Join(fmt.Errorf("name the profile observer session: %w", err), collector.Close())
	}
	if _, err := session.ExecContext(ctx, fingerprintSettings); err != nil {
		return nil, errors.Join(fmt.Errorf("set the profile observer's output formats: %w", err), collector.Close())
	}
	return collector, nil
}

// fingerprintSettings fixes the text form the fingerprint hashes. A row's
// text depends on the session's time zone, date and interval styles, float
// digits and bytea output, so without these the same rows would fingerprint
// differently on two servers configured differently.
const fingerprintSettings = `SELECT set_config('TimeZone', 'UTC', false),
	set_config('DateStyle', 'ISO, MDY', false),
	set_config('IntervalStyle', 'postgres', false),
	set_config('extra_float_digits', '1', false),
	set_config('bytea_output', 'hex', false)`

// MinimumVersion is the oldest server_version_num CheckServer accepts.
// PostgreSQL 13 is the oldest line the profiler is tested on, and the first
// that drops a case's database with the sessions still connected to it ended
// in the same statement.
const MinimumVersion = 130000

// CheckVersion refuses a server older than [MinimumVersion], naming the
// version it runs. versionNum is the server's server_version_num and version
// its server_version.
func CheckVersion(versionNum int, version string) error {
	if versionNum < MinimumVersion {
		return &profiling.Refusal{Reason: fmt.Sprintf(
			"profiling runs on PostgreSQL 13 and later, and this server runs PostgreSQL %s", version)}
	}
	return nil
}

// CheckServer refuses a server older than [MinimumVersion] and a role that
// cannot create databases. A profiled run creates a database for each case,
// and without the privilege the first CREATE DATABASE fails after the run has
// started. Role attributes are not inherited through membership, so the
// role's own attributes decide.
func CheckServer(ctx context.Context, url string) error {
	connection, err := dbschema.ConnectToDatabase(ctx, url)
	if err != nil {
		return fmt.Errorf("connect to check the role: %w", err)
	}
	defer connection.Close()
	var role, version string
	var versionNum int
	var canCreate bool
	if err := connection.QueryRowContext(ctx,
		`SELECT current_user, rolcreatedb OR rolsuper,
	current_setting('server_version_num')::int, current_setting('server_version')
FROM pg_roles WHERE rolname = current_user`,
	).Scan(&role, &canCreate, &versionNum, &version); err != nil {
		return fmt.Errorf("read the role's attributes: %w", err)
	}
	if err := CheckVersion(versionNum, version); err != nil {
		return err
	}
	if !canCreate {
		return &profiling.Refusal{Reason: fmt.Sprintf(
			"role %q has neither CREATEDB nor SUPERUSER, and a profiled run creates a database for each case; "+
				"grant it with ALTER ROLE %s CREATEDB", role, quoteIdent(role))}
	}
	return nil
}

// quoteIdent quotes name as a PostgreSQL identifier.
func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

type collector struct {
	walSchema  string
	connection *dbschema.DatabaseConnection
	session    *sql.Conn
}

func (c *collector) Close() error {
	var errs []error
	if c.session != nil {
		errs = append(errs, c.session.Close())
		c.session = nil
	}
	if c.connection != nil {
		errs = append(errs, c.connection.Close())
		c.connection = nil
	}
	return errors.Join(errs...)
}

func (c *collector) Environment(ctx context.Context) (profiling.Environment, error) {
	env := profiling.Environment{Engine: Dialect, Settings: make(map[string]string)}
	if err := c.session.QueryRowContext(ctx, "SELECT current_setting('server_version')").Scan(&env.ServerVersion); err != nil {
		return profiling.Environment{}, fmt.Errorf("read the server version: %w", err)
	}
	rows, err := c.session.QueryContext(ctx,
		"SELECT name, current_setting(name) FROM pg_settings WHERE name = ANY($1)", settings)
	if err != nil {
		return profiling.Environment{}, fmt.Errorf("read server settings: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return profiling.Environment{}, fmt.Errorf("read server settings: %w", err)
		}
		env.Settings[name] = value
	}
	if err := rows.Err(); err != nil {
		return profiling.Environment{}, fmt.Errorf("read server settings: %w", err)
	}
	return env, nil
}

// recorder is the rewrite recorder. The table is transactional, so a rewrite
// in a transaction that rolls back leaves no row; the sequence is not, so the
// same rewrite still counts. The function runs as its owner, so a migration
// that changes role cannot make the recording fail, and the trigger fires in
// every session_replication_role, so a migration that sets replica mode is
// still observed.
var recorder = []string{
	"CREATE SCHEMA " + Schema,
	"CREATE SEQUENCE " + Schema + ".rewrite_events",
	"CREATE TABLE " + Schema + `.rewrites (
		seq bigint PRIMARY KEY,
		relid oid NOT NULL,
		reason integer NOT NULL,
		query text
	)`,
	"CREATE FUNCTION " + Schema + `.record_rewrite() RETURNS event_trigger
		LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $body$
	BEGIN
		INSERT INTO ` + Schema + `.rewrites (seq, relid, reason, query)
		VALUES (nextval('` + Schema + `.rewrite_events'), pg_event_trigger_table_rewrite_oid(),
			pg_event_trigger_table_rewrite_reason(), left(current_query(), 1000));
	END
	$body$`,
	"CREATE EVENT TRIGGER ptah_profile_table_rewrite ON table_rewrite EXECUTE FUNCTION " + Schema + ".record_rewrite()",
	"ALTER EVENT TRIGGER ptah_profile_table_rewrite ENABLE ALWAYS",
}

func (c *collector) InstallRewriteRecorder(ctx context.Context) error {
	var version int
	if err := c.session.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		return fmt.Errorf("read the server version: %w", err)
	}
	if version < 110000 {
		return fmt.Errorf("%w: the recorder uses EXECUTE FUNCTION, which PostgreSQL 11 introduced", profiling.ErrUnsupported)
	}
	tx, err := c.session.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("install the table_rewrite event trigger: %w", err)
	}
	for _, statement := range recorder {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return errors.Join(
				fmt.Errorf("install the table_rewrite event trigger, which needs a superuser: %w", err),
				tx.Rollback())
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("install the table_rewrite event trigger: %w", err)
	}
	return nil
}

func (c *collector) RewriteMark(ctx context.Context) (int64, error) {
	var mark int64
	err := c.session.QueryRowContext(ctx,
		"SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM "+Schema+".rewrite_events").Scan(&mark)
	if err != nil {
		return 0, fmt.Errorf("read the rewrite count: %w", err)
	}
	return mark, nil
}

func (c *collector) RewritesSince(ctx context.Context, mark int64) (profiling.Rewrites, error) {
	current, err := c.RewriteMark(ctx)
	if err != nil {
		return profiling.Rewrites{}, err
	}
	rows, err := c.session.QueryContext(ctx,
		"SELECT seq, relid::bigint, reason, COALESCE(query, '') FROM "+Schema+".rewrites WHERE seq > $1 ORDER BY seq", mark)
	if err != nil {
		return profiling.Rewrites{}, fmt.Errorf("read recorded rewrites: %w", err)
	}
	defer func() { _ = rows.Close() }()
	result := profiling.Rewrites{Count: current - mark}
	for rows.Next() {
		var event profiling.RewriteEvent
		var reason int
		if err := rows.Scan(&event.Sequence, &event.Relation, &reason, &event.Statement); err != nil {
			return profiling.Rewrites{}, fmt.Errorf("read recorded rewrites: %w", err)
		}
		event.Reasons = rewriteReasons(reason)
		result.Events = append(result.Events, event)
	}
	if err := rows.Err(); err != nil {
		return profiling.Rewrites{}, fmt.Errorf("read recorded rewrites: %w", err)
	}
	return result, nil
}

// rewriteReasons names the bits of pg_event_trigger_table_rewrite_reason().
func rewriteReasons(reason int) []string {
	names := []struct {
		bit  int
		name string
	}{
		{1, "persistence change"},
		{2, "column default"},
		{4, "column type"},
		{8, "access method"},
	}
	var reasons []string
	for _, candidate := range names {
		if reason&candidate.bit != 0 {
			reasons = append(reasons, candidate.name)
		}
	}
	if rest := reason &^ 15; rest != 0 {
		reasons = append(reasons, "reason "+strconv.Itoa(rest))
	}
	return reasons
}

const relationsQuery = `
SELECT c.oid::bigint, quote_ident(n.nspname) || '.' || quote_ident(c.relname), 'table', '', 0::bigint,
	c.relfilenode::bigint, COALESCE(pg_relation_size(c.oid), 0)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'm') AND ` + userRelations + `
UNION ALL
SELECT t.oid::bigint, 'pg_toast.' || quote_ident(t.relname), 'toast', quote_ident(n.nspname) || '.' || quote_ident(c.relname),
	c.oid::bigint, t.relfilenode::bigint, COALESCE(pg_total_relation_size(t.oid), 0)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_class t ON t.oid = c.reltoastrelid
WHERE c.relkind IN ('r', 'm') AND ` + userRelations + `
UNION ALL
SELECT ic.oid::bigint, quote_ident(n.nspname) || '.' || quote_ident(ic.relname), 'index',
	quote_ident(n.nspname) || '.' || quote_ident(c.relname), c.oid::bigint,
	ic.relfilenode::bigint, COALESCE(pg_relation_size(ic.oid), 0)
FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_class c ON c.oid = i.indrelid
	JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'm') AND ` + userRelations + `
ORDER BY 3, 2`

func (c *collector) Relations(ctx context.Context) ([]profiling.Relation, error) {
	rows, err := c.session.QueryContext(ctx, relationsQuery)
	if err != nil {
		return nil, fmt.Errorf("read relations: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var relations []profiling.Relation
	for rows.Next() {
		var relation profiling.Relation
		if err := rows.Scan(&relation.ID, &relation.Name, &relation.Kind, &relation.Table, &relation.TableID,
			&relation.Storage, &relation.Bytes); err != nil {
			return nil, fmt.Errorf("read relations: %w", err)
		}
		relations = append(relations, relation)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read relations: %w", err)
	}
	return relations, nil
}

func (c *collector) Fingerprint(ctx context.Context, exclude []string) (profiling.Fingerprints, error) {
	excluded, err := c.resolve(ctx, exclude)
	if err != nil {
		return profiling.Fingerprints{}, err
	}
	relations, err := c.Relations(ctx)
	if err != nil {
		return profiling.Fingerprints{}, err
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
		// The name comes from quote_ident on the server, so it is safe to
		// place in the statement. The digest sums a 64-bit prefix of the
		// SHA-256 of each row's UTF-8 text as numeric, which does not
		// overflow and does not depend on the order the rows are read in.
		// SHA-256 rather than md5, which a server in FIPS mode refuses.
		query := "SELECT count(*), COALESCE(sum(('x' || substr(encode(sha256(convert_to(t::text, 'UTF8')), 'hex'), 1, 16))" +
			"::bit(64)::bigint::numeric), 0)::text FROM " + relation.Name + " AS t"
		var rowCount int64
		var digest string
		if err := c.session.QueryRowContext(ctx, query).Scan(&rowCount, &digest); err != nil {
			return profiling.Fingerprints{}, fmt.Errorf("fingerprint %s: %w", relation.Name, err)
		}
		sum := sha256.Sum256([]byte(strconv.FormatInt(rowCount, 10) + ":" + digest))
		result.Tables = append(result.Tables, profiling.TableData{
			Table: relation.Name, Rows: rowCount, Fingerprint: hex.EncodeToString(sum[:8]),
		})
	}
	slices.SortFunc(result.Tables, func(a, b profiling.TableData) int { return strings.Compare(a.Table, b.Table) })
	slices.Sort(result.Excluded)
	return result, nil
}

// resolve returns the IDs of the tables identifiers name. An identifier that
// names no table yet is left out: the table it would name holds no rows.
func (c *collector) resolve(ctx context.Context, identifiers []string) (map[uint32]bool, error) {
	ids := make(map[uint32]bool)
	for _, identifier := range identifiers {
		var id uint32
		if err := c.session.QueryRowContext(ctx,
			"SELECT COALESCE(to_regclass($1)::oid, 0)", identifier).Scan(&id); err != nil {
			return nil, fmt.Errorf("resolve %s: %w", identifier, err)
		}
		if id != 0 {
			ids[id] = true
		}
	}
	return ids, nil
}

// locksQuery samples the locks of every session in this database except the
// observer. A granted lock is kept when it is on a relation the test owns; a
// lock somebody waits for is kept whatever it is on, because the wait is the
// fact. Granted locks on catalogs, transaction IDs and advisory keys are what
// every statement takes and would bury the rest.
const locksQuery = `
SELECT l.pid, l.locktype, COALESCE(l.relation::bigint, 0),
	COALESCE(quote_ident(n.nspname) || '.' || quote_ident(c.relname), ''),
	format('%s/%s/%s/%s/%s/%s/%s/%s/%s', l.database, l.relation, l.page, l.tuple, l.virtualxid,
		l.transactionid, l.classid, l.objid, l.objsubid),
	l.mode, l.granted, COALESCE(a.state, ''),
	CASE WHEN l.granted THEN '' ELSE array_to_string(pg_blocking_pids(l.pid), ',') END
FROM pg_locks l
JOIN pg_stat_activity a ON a.pid = l.pid
LEFT JOIN pg_class c ON c.oid = l.relation
	AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE a.datname = current_database() AND l.pid <> pg_backend_pid()
	AND (NOT l.granted OR (l.locktype = 'relation' AND n.nspname IS NOT NULL AND ` + userRelations + `))
ORDER BY l.pid, l.locktype, 4, l.mode`

// writeBlockingModes conflict with RowExclusiveLock, the lock INSERT, UPDATE
// and DELETE take.
var writeBlockingModes = []string{"ShareLock", "ShareRowExclusiveLock", "ExclusiveLock", "AccessExclusiveLock"}

func (c *collector) Locks(ctx context.Context) ([]profiling.Lock, error) {
	rows, err := c.session.QueryContext(ctx, locksQuery)
	if err != nil {
		return nil, fmt.Errorf("sample pg_locks: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var locks []profiling.Lock
	for rows.Next() {
		var lock profiling.Lock
		var blockedBy string
		if err := rows.Scan(&lock.PID, &lock.LockType, &lock.Relation, &lock.RelationName, &lock.Object,
			&lock.Mode, &lock.Granted, &lock.SessionState, &blockedBy); err != nil {
			return nil, fmt.Errorf("sample pg_locks: %w", err)
		}
		lock.BlocksWrites = lock.LockType == "relation" && slices.Contains(writeBlockingModes, lock.Mode)
		for field := range strings.SplitSeq(blockedBy, ",") {
			if pid, err := strconv.Atoi(field); err == nil {
				lock.BlockedBy = append(lock.BlockedBy, pid)
			}
		}
		locks = append(locks, lock)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sample pg_locks: %w", err)
	}
	return locks, nil
}

func (c *collector) DatabaseBytes(ctx context.Context) (int64, error) {
	var size int64
	err := c.session.QueryRowContext(ctx, "SELECT pg_database_size(current_database())").Scan(&size)
	return size, err
}

// PostgreSQL names ordinary temporary files after the backend that created
// them. Match live case sessions and include tablespaces other than pg_default.
const visibleCaseTempFiles = `SELECT COALESCE(sum(f.size), 0)::bigint
FROM pg_tablespace t
CROSS JOIN LATERAL pg_ls_tmpdir(t.oid) AS f
JOIN pg_stat_activity a
  ON f.name ~ ('^pgsql_tmp' || a.pid::text || '[.]')
WHERE t.spcname <> 'pg_global'
  AND a.datname = current_database()
  AND a.pid <> pg_backend_pid()`

func (c *collector) TemporaryBytes(ctx context.Context) (int64, error) {
	var size int64
	err := c.session.QueryRowContext(ctx, visibleCaseTempFiles).Scan(&size)
	return size, err
}
