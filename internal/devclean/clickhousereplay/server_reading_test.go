package clickhousereplay_test

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/dataext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/devclean/replay"
)

// measuredSettingTypes are settings of 26.11 with the type its
// system.settings gives them. 24.10 gives limit and offset the type UInt64 and
// max_block_size UInt64, and has no page, format, input_format,
// output_format, format_schema_source, format_schema_message_name or database.
var measuredSettingTypes = map[string]string{
	"additional_result_filter": "String", "additional_table_filters": "Map", "allow_experimental_json_type": "Bool",
	"allow_settings_after_format_in_insert": "Bool", "alter_sync": "UInt64", "async_insert": "Bool", "database": "String", "dialect": "Dialect",
	"date_time_input_format": "DateTimeInputFormat", "distributed_ddl_output_mode": "DistributedDDLOutputMode",
	"enable_analyzer": "Bool", "enable_writes_to_query_cache": "Bool", "format": "String", "implicit_select": "Bool",
	"format_csv_delimiter": "Char", "format_schema": "String", "format_schema_message_name": "String",
	"format_schema_source": "String", "input_format": "String", "input_format_allow_errors_num": "UInt64",
	"input_format_record_errors_file_path":                "String",
	"input_format_values_deduce_templates_of_expressions": "Bool",
	"input_format_values_interpret_expressions":           "Bool", "insert_deduplication_token": "String",
	"join_algorithm": "JoinAlgorithm", "lightweight_mutation_projection_mode": "LightweightMutationProjectionMode",
	"limit": "Double", "max_block_size": "NonZeroUInt64", "max_execution_time": "Seconds",
	"max_result_rows": "UInt64", "max_threads": "MaxThreads", "mutations_sync": "UInt64", "offset": "Double",
	"optimize_on_insert": "Bool", "output_format": "String", "page": "Double", "query_cache_share_between_users": "Bool",
	"query_cache_ttl": "Seconds", "result_overflow_mode": "OverflowMode", "read_overflow_mode": "OverflowMode", "read_overflow_mode_leaf": "OverflowMode",
	"sort_overflow_mode": "OverflowMode", "distinct_overflow_mode": "OverflowMode", "timeout_overflow_mode": "OverflowMode",
	"session_timezone": "Timezone", "use_query_cache": "Bool", "wait_for_async_insert": "Bool",
}

// measuredStorageSettings are MergeTree settings both lines list in
// system.merge_tree_settings, but table_disk, which 26.11 alone has.
var measuredStorageSettings = []string{
	"allow_nullable_key", "async_insert", "disk", "index_granularity", "lightweight_mutation_projection_mode",
	"max_compress_block_size", "merge_with_ttl_timeout", "min_compress_block_size",
	"ratio_of_defaults_for_sparse_serialization", "remote_fs_zero_copy_zookeeper_path", "storage_policy", "table_disk",
}

// settingTypeLines renders settings as the guard's query of system.settings
// returns them: a name, a tab and its type on each line.
func settingTypeLines(settings map[string]string) string {
	var lines []string
	for name, settingType := range settings {
		lines = append(lines, name+"\t"+settingType)
	}
	return strings.Join(lines, "\n")
}

// changedSettingLines renders settings as the guard's read of the settings a
// session changes returns them: the hex of the table filters, then a name,
// the hex of the value and of the server's default, and the type on each line.
func changedSettingLines(filters string, changed [][4]string) string {
	lines := []string{hex.EncodeToString([]byte(filters))}
	for _, setting := range changed {
		lines = append(lines, setting[0]+"\t"+hex.EncodeToString([]byte(setting[1]))+"\t"+
			hex.EncodeToString([]byte(setting[2]))+"\t"+setting[3])
	}
	return strings.Join(lines, "\n")
}

// typedSessionGuard is the ClickHouse guard of a run on a server that prints
// each statement as written and lists the settings [measuredSettingTypes]
// and [measuredStorageSettings] give.
func typedSessionGuard(c *qt.C) replay.Guard {
	c.Helper()
	return sessionGuard(c, printingServer{sent: new([]string)})
}

// printingServer is a dev session on an Atomic database of a server with one
// Keeper connection, whose default replica path names the table's UUID. It
// changes the settings changed lists, each a name, a value, the server's
// default and its type, and the table filters filters holds, none where it is empty, and
// lists the settings of [measuredSettingTypes] and [measuredStorageSettings].
// Its formatQuery prints printed back for every statement, or, where printed
// is empty, the statement with its comments taken out, which is how the
// server prints a statement every reader reads alike. sent records the texts
// formatQuery was asked to print.
type printingServer struct {
	printed string
	err     error
	sent    *[]string
	changed [][4]string
	// settings are the names of the settings the server has beside the ones
	// the session changes.
	settings []string
	filters  string
	// readonly is what the session's probe of the cleanup's drop settings
	// reads, and dropSettingsErr the error the server refuses that probe
	// with, none where it is nil.
	readonly        uint64
	dropSettingsErr error
	// probes records the probes of the drop settings the session was sent,
	// where it is not nil.
	probes *[]string
	// tableFunctions and catalog are what the reads of the server's table
	// functions and of its catalog's tables return, one name per line.
	tableFunctions string
	catalog        string
	// version is what the session's read of the server's version returns,
	// 26.11.1.1 where it is empty, and dropDenied makes the check of the
	// cleanup's grants answer 0. grantChecks records the grant checks the
	// session was sent, where it is not nil.
	version     string
	dropDenied  bool
	grantChecks *[]string
	// uuidSettingErr is the error the server refuses the probe of the
	// setting the cleanup reads view storage under with, none where it is
	// nil, and uuidProbes records those probes, where it is not nil.
	uuidSettingErr error
	uuidProbes     *[]string
	// enabledRoles, defaultRoles and user are what enabledRoles(),
	// defaultRoles() and currentUser() answer.
	enabledRoles []string
	defaultRoles []string
	user         string
	// catalogErrs holds, by system table, the error the server answers the
	// probe of a read of that table with; a table it does not hold is read.
	catalogErrs map[string]error
}

func (s printingServer) QueryRowContext(_ context.Context, query string, args ...any) dataext.Row {
	switch {
	case strings.Contains(query, "formatQuery"):
		statement := args[0].(string)
		*s.sent = append(*s.sent, statement)
		printed := s.printed
		if printed == "" {
			printed = strings.TrimSpace(sqlutil.StripCommentsForSession(statement, "clickhouse", capability.Capabilities{}))
		}
		return answer{text: printed, err: s.err}
	case strings.Contains(query, "system.table_functions"):
		return answer{text: s.tableFunctions}
	case strings.Contains(query, "NOT startsWith(engine, 'System')"):
		return answer{text: s.catalog}
	case strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil"):
		if s.uuidProbes != nil {
			*s.uuidProbes = append(*s.uuidProbes, query)
		}
		return answer{count: 1, err: s.uuidSettingErr}
	case strings.Contains(query, "getSetting('readonly')"):
		if s.probes != nil {
			*s.probes = append(*s.probes, query)
		}
		return answer{count: s.readonly, err: s.dropSettingsErr}
	case strings.Contains(query, "WHERE changed"):
		return answer{text: changedSettingLines(cmp.Or(s.filters, "{}"), s.changed)}
	case strings.Contains(query, "splitByChar"):
		asked := strings.Split(args[0].(string), "\n")
		return answer{text: strings.Join(slices.DeleteFunc(asked, func(name string) bool { return !slices.Contains(s.settings, name) }), "\n")}
	case strings.Contains(query, "version()"):
		return answer{text: cmp.Or(s.version, "26.11.1.1")}
	case strings.Contains(query, "enabledRoles()"):
		return answer{roles: s.enabledRoles, defaults: s.defaultRoles, text: s.user}
	case strings.HasSuffix(query, " WHERE 0"):
		for table, err := range s.catalogErrs {
			if strings.Contains(query, " "+table+" ") {
				return answer{err: err}
			}
		}
		return answer{}
	case strings.HasPrefix(query, "CHECK GRANT"):
		if s.grantChecks != nil {
			*s.grantChecks = append(*s.grantChecks, query)
		}
		granted := uint64(1)
		if s.dropDenied {
			granted = 0
		}
		return answer{count: granted}
	case strings.Contains(query, "system.merge_tree_settings"):
		return answer{text: strings.Join(measuredStorageSettings, "\n")}
	case strings.Contains(query, "system.settings"):
		return answer{text: settingTypeLines(measuredSettingTypes)}
	case strings.Contains(query, "system.databases"):
		return answer{text: "Atomic"}
	case strings.Contains(query, "default_replica_path"):
		return answer{text: "/clickhouse/tables/{uuid}/{shard}"}
	default:
		return answer{count: 1}
	}
}

// answer is one row of the session: a text, a count, or an error.
type answer struct {
	text  string
	count uint64
	err   error
	// roles is the array a read of roles answers first, and defaults the
	// array it answers second, with text after them.
	roles    []string
	defaults []string
}

func (a answer) Scan(dest ...any) error {
	if a.err != nil {
		return a.err
	}
	switch target := dest[0].(type) {
	case *string:
		*target = a.text
	case *uint64:
		*target = a.count
	case *[]string:
		*target = a.roles
	}
	for _, rest := range dest[1:] {
		switch target := rest.(type) {
		case *[]string:
			*target = a.defaults
		case *string:
			*target = a.text
		}
	}
	return nil
}

func (a answer) Err() error { return a.err }

// sessionGuard is the ClickHouse guard of a run on server.
func sessionGuard(c *qt.C, server printingServer) replay.Guard {
	c.Helper()
	reader, ok := clickHouseGuard(c).(replay.SessionGuard)
	c.Assert(ok, qt.IsTrue)
	guard, err := reader.ValidateSession(c.Context(), server, replay.Scope{Database: "ptah_dev"})
	c.Assert(err, qt.IsNil)
	return guard
}

// The guard accepts a statement the server prints back with the same object,
// engines, engine string arguments and written-to names, however the server
// quotes and spaces it. An INSERT is printed up to its rows, which the server
// reads with the input format, and text the guard reads as comments is
// printed with a probe statement after it.
func TestSessionGuardValidate_HappyPathServerReading(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		printed   string
		wantSent  []string
	}{
		{
			name:      "the server prints the statement in its own layout",
			statement: "create table events (id UInt64) engine=MergeTree order by id -- sorted",
			printed:   "CREATE TABLE events\n(\n    `id` UInt64\n)\nENGINE = MergeTree\nORDER BY id",
			wantSent:  []string{"create table events (id UInt64) engine=MergeTree order by id -- sorted"},
		},
		{
			name:      "typographic quotes the server prints in its own quoting",
			statement: "CREATE TABLE “x y” (s String DEFAULT ‘a’) ENGINE = Memory",
			printed:   "CREATE TABLE `x y`\n(\n    `s` String DEFAULT 'a'\n)\nENGINE = Memory",
			wantSent:  []string{"CREATE TABLE “x y” (s String DEFAULT ‘a’) ENGINE = Memory"},
		},
		{
			name:      "an empty argument list the server prints as the bare engine",
			statement: "CREATE TABLE events (id UInt64) ENGINE = MergeTree() ORDER BY id",
			printed:   "CREATE TABLE events\n(\n    `id` UInt64\n)\nENGINE = MergeTree\nORDER BY id",
			wantSent:  []string{"CREATE TABLE events (id UInt64) ENGINE = MergeTree() ORDER BY id"},
		},
		{
			name:      "an engine path the server prints with its escapes",
			statement: `CREATE TABLE events (id UInt64) ENGINE = Merge(currentDatabase(), $$^ev'$$)`,
			printed:   `CREATE TABLE events (` + "`id`" + ` UInt64) ENGINE = Merge(currentDatabase(), '^ev\'')`,
			wantSent:  []string{`CREATE TABLE events (id UInt64) ENGINE = Merge(currentDatabase(), $$^ev'$$)`},
		},
		{
			name:      "the rows of an INSERT",
			statement: "INSERT INTO events (id) VALUES (1), (2)",
			printed:   "INSERT INTO events (id) FORMAT Values",
			wantSent:  []string{"INSERT INTO events (id) VALUES"},
		},
		{
			name:      "the rows of an INSERT in a named format",
			statement: "INSERT INTO TABLE events FORMAT CSV\n1\n2",
			printed:   "INSERT INTO events FORMAT CSV",
			wantSent:  []string{"INSERT INTO TABLE events FORMAT CSV"},
		},
		{
			name:      "a statement that is all comments",
			statement: "-- nothing to run",
			printed:   "SELECT 1",
			wantSent:  []string{"-- nothing to run\nSELECT 1"},
		},
		{
			name:      "the rows of an INSERT with settings",
			statement: "INSERT INTO events SETTINGS async_insert = 0, wait_for_async_insert = 1 VALUES (1), (2)",
			printed:   "INSERT INTO events SETTINGS async_insert = 0, wait_for_async_insert = 1 FORMAT Values",
			wantSent:  []string{"INSERT INTO events SETTINGS async_insert = 0, wait_for_async_insert = 1 VALUES"},
		},
		{
			name:      "a query after settings with an alias named values",
			statement: "INSERT INTO events SETTINGS max_threads = 1 SELECT id FROM src values WHERE id IN (SELECT 1)",
			printed:   "INSERT INTO events SETTINGS max_threads = 1 SELECT id FROM src AS values WHERE id IN (SELECT 1)",
			wantSent:  []string{"INSERT INTO events SETTINGS max_threads = 1 SELECT id FROM src values WHERE id IN (SELECT 1)"},
		},
		{
			name:      "map rows",
			statement: "INSERT INTO seed (id, m) VALUES (1, {'tier': 1})",
			printed:   "INSERT INTO seed (id, m) FORMAT Values",
			wantSent:  []string{"INSERT INTO seed (id, m) VALUES"},
		},
		{
			name:      "a hex escape the server prints as the byte",
			statement: `CREATE TABLE events (id UInt64) ENGINE = Merge(currentDatabase(), '^fr\x5ft$')`,
			printed:   "CREATE TABLE events (`id` UInt64) ENGINE = Merge(currentDatabase(), '^fr_t$')",
			wantSent:  []string{`CREATE TABLE events (id UInt64) ENGINE = Merge(currentDatabase(), '^fr\x5ft$')`},
		},
		{
			name:      "a placeholder a plain view stores",
			statement: "CREATE VIEW v AS SELECT x FROM t WHERE x = {p:Int32}",
			printed:   "CREATE VIEW v AS SELECT x FROM t WHERE x = {p:Int32}",
			wantSent:  []string{"CREATE VIEW v AS SELECT x FROM t WHERE x = {p:Int32}"},
		},
		{
			name:      "a table called only whose action the server prints in parentheses",
			statement: "ALTER TABLE only ADD COLUMN x Int32",
			printed:   "ALTER TABLE only (ADD COLUMN `x` Int32)",
			wantSent:  []string{"ALTER TABLE only ADD COLUMN x Int32"},
		},
		{
			name:      "a table called concurrently whose action the server prints in parentheses",
			statement: "ALTER TABLE concurrently DROP COLUMN x",
			printed:   "ALTER TABLE concurrently (DROP COLUMN x)",
			wantSent:  []string{"ALTER TABLE concurrently DROP COLUMN x"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var sent []string

			err := sessionGuard(c, printingServer{printed: test.printed, sent: &sent}).
				Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
			c.Assert(sent, qt.DeepEquals, test.wantSent)
		})
	}
}

// A table of a bare Replicated MergeTree engine is sent with a fresh UUID, and
// the server reads that statement too: it has to read the UUID on the table
// the guard reads.
func TestSessionGuardValidate_HappyPathRewrittenStatement(t *testing.T) {
	c := qt.New(t)
	var sent []string
	statement := "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id"

	err := sessionGuard(c, printingServer{sent: &sent}).Validate(statement, replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.IsNil)
	c.Assert(sent, qt.HasLen, 2)
	c.Assert(sent[0], qt.Equals, statement)
	c.Assert(sent[1], qt.Matches, `CREATE TABLE events UUID '[0-9a-f-]{36}' \(id UInt64\) ENGINE = ReplicatedMergeTree ORDER BY id`)
}

// The guard refuses a statement it accepts as written when the server prints
// it back as something the guard refuses, or as another object, engine,
// engine argument, written-to name or table UUID. The printed texts stand for
// a spelling the guard's lexer reads otherwise than the server, whichever it
// is: each statement as written reads alike to every reader the guard knows.
func TestSessionGuardValidate_FailurePathServerReading(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		printed   string
		wantErr   string
	}{
		{
			name:      "an engine that reaches past the dev database",
			statement: "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id",
			printed:   "CREATE TABLE events\n(\n    `id` UInt64\n)\nENGINE = URL('http://127.0.0.1:1/x', CSV)",
			wantErr: `clickhouse migration replay rejects statement the server reads otherwise because ClickHouse prints it back ` +
				`without comments and in its own quoting, and in that reading the guard refuses URL table engine, because ` +
				`its effects cannot be confined to the dev database; write the statement as formatQuery prints it back, ` +
				`and confine what it does to the dev database`,
		},
		{
			name:      "a replica path another table may own",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			printed:   "CREATE TABLE events (`id` UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/01/prod_events', 'r2') ORDER BY id",
			wantErr:   `.* in that reading the guard refuses REPLICATEDMERGETREE table engine, because its replica path "/clickhouse/tables/01/prod_events" does not contain \{uuid\}.*`,
		},
		{
			name:      "another table",
			statement: "CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id",
			printed:   "CREATE TABLE other (`id` UInt64) ENGINE = MergeTree ORDER BY id",
			wantErr: `.* the server reads it as acting on "TABLE \\"other\\"" where the guard reads "TABLE \\"events\\""; ` +
				`write the name of the object it acts on so that formatQuery prints what the text shows: a comment, ` +
				`a typographic quote, a heredoc tag or an escape in or around them is read one way by Ptah and another by the server`,
		},
		{
			name:      "another string argument of an engine both accept",
			statement: "CREATE TABLE events (id UInt64) ENGINE = Merge(currentDatabase(), '^a')",
			printed:   "CREATE TABLE events (`id` UInt64) ENGINE = Merge(currentDatabase(), '^b')",
			wantErr:   `.* the server reads the engine clauses \[MERGE\("\^b"\)\] where the guard reads \[MERGE\("\^a"\)\]; write the engine clauses and their arguments so .*`,
		},
		{
			name:      "another table written to",
			statement: "INSERT INTO a SELECT 1",
			printed:   "INSERT INTO b SELECT 1",
			wantErr:   `.* the server reads the written-to names \["b"\] where the guard reads \["a"\]; write the names after INTO and TO so .*`,
		},
		{
			name:      "a statement in text the guard reads as comments",
			statement: "-- nothing to run",
			printed:   "TRUNCATE TABLE events",
			wantErr:   `.* the server reads a statement in text the guard reads as comments; remove the text, or write it as a statement outside the comments`,
		},
		{
			name:      "a table UUID the server does not read where the replay puts it",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			printed:   "CREATE TABLE events (`id` UInt64) ENGINE = ReplicatedMergeTree ORDER BY id",
			wantErr: `.* with the table UUID the replay adds after the table name, the server reads the table UUID "" where the guard ` +
				`reads "[0-9a-f-]{36}"; write the table name and the text after it so .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var sent []string

			err := sessionGuard(c, printingServer{printed: test.printed, sent: &sent}).
				Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A run that trusts its SQL still asks the server how it reads a statement,
// and refuses one the server reads as acting on another object: the guard
// can only say where a statement acts from a reading the server shares.
func TestSessionGuardValidate_FailurePathServerReadingOnATrustedRun(t *testing.T) {
	c := qt.New(t)
	var sent []string

	err := sessionGuard(c, printingServer{printed: "CREATE TABLE other (`id` UInt64) ENGINE = MergeTree ORDER BY id", sent: &sent}).
		Validate("CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id", replay.Scope{Database: "ptah_dev", TrustedSQL: true})

	c.Assert(err, qt.ErrorIs, replay.ErrRefused)
	c.Assert(err, qt.ErrorMatches, `.* the server reads it as acting on "TABLE \\"other\\"" where the guard reads "TABLE \\"events\\""; .*`)
	c.Assert(sent, qt.DeepEquals, []string{"CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id"})
}

// errNotRead is the error of a server that cannot print a statement back.
var errNotRead = errors.New("Code: 62. Syntax error")

// A statement the server cannot print back is not run: the guard cannot
// confirm the server reads it as the guard does. The error is not a refusal,
// which trust or another realm could lift.
func TestSessionGuardValidate_FailurePathServerCannotRead(t *testing.T) {
	c := qt.New(t)
	var sent []string

	err := sessionGuard(c, printingServer{err: errNotRead, sent: &sent}).
		Validate("CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id", replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorIs, errNotRead)
	c.Assert(err, qt.Not(qt.ErrorIs), replay.ErrRefused)
	c.Assert(err, qt.ErrorMatches, `ClickHouse could not print the statement back with formatQuery, so the replay guard `+
		`cannot confirm that the server reads it as the guard does: Code: 62. Syntax error`)
}
