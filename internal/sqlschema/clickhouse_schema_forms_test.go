package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlschema"
)

// readClickHouse reads sql as a ClickHouse schema file.
func readClickHouse(c *qt.C, sql string) (*schemamodel.Database, error) {
	c.Helper()
	db, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), "clickhouse", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	return &db, err
}

// Each row is a script, and what table t or a then holds.
func TestRead_ClickHouseAssumeConstraint_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      []schemaext.TableAssumption
		checks    int
	}{
		{
			name:   "in CREATE TABLE, beside a CHECK",
			sql:    "CREATE TABLE t (id UInt32, CONSTRAINT c ASSUME id > 0, CONSTRAINT k CHECK (id < 9)) ENGINE = MergeTree ORDER BY id;",
			want:   []schemaext.TableAssumption{{Name: "c", Expression: "id > 0"}},
			checks: 1,
		},
		{
			name: "parentheses around the whole condition",
			sql:  "CREATE TABLE t (id UInt32, CONSTRAINT c ASSUME (id > 0 OR id IN (1, 2))) ENGINE = MergeTree ORDER BY id;",
			want: []schemaext.TableAssumption{{Name: "c", Expression: "id > 0 OR id IN (1, 2)"}},
		},
		{
			name: "added and dropped by ALTER TABLE",
			sql: "CREATE TABLE t (id UInt32, CONSTRAINT c ASSUME id > 0) ENGINE = MergeTree ORDER BY id;" +
				"ALTER TABLE t ADD CONSTRAINT d ASSUME id < 9; ALTER TABLE t DROP CONSTRAINT c;",
			want: []schemaext.TableAssumption{{Name: "d", Expression: "id < 9"}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := readClickHouse(c, test.sql)
			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].Assumptions, qt.DeepEquals, test.want)
			c.Assert(db.Constraints, qt.HasLen, test.checks)
		})
	}
}

func TestRead_ClickHouseDatabaseEngine_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      schemamodel.Schema
	}{
		{name: "an engine", sql: "CREATE DATABASE a ENGINE = Atomic;", want: schemamodel.Schema{Name: "a", Engine: "Atomic"}},
		{
			name: "as SHOW CREATE DATABASE prints it", sql: "CREATE DATABASE a\nENGINE = Lazy(60)\nCOMMENT 'it\\'s'",
			want: schemamodel.Schema{Name: "a", Engine: "Lazy(60)", Comment: "it's"},
		},
		{
			name: "with settings", sql: "CREATE DATABASE a ENGINE = MySQL('h:1', 'db', 'u', 'p') SETTINGS read_write_timeout = 10;",
			want: schemamodel.Schema{Name: "a", Engine: "MySQL('h:1', 'db', 'u', 'p') SETTINGS read_write_timeout = 10"},
		},
		{name: "a comment alone", sql: "CREATE DATABASE a COMMENT 'x';", want: schemamodel.Schema{Name: "a", Comment: "x"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := readClickHouse(c, test.sql)
			c.Assert(err, qt.IsNil)
			c.Assert(db.Schemas, qt.DeepEquals, []schemamodel.Schema{test.want})
		})
	}
}

// copySource is the table the copies below take their structure from.
const copySource = "CREATE TABLE b (id UInt32, d Date TTL d + INTERVAL 1 DAY, CONSTRAINT k CHECK id < 9, CONSTRAINT s ASSUME id > 0, " +
	"INDEX i id TYPE minmax) ENGINE = MergeTree PARTITION BY id % 2 PRIMARY KEY id ORDER BY (id, id + 1) " +
	"TTL d + INTERVAL 9 DAY SETTINGS index_granularity = 4096 COMMENT 'bc';\n"

// The server's own copies are compared with these in
// TestApplyClickHouseTableCopyE2E.
func TestRead_ClickHouseTableCopy_HappyPath(t *testing.T) {
	type copied struct {
		Settings map[string]string
		Indexes  int
		TTL      bool
	}
	for _, test := range []struct {
		name, sql string
		want      copied
	}{
		{
			name: "no engine takes everything", sql: "CREATE TABLE a AS b;",
			want: copied{Indexes: 1, TTL: true, Settings: map[string]string{
				"engine": "MergeTree", "partition_by": "id % 2", "primary_key": "id", "order_by": "(id, id + 1)",
				"ttl": "d + INTERVAL 9 DAY", "settings": "index_granularity = 4096", "comment": "bc",
			}},
		},
		{
			name: "a MergeTree engine takes the keys and not the TTL and the settings", sql: "CREATE TABLE a AS b ENGINE = ReplacingMergeTree ORDER BY id COMMENT 'mine';",
			want: copied{Indexes: 1, TTL: true, Settings: map[string]string{
				"engine": "ReplacingMergeTree", "partition_by": "id % 2", "primary_key": "id", "order_by": "id", "comment": "mine",
			}},
		},
		{
			name: "another engine takes the columns and the constraints", sql: "CREATE TABLE a AS b ENGINE = Distributed('c', 'default', 'b');",
			want: copied{Settings: map[string]string{"engine": "Distributed('c', 'default', 'b')", "comment": "bc"}},
		},
		{
			name: "the engine ahead of AS, and an empty comment", sql: "CREATE TABLE a ENGINE = Memory AS b COMMENT '';",
			want: copied{Settings: map[string]string{"engine": "Memory"}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := readClickHouse(c, copySource+test.sql)
			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 2)
			table := db.Tables[0]
			c.Assert(table.Name, qt.Equals, "a")
			c.Assert(table.Overrides["clickhouse"], qt.DeepEquals, test.want.Settings)
			c.Assert(table.Comment, qt.Equals, test.want.Settings["comment"])
			c.Assert(table.Assumptions, qt.DeepEquals, []schemaext.TableAssumption{{Name: "s", Expression: "id > 0"}})
			c.Assert(columnNames(db, table.StructName), qt.DeepEquals, []string{"id", "d"})
			c.Assert(db.Fields[len(db.Fields)-1].Facets.IsZero(), qt.Equals, !test.want.TTL)
			c.Assert(db.Constraints[1].Table, qt.Equals, "a")
			c.Assert(db.Indexes, qt.HasLen, 1+test.want.Indexes)
		})
	}
}

// A copy is the source table where the statement stands.
func TestRead_ClickHouseTableCopy_FollowsTheStatementsBeforeIt(t *testing.T) {
	c := qt.New(t)
	db, err := readClickHouse(c, "CREATE TABLE b (id UInt32) ENGINE = MergeTree ORDER BY id; ALTER TABLE b ADD COLUMN early UInt8;"+
		"CREATE TABLE a AS b ENGINE = Memory; ALTER TABLE b ADD COLUMN late UInt8; ALTER TABLE a ADD COLUMN own UInt8;")
	c.Assert(err, qt.IsNil)
	c.Assert(columnNames(db, db.Tables[1].StructName), qt.DeepEquals, []string{"id", "early", "late"})
	c.Assert(columnNames(db, db.Tables[0].StructName), qt.DeepEquals, []string{"id", "early", "own"})
}

func columnNames(db *schemamodel.Database, structName string) []string {
	var names []string
	for _, field := range db.Fields {
		if field.StructName == structName {
			names = append(names, field.Name)
		}
	}
	return names
}

// Each row is a form a schema file cannot declare, and the refusal names it.
func TestRead_ClickHouseForms_FailurePath(t *testing.T) {
	const b = "CREATE TABLE b (id UInt32) ENGINE = MergeTree ORDER BY id;"
	for _, test := range []struct {
		name, sql, want string
		is              error
	}{
		{
			name: "no column list", sql: "CREATE TABLE ts ENGINE = TimeSeries;", is: ptaherr.ErrUnsupportedFeature,
			want: ".*CREATE TABLE ts states no columns, and only a server answers which columns the engine TimeSeries gives it.*",
		},
		{
			name: "a table function", sql: "CREATE TABLE a AS numbers(3) ENGINE = Memory;", is: ptaherr.ErrUnsupportedFeature,
			want: `.*CREATE TABLE a AS numbers\(\.\.\.\) takes its columns from a table function.*`,
		},
		{
			name: "a copy with the rows", sql: b + "CREATE TABLE a CLONE AS b;", is: ptaherr.ErrUnsupportedFeature,
			want: ".*CREATE TABLE a CLONE AS copies the rows of another table.*",
		},
		{
			name: "a view", sql: "CREATE VIEW v AS SELECT 1 AS x; CREATE TABLE a AS v ENGINE = Memory;", is: sqlschema.ErrUnmodeledStatement,
			want: ".*CREATE TABLE a AS v takes the columns of v, which is no table this schema declares before it.*",
		},
		{
			name: "a table declared later", sql: "CREATE TABLE a AS b ENGINE = Memory;" + b, is: sqlschema.ErrUnmodeledStatement,
			want: ".*CREATE TABLE a AS b takes the columns of b, which is no table this schema declares before it.*",
		},
		{
			name: "a storage clause without an engine", sql: b + "CREATE TABLE a AS b ORDER BY tuple();", is: ptaherr.ErrUnsupportedFeature,
			want: ".*CREATE TABLE a AS b writes ORDER BY without ENGINE.*",
		},
		{
			name: "a column list beside AS", sql: b + "CREATE TABLE a (x UInt8) AS b ENGINE = Memory;", is: ptaherr.ErrUnsupportedFeature,
			want: ".*CREATE TABLE a states its columns, or the query or table it takes them from, before AS b.*",
		},
		{
			name: "a database on a cluster", sql: "CREATE DATABASE a ON CLUSTER c ENGINE = Atomic;", is: ptaherr.ErrUnsupportedFeature,
			want: ".*CREATE DATABASE a ON CLUSTER.*",
		},
		{
			name: "one name for a CHECK and an ASSUME", is: schemaprep.ErrDuplicateCheckName,
			sql:  "CREATE TABLE t (id UInt32, CONSTRAINT c ASSUME id > 0, CONSTRAINT c CHECK id > 1) ENGINE = MergeTree ORDER BY id;",
			want: `.*table "t" declares CHECK "c" and ASSUME "c", and a table has one name for its CHECK and ASSUME constraints together`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := readClickHouse(c, test.sql)
			c.Assert(err, qt.ErrorIs, test.is)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
