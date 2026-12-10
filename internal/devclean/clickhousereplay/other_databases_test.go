package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A statement that reads an object of a database other than the dev database
// is refused on a run that does not trust its SQL: a qualified table where a
// table expression begins, the dictionary or Join table a function names, the
// database of merge, loop and the mergeTree* functions and of the Merge
// engine, and a host hasColumnInTable connects to. An argument the guard
// cannot read as a name is refused too, and so is the target database's own
// name on a shadow replay, which does not rename it.
func TestGuardValidate_FailurePathOtherDatabaseObject(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{name: "a URL table of another database", statement: "INSERT INTO ptah_dev.t SELECT * FROM prod.url_table", wantErr: `clickhouse migration replay rejects prod.url_table outside the dev database because .*`},
		{name: "a quoted qualified name in a view", statement: "CREATE VIEW ptah_dev.v AS SELECT * FROM `prod`.\"orders\"", wantErr: `clickhouse migration replay rejects prod.orders outside the dev database because .*`},
		{name: "a join", statement: "INSERT INTO ptah_dev.t SELECT a.x FROM ptah_dev.a AS a JOIN prod.b AS b ON a.x = b.x", wantErr: `clickhouse migration replay rejects prod.b outside the dev database .*`},
		{name: "a comma join", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a, prod.b", wantErr: `clickhouse migration replay rejects prod.b outside the dev database .*`},
		{name: "a table after IN", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a WHERE x IN prod.ids", wantErr: `clickhouse migration replay rejects prod.ids outside the dev database .*`},
		{name: "a subquery of a mutation", statement: "ALTER TABLE ptah_dev.t DELETE WHERE x IN (SELECT x FROM prod.ids)", wantErr: `clickhouse migration replay rejects prod.ids outside the dev database .*`},
		{name: "the structure of CREATE TABLE AS", statement: "CREATE TABLE ptah_dev.t AS prod.orders ENGINE = MergeTree ORDER BY tuple()", wantErr: `clickhouse migration replay rejects prod.orders outside the dev database .*`},
		{name: "DESCRIBE TABLE", statement: "DESCRIBE TABLE prod.orders", wantErr: `clickhouse migration replay rejects prod.orders outside the dev database .*`},
		{name: "a partition attached from another database", statement: "ALTER TABLE ptah_dev.t ATTACH PARTITION tuple() FROM prod.orders", wantErr: `clickhouse migration replay rejects prod.orders outside the dev database .*`},
		{name: "a dictionary named in a string", statement: "INSERT INTO ptah_dev.t SELECT dictGet('prod.http_dict', 'v', toUInt64(1))", wantErr: `clickhouse migration replay rejects prod.http_dict outside the dev database .*`},
		{name: "a dictionary named by a qualified name", statement: "INSERT INTO ptah_dev.t SELECT dictGetOrDefault(prod.http_dict, 'v', 1, 'x')", wantErr: `clickhouse migration replay rejects prod.http_dict outside the dev database .*`},
		{name: "a dictionary named by an expression", statement: "INSERT INTO ptah_dev.t SELECT dictHas(concat('pr', 'od.d'), 1)", wantErr: `clickhouse migration replay rejects an object named by concat\('pr','od.d'\) outside the dev database .*`},
		{
			// A name computed from the dev database is refused too: the guard does not
			// evaluate the expression, so it cannot say which database it names.
			name:      "a dictionary named from the current database",
			statement: "INSERT INTO ptah_dev.t SELECT dictGetOrDefault(concat(currentDatabase(), '.d'), 'v', id, '') FROM ptah_dev.s",
			wantErr:   `clickhouse migration replay rejects an object named by concat\(currentDatabase\(\),'.d'\) outside the dev database .*`,
		},
		{name: "a Join table", statement: "INSERT INTO ptah_dev.t SELECT joinGet('prod.j', 'v', 1)", wantErr: `clickhouse migration replay rejects prod.j outside the dev database .*`},
		{name: "the dictionary table function", statement: "INSERT INTO ptah_dev.t SELECT * FROM dictionary('prod.http_dict')", wantErr: `clickhouse migration replay rejects prod.http_dict outside the dev database .*`},
		{name: "merge over another database", statement: "INSERT INTO ptah_dev.t SELECT * FROM merge('prod', '.*')", wantErr: `clickhouse migration replay rejects database prod outside the dev database .*`},
		{name: "merge over a database pattern", statement: "INSERT INTO ptah_dev.t SELECT * FROM merge(REGEXP('pro.*'), '.*')", wantErr: `clickhouse migration replay rejects an object named by REGEXP\('pro.\*'\) outside the dev database .*`},
		{name: "the Merge engine over another database", statement: "CREATE TABLE ptah_dev.m (x Int32) ENGINE = Merge('prod', '.*')", wantErr: `clickhouse migration replay rejects database prod outside the dev database .*`},
		{name: "loop over a database and a table", statement: "INSERT INTO ptah_dev.t SELECT * FROM loop(prod, orders) LIMIT 1", wantErr: `clickhouse migration replay rejects database prod outside the dev database .*`},
		{name: "loop over a qualified table", statement: "INSERT INTO ptah_dev.t SELECT * FROM loop(prod.orders) LIMIT 1", wantErr: `clickhouse migration replay rejects prod.orders outside the dev database .*`},
		{name: "mergeTreeIndex", statement: "INSERT INTO ptah_dev.t SELECT * FROM mergeTreeIndex('prod', 'orders')", wantErr: `clickhouse migration replay rejects database prod outside the dev database .*`},
		{name: "a time series table", statement: "INSERT INTO ptah_dev.t SELECT * FROM timeSeriesData(prod.ts)", wantErr: `clickhouse migration replay rejects prod.ts outside the dev database .*`},
		{name: "a table named by UUID", statement: "INSERT INTO ptah_dev.t SELECT * FROM mergeTreeAnalyzeIndexesUUID('00000000-0000-0000-0000-000000000000')", wantErr: `clickhouse migration replay rejects a table named by UUID outside the dev database .*`},
		{name: "hasColumnInTable over another database", statement: "INSERT INTO ptah_dev.t SELECT hasColumnInTable('prod', 'orders', 'x')", wantErr: `clickhouse migration replay rejects database prod outside the dev database .*`},
		{name: "hasColumnInTable given a host", statement: "INSERT INTO ptah_dev.t SELECT hasColumnInTable('127.0.0.1:9', 'u', 'ptah_dev', 'orders', 'x')", wantErr: `clickhouse migration replay rejects a table on the host hasColumnInTable names outside the dev database .*`},
		{name: "a catalog name in another letter case", statement: "INSERT INTO ptah_dev.t SELECT name FROM SYSTEM.tables", wantErr: `clickhouse migration replay rejects SYSTEM.tables outside the dev database .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A shadow replay does not rename the target database, so a migration that
// qualifies a read with the target's name reads the target, and is refused
// like any other database.
func TestGuardValidate_FailurePathTargetDatabaseOnShadowReplay(t *testing.T) {
	c := qt.New(t)

	err := clickHouseGuard(c).Validate("INSERT INTO t SELECT * FROM app.orders", replay.Scope{Database: "ptah_shadow"})

	c.Assert(err, qt.ErrorIs, replay.ErrRefused)
	c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects app.orders outside the dev database because .*`)
}

// A read of the dev database, qualified or not, of the server's catalog, and
// of a name the guard reads as a column rather than a table is accepted, and
// so is a read of another database on a run that trusts its SQL.
func TestGuardValidate_HappyPathOtherDatabaseObject(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "the dev database qualified", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a JOIN ptah_dev.b USING (x)"},
		{name: "an unqualified table", statement: "INSERT INTO ptah_dev.t SELECT x FROM a"},
		{name: "system", statement: "INSERT INTO ptah_dev.t SELECT name FROM system.tables WHERE database = currentDatabase()"},
		{name: "INFORMATION_SCHEMA in either spelling", statement: "INSERT INTO ptah_dev.t SELECT table_name FROM INFORMATION_SCHEMA.TABLES, information_schema.columns"},
		{name: "a dictionary of the dev database", statement: "INSERT INTO ptah_dev.t SELECT dictGet('ptah_dev.d', 'v', 1), dictGet('d', 'v', 1), dictGetOrNull(d, 'v', 1)"},
		{name: "merge over the current database", statement: "INSERT INTO ptah_dev.t SELECT * FROM merge(currentDatabase(), '^t')"},
		{name: "merge over a table pattern", statement: "INSERT INTO ptah_dev.t SELECT * FROM merge('^t.*')"},
		{name: "the Merge engine over the dev database", statement: "CREATE TABLE ptah_dev.m (x Int32) ENGINE = Merge(ptah_dev, '^t')"},
		{name: "columns qualified by an alias", statement: "INSERT INTO ptah_dev.t SELECT a.x FROM ptah_dev.a AS a JOIN ptah_dev.b AS b ON a.x IS NOT DISTINCT FROM b.x ORDER BY a.x DESC, b.y"},
		{name: "an ARRAY JOIN of a qualified column", statement: "INSERT INTO ptah_dev.t SELECT v FROM ptah_dev.a AS a ARRAY JOIN a.arr AS v"},
		{name: "a qualified column in extract", statement: "INSERT INTO ptah_dev.t SELECT extract(YEAR FROM a.d) FROM ptah_dev.a AS a"},
		{name: "a set after IN", statement: "INSERT INTO ptah_dev.t SELECT x FROM ptah_dev.a WHERE x IN (1, 2)"},
		{name: "another database on a trusted run", statement: "INSERT INTO ptah_dev.t SELECT * FROM prod.url_table", trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.IsNil)
		})
	}
}
