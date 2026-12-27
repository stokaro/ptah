package clickhouse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// plannedBetween plans the change from one ClickHouse schema file to another.
func plannedBetween(c *qt.C, from, to string) []string {
	c.Helper()
	runtime := must.Must(builtin.New())
	read := func(text string) *schemamodel.Database {
		database, _, err := sqlschema.ReadWith(c.Context(), []byte(text), "clickhouse", nil, sqlschema.Options{Owners: runtime.SQL()})
		c.Assert(err, qt.IsNil)
		return &database
	}
	diff, err := schemadiff.CompareSchemas(c.Context(), read(to), read(from), "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, "clickhouse")
	c.Assert(err, qt.IsNil)
	return statements
}

// The server resolves the columns of a value, a TTL and an index when a
// statement runs, and refuses a statement that takes one of them away. So each
// statement of a plan finds the columns it reads, in both directions.
func TestColumnChanges_RunWhereTheColumnsTheyReadExist(t *testing.T) {
	const engine = " ENGINE = MergeTree ORDER BY id;"
	for _, test := range []struct {
		name, from, to string
		up, down       []string
	}{
		{
			name: "a TTL over a column the plan adds",
			from: "CREATE TABLE t (id Int32, note String)" + engine,
			to:   "CREATE TABLE t (id Int32, note String TTL expires + INTERVAL 1 DAY, expires DateTime)" + engine,
			up:   []string{"ALTER TABLE `t` ADD COLUMN `expires` DateTime", "ALTER TABLE `t` MODIFY COLUMN `note` String TTL expires + INTERVAL 1 DAY"},
			down: []string{"ALTER TABLE `t` MODIFY COLUMN `note` REMOVE TTL", "ALTER TABLE `t` DROP COLUMN `expires`"},
		},
		{
			name: "a TTL that moves to another column",
			from: "CREATE TABLE t (id Int32, note String TTL a + INTERVAL 1 DAY, a DateTime)" + engine,
			to:   "CREATE TABLE t (id Int32, note String TTL b + INTERVAL 1 DAY, b DateTime)" + engine,
			up: []string{
				"ALTER TABLE `t` ADD COLUMN `b` DateTime", "ALTER TABLE `t` MODIFY COLUMN `note` String TTL b + INTERVAL 1 DAY", "ALTER TABLE `t` DROP COLUMN `a`",
			},
			down: []string{
				"ALTER TABLE `t` ADD COLUMN `a` DateTime", "ALTER TABLE `t` MODIFY COLUMN `note` String TTL a + INTERVAL 1 DAY", "ALTER TABLE `t` DROP COLUMN `b`",
			},
		},
		{
			name: "a TTL over a column whose type changes, on a column whose type changes",
			from: "CREATE TABLE t (id Int32, note String, ts String)" + engine,
			to:   "CREATE TABLE t (id Int32, note LowCardinality(String) TTL ts + INTERVAL 1 DAY, ts DateTime)" + engine,
			up: []string{
				"ALTER TABLE `t` MODIFY COLUMN `note` LowCardinality(String)", "ALTER TABLE `t` MODIFY COLUMN `ts` DateTime",
				"ALTER TABLE `t` MODIFY COLUMN `note` LowCardinality(String) TTL ts + INTERVAL 1 DAY",
			},
			down: []string{
				"ALTER TABLE `t` MODIFY COLUMN `note` REMOVE TTL",
				"ALTER TABLE `t` MODIFY COLUMN `note` String", "ALTER TABLE `t` MODIFY COLUMN `ts` String",
			},
		},
		{
			name: "a TTL over its own column, whose type changes",
			from: "CREATE TABLE t (id Int32, ts String)" + engine,
			to:   "CREATE TABLE t (id Int32, ts DateTime TTL ts + INTERVAL 1 DAY)" + engine,
			up:   []string{"ALTER TABLE `t` MODIFY COLUMN `ts` DateTime", "ALTER TABLE `t` MODIFY COLUMN `ts` DateTime TTL ts + INTERVAL 1 DAY"},
			down: []string{"ALTER TABLE `t` MODIFY COLUMN `ts` REMOVE TTL", "ALTER TABLE `t` MODIFY COLUMN `ts` String"},
		},
		{
			name: "an old TTL whose column changes its type goes first",
			from: "CREATE TABLE t (id Int32, note String TTL a + INTERVAL 1 DAY, a DateTime)" + engine,
			to:   "CREATE TABLE t (id Int32, note String TTL b + INTERVAL 1 DAY, a String, b DateTime)" + engine,
			up: []string{
				"ALTER TABLE `t` MODIFY COLUMN `note` REMOVE TTL", "ALTER TABLE `t` ADD COLUMN `b` DateTime",
				"ALTER TABLE `t` MODIFY COLUMN `note` String TTL b + INTERVAL 1 DAY", "ALTER TABLE `t` MODIFY COLUMN `a` String",
			},
			down: []string{
				"ALTER TABLE `t` MODIFY COLUMN `a` DateTime", "ALTER TABLE `t` MODIFY COLUMN `note` String TTL a + INTERVAL 1 DAY", "ALTER TABLE `t` DROP COLUMN `b`",
			},
		},
		{
			name: "added columns that read later ones",
			from: "CREATE TABLE t (id Int32)" + engine,
			to:   "CREATE TABLE t (id Int32, h String DEFAULT upper(raw), raw String, note String TTL at + INTERVAL 1 DAY, at DateTime)" + engine,
			up: []string{
				"ALTER TABLE `t` ADD COLUMN `raw` String", "ALTER TABLE `t` ADD COLUMN `h` String DEFAULT upper(raw)",
				"ALTER TABLE `t` ADD COLUMN `at` DateTime", "ALTER TABLE `t` ADD COLUMN `note` String TTL at + INTERVAL 1 DAY",
			},
			down: []string{
				"ALTER TABLE `t` DROP COLUMN `h`", "ALTER TABLE `t` DROP COLUMN `raw`", "ALTER TABLE `t` DROP COLUMN `note`", "ALTER TABLE `t` DROP COLUMN `at`",
			},
		},
		{
			name: "an added column that reads one whose type changes",
			from: "CREATE TABLE t (id Int32, ts String)" + engine,
			to:   "CREATE TABLE t (id Int32, ts DateTime, note String TTL ts + INTERVAL 1 DAY)" + engine,
			up:   []string{"ALTER TABLE `t` MODIFY COLUMN `ts` DateTime", "ALTER TABLE `t` ADD COLUMN `note` String TTL ts + INTERVAL 1 DAY"},
			down: []string{"ALTER TABLE `t` DROP COLUMN `note`", "ALTER TABLE `t` MODIFY COLUMN `ts` String"},
		},
		{
			name: "a column and its index",
			from: "CREATE TABLE t (id Int32, x String, y String, INDEX by_x x TYPE bloom_filter, INDEX by_y y TYPE bloom_filter)" + engine,
			to:   "CREATE TABLE t (id Int32, y String)" + engine,
			up: []string{
				"ALTER TABLE `t` DROP INDEX `by_x`", "ALTER TABLE `t` DROP COLUMN `x`", "ALTER TABLE `t` DROP INDEX `by_y`",
			},
			down: []string{
				"ALTER TABLE `t` ADD COLUMN `x` String", "ALTER TABLE `t` ADD INDEX `by_x` `x` TYPE bloom_filter GRANULARITY 1",
				"ALTER TABLE `t` ADD INDEX `by_y` `y` TYPE bloom_filter GRANULARITY 1",
			},
		},
		{
			name: "an index that moves off a dropped column",
			from: "CREATE TABLE t (id Int32, x String, y String, INDEX ix lower(x) TYPE bloom_filter)" + engine,
			to:   "CREATE TABLE t (id Int32, y String, INDEX ix y TYPE bloom_filter)" + engine,
			up: []string{
				"ALTER TABLE `t` DROP INDEX `ix`", "ALTER TABLE `t` DROP COLUMN `x`", "ALTER TABLE `t` ADD INDEX `ix` `y` TYPE bloom_filter GRANULARITY 1",
			},
			down: []string{
				"ALTER TABLE `t` ADD COLUMN `x` String", "ALTER TABLE `t` DROP INDEX `ix`", "ALTER TABLE `t` ADD INDEX `ix` lower(x) TYPE bloom_filter GRANULARITY 1",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Check(plannedBetween(c, test.from, test.to), qt.DeepEquals, test.up)
			c.Check(plannedBetween(c, test.to, test.from), qt.DeepEquals, test.down)
		})
	}
}

// A new sorting key takes over the column additions of its table. The one
// statement states each added column in full, and follows a type change of a
// column the TTL of an added one reads.
func TestSortingKeyAdditions_StateEveryClause(t *testing.T) {
	for _, test := range []struct {
		name, from, to string
		want           []string
	}{
		{
			name: "a codec, a TTL and EPHEMERAL columns",
			from: "CREATE TABLE t (id Int32, ts DateTime) ENGINE = MergeTree ORDER BY id;",
			to: "CREATE TABLE t (id Int32, ts DateTime, c Int32 CODEC(Delta, ZSTD(3)), note String CODEC(ZSTD(9)) TTL ts + INTERVAL 1 DAY, " +
				"raw String EPHEMERAL, seed String EPHEMERAL 'x', h String DEFAULT upper(raw)) ENGINE = MergeTree PRIMARY KEY id ORDER BY (id, c);",
			want: []string{"ALTER TABLE `t` ADD COLUMN `c` Int32 CODEC(Delta, ZSTD(3)), ADD COLUMN `note` String CODEC(ZSTD(9)) TTL ts + INTERVAL 1 DAY, " +
				"ADD COLUMN `raw` String EPHEMERAL defaultValueOfTypeName('String'), ADD COLUMN `seed` String EPHEMERAL 'x', " +
				"ADD COLUMN `h` String DEFAULT upper(raw), MODIFY ORDER BY (id, c)"},
		},
		{
			name: "a TTL over a column whose type changes",
			from: "CREATE TABLE t (id Int32, ts String) ENGINE = MergeTree ORDER BY id;",
			to:   "CREATE TABLE t (id Int32, ts DateTime, c Int32, note String TTL ts + INTERVAL 1 DAY) ENGINE = MergeTree PRIMARY KEY id ORDER BY (id, c);",
			want: []string{
				"ALTER TABLE `t` MODIFY COLUMN `ts` DateTime",
				"ALTER TABLE `t` ADD COLUMN `c` Int32, ADD COLUMN `note` String TTL ts + INTERVAL 1 DAY, MODIFY ORDER BY (id, c)",
			},
		},
		{
			name: "a TTL on a kept column over an added one",
			from: "CREATE TABLE t (id Int32, note String) ENGINE = MergeTree ORDER BY id;",
			to:   "CREATE TABLE t (id Int32, note String TTL ts + INTERVAL 1 DAY, ts DateTime, c Int32) ENGINE = MergeTree PRIMARY KEY id ORDER BY (id, c);",
			want: []string{
				"ALTER TABLE `t` ADD COLUMN `ts` DateTime, ADD COLUMN `c` Int32, MODIFY ORDER BY (id, c)",
				"ALTER TABLE `t` MODIFY COLUMN `note` String TTL ts + INTERVAL 1 DAY",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(plannedBetween(c, test.from, test.to), qt.DeepEquals, test.want)
		})
	}
}
