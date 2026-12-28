//go:build integration

package atlas_test

import (
	"bytes"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/dbtarget"
)

// strictDropsBase declares the constraints and the schema the drops below
// remove. Each drop names its object and not its kind, so only the dev
// database's catalog can say that c_fk is a foreign key.
const strictDropsBase = "CREATE TABLE p (id int PRIMARY KEY);\n" +
	"CREATE TABLE c (id int PRIMARY KEY, pid int,\n" +
	"  CONSTRAINT c_fk FOREIGN KEY (pid) REFERENCES p (id),\n" +
	"  CONSTRAINT c_ck CHECK (id > 0));\n" +
	"CREATE SCHEMA s;\n"

// runDropLint lints a second version over base on a fresh PostgreSQL dev
// database under policy and returns the report with its wrapping taken out.
func runDropLint(c *qt.C, policy atlascompatpolicy.Policy, base, change string) (string, error) {
	c.Helper()
	devURL := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
	dir := writeLintDirectory(c, map[string]string{
		"001_base.sql": base,
		"002_drop.sql": change,
	})
	cmd := atlas.NewCompatCommandWithPolicy("atlas", policy)
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"migrate", "lint", "--dir", "file://" + dir, "--dev-url", devURL, "--latest", "1"})
	err := cmd.Execute()
	return strings.Join(strings.Fields(out.String()), " "), err
}

// TestMigrateLintStrictWarnsOnADroppedForeignKeyLive is the strict policy on
// an ANSI DROP CONSTRAINT of a foreign key: the community binary v1.3.0
// prints a CD101 warning and exits 0. Without the kind the dev database
// records, the strict policy printed nothing.
func TestMigrateLintStrictWarnsOnADroppedForeignKeyLive(t *testing.T) {
	c := qt.New(t)

	words, err := runDropLint(c, atlascompatpolicy.StrictCE(), strictDropsBase, "ALTER TABLE c DROP CONSTRAINT c_fk;\n")

	c.Assert(err, qt.IsNil, qt.Commentf("output:\n%s", words))
	c.Assert(words, qt.Contains, `L1: Dropping foreign-key constraint "c_fk" https://atlasgo.io/lint/analyzers#CD101`)
	c.Assert(words, qt.Contains, "1 version with warnings")
}

// TestMigrateLintStrictIsSilentOnADroppedCheckLive is the control: the same
// statement form over a check constraint prints nothing on the community
// binary, and nothing under the strict policy.
func TestMigrateLintStrictIsSilentOnADroppedCheckLive(t *testing.T) {
	c := qt.New(t)

	words, err := runDropLint(c, atlascompatpolicy.StrictCE(), strictDropsBase, "ALTER TABLE c DROP CONSTRAINT c_ck;\n")

	c.Assert(err, qt.IsNil, qt.Commentf("output:\n%s", words))
	c.Assert(words, qt.Contains, "no diagnostics found")
	c.Assert(words, qt.Not(qt.Contains), "analyzers#CD10")
}

// TestMigrateLintStrictFailsOnADroppedSchemaLive is the strict policy on DROP
// SCHEMA. DS101 reports how many tables the drop removes, even outside
// the default schema. Tables in the default schema do not count.
func TestMigrateLintStrictFailsOnADroppedSchemaLive(t *testing.T) {
	tests := []struct {
		name string
		base string
		want string
	}{
		{
			name: "a schema holding a table",
			base: strictDropsBase + "CREATE TABLE s.t (id int);\n",
			want: `L1: Dropping non-empty schema "s" with 1 table`,
		},
		{
			name: "a schema holding two tables",
			base: strictDropsBase + "CREATE TABLE s.t (id int);\nCREATE TABLE s.u (id int);\n",
			want: `L1: Dropping non-empty schema "s" with 2 tables`,
		},
		{
			name: "an empty schema",
			base: strictDropsBase,
			want: `L1: Dropping schema "s"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			words, err := runDropLint(c, atlascompatpolicy.StrictCE(), test.base, "DROP SCHEMA s CASCADE;\n")

			c.Assert(err, qt.IsNotNil, qt.Commentf("output:\n%s", words))
			c.Assert(words, qt.Contains, test.want+" https://atlasgo.io/lint/analyzers#DS101")
			c.Assert(words, qt.Contains, "1 version with errors")
		})
	}
}

// TestMigrateLintDefaultKeepsPtahsDropReportLive is the default policy over
// the same foreign-key drop: CD101 from the kind the dev database records,
// with Ptah's message and Ptah's error severity.
func TestMigrateLintDefaultKeepsPtahsDropReportLive(t *testing.T) {
	c := qt.New(t)

	words, err := runDropLint(c, atlascompatpolicy.Full(), strictDropsBase, "ALTER TABLE c DROP CONSTRAINT c_fk;\n")

	c.Assert(err, qt.IsNotNil, qt.Commentf("output:\n%s", words))
	c.Assert(words, qt.Contains, "L1: dropping a constraint removes an existing data protection")
	c.Assert(words, qt.Contains, "https://atlasgo.io/lint/analyzers#CD101")
	c.Assert(words, qt.Contains, "1 version with errors")
}

// TestMigrateLintStrictPrintsTheCommunityDataDependentChecksLive is the strict
// policy on two data-dependent changes, each measured against the community
// binary v1.4.0 on PostgreSQL 17. The binary has no PG303 and prints SET NOT
// NULL as an MF104 warning; a unique index prints its MF101 sentence, which
// lists the key columns with a comma.
func TestMigrateLintStrictPrintsTheCommunityDataDependentChecksLive(t *testing.T) {
	tests := []struct {
		name   string
		change string
		want   string
		absent string
	}{
		{
			name:   "SET NOT NULL",
			change: "ALTER TABLE t ALTER COLUMN c SET NOT NULL;\n",
			want:   `L1: Modifying nullable column "c" to non-nullable might fail in case it contains NULL values https://atlasgo.io/lint/analyzers#MF104`,
			absent: "analyzers#PG303",
		},
		{
			name:   "a unique index of two columns",
			change: "CREATE UNIQUE INDEX t_cd ON t (c, d);\n",
			want:   `L1: Adding a unique index "t_cd" on table "t" might fail in case columns "c", "d" contain duplicate entries https://atlasgo.io/lint/analyzers#MF101`,
			absent: "Check first with SELECT",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			words, err := runDropLint(c, atlascompatpolicy.StrictCE(), "CREATE TABLE t (id int, c int, d int);\n", test.change)

			c.Assert(err, qt.IsNil, qt.Commentf("output:\n%s", words))
			c.Assert(words, qt.Contains, "data dependent changes detected: -- "+test.want)
			c.Assert(words, qt.Contains, "1 version with warnings")
			c.Assert(words, qt.Not(qt.Contains), test.absent)
		})
	}
}

// TestMigrateLintStrictPrintsEachColumnAndTheServerNamesLive is the strict
// policy on the shapes whose report depends on the dev database's catalog,
// each measured against the community binary v1.4.1 on PostgreSQL 17. One
// statement that sets several columns NOT NULL prints one MF104 warning per
// column, in the order of the table's columns; a unique key added without a
// name prints the name the server gives it, numbered past an index that
// holds the name already.
func TestMigrateLintStrictPrintsEachColumnAndTheServerNamesLive(t *testing.T) {
	const notNull = `might fail in case it contains NULL values https://atlasgo.io/lint/analyzers#MF104`
	tests := []struct {
		name   string
		base   string
		change string
		want   string
	}{
		{
			name:   "SET NOT NULL of two columns",
			base:   "CREATE TABLE t (id int, c int, d int);\n",
			change: "ALTER TABLE t ALTER COLUMN c SET NOT NULL, ALTER id SET NOT NULL;\n",
			want: `data dependent changes detected: -- L1: Modifying nullable column "id" to non-nullable ` + notNull +
				` -- L1: Modifying nullable column "c" to non-nullable ` + notNull + " -- ok",
		},
		{
			name:   "SET NOT NULL of three columns on another column order",
			base:   "CREATE TABLE t (mid int, zeta int, alpha int);\n",
			change: "ALTER TABLE t ALTER COLUMN zeta SET NOT NULL, ALTER alpha SET NOT NULL, ALTER mid SET NOT NULL;\n",
			want: `-- L1: Modifying nullable column "mid" to non-nullable ` + notNull +
				` -- L1: Modifying nullable column "zeta" to non-nullable ` + notNull +
				` -- L1: Modifying nullable column "alpha" to non-nullable ` + notNull + " -- ok",
		},
		{
			name:   "ADD UNIQUE without a name",
			base:   "CREATE TABLE t (id int, c int, d int);\n",
			change: "ALTER TABLE t ADD UNIQUE (d);\n",
			want: `-- L1: Adding a unique index "t_d_key" on table "t" might fail in case column "d" contains duplicate entries ` +
				`https://atlasgo.io/lint/analyzers#MF101`,
		},
		{
			name:   "ADD UNIQUE without a name beside an index of that name",
			base:   "CREATE TABLE t (id int, c int, d int);\nCREATE INDEX t_d_key ON t (c);\n",
			change: "ALTER TABLE t ADD UNIQUE (d);\n",
			want: `-- L1: Adding a unique index "t_d_key1" on table "t" might fail in case column "d" contains duplicate entries ` +
				`https://atlasgo.io/lint/analyzers#MF101`,
		},
		{
			name:   "CREATE UNIQUE INDEX without a name",
			base:   "CREATE TABLE t (id int, c int, d int);\n",
			change: "CREATE UNIQUE INDEX ON t (d, c);\n",
			want: `-- L1: Adding a unique index "t_d_c_idx" on table "t" might fail in case columns "d", "c" contain duplicate entries ` +
				`https://atlasgo.io/lint/analyzers#MF101`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			words, err := runDropLint(c, atlascompatpolicy.StrictCE(), test.base, test.change)

			c.Assert(err, qt.IsNil, qt.Commentf("output:\n%s", words))
			c.Assert(words, qt.Contains, test.want)
			c.Assert(words, qt.Contains, "1 version with warnings")
		})
	}
}
