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
// SCHEMA: DS101 as an error, in the community binary's wording. The dev
// database read covers the schema the connection lands in, so the tables of
// another schema are not counted and the sentence the binary prints for a
// schema without tables stands for both.
func TestMigrateLintStrictFailsOnADroppedSchemaLive(t *testing.T) {
	tests := []struct {
		name string
		base string
		want string
	}{
		{
			name: "a schema holding a table",
			base: strictDropsBase + "CREATE TABLE s.t (id int);\n",
			want: `L1: Dropping schema "s"`,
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
