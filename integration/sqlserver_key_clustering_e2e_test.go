//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

const clusteredUniqueSchema = "CREATE TABLE u (id int NOT NULL, m int NOT NULL, " +
	"CONSTRAINT u_pk PRIMARY KEY NONCLUSTERED (id), CONSTRAINT u_m UNIQUE CLUSTERED (m));"

const sqlServerKeyLayouts = `
	SELECT name COLLATE DATABASE_DEFAULT + ' ' + type_desc COLLATE DATABASE_DEFAULT
	FROM sys.indexes
	WHERE object_id = OBJECT_ID('u') AND name IS NOT NULL
	ORDER BY name`

func keyLayouts(c *qt.C, database string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, database).QueryContext(c.Context(), sqlServerKeyLayouts)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var layouts []string
	for rows.Next() {
		var layout string
		c.Assert(rows.Scan(&layout), qt.IsNil)
		layouts = append(layouts, layout)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return layouts
}

// Inspect produces a declaration that recreates both backing index layouts
// when applied to a new database.
func TestSQLServerKeyClustering_Inspect(t *testing.T) {
	for _, format := range []string{"sql", "hcl"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, clusteredUniqueSchema)
			empty := sqlServerTableOf(c)
			described := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", format)
			c.Assert(described.ExitCode, qt.Equals, 0, historyComment(described))

			document := writeDescription(c, "schema."+format, described.Stdout)
			applied := runPtahIn(c, "schema", "apply", "--db-url", empty, "--schema-file", document, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(keyLayouts(c, empty), qt.DeepEquals, []string{"u_m CLUSTERED", "u_pk NONCLUSTERED"})
		})
	}
}

// An omitted key layout leaves the live key in place. Rollback restores an
// explicitly dropped clustered UNIQUE, or the prior layouts on both keys
// after a clustering handover. The foreign key uses the changed backing key.
func TestSQLServerKeyClustering_Migration(t *testing.T) {
	const foreignKey = "CREATE TABLE c (uid int CONSTRAINT c_u REFERENCES u (id));"
	tests := []struct {
		name, desired string
		up            []string
	}{
		{
			name:    "drop a clustered unique and keep the unspecified primary key",
			desired: "CREATE TABLE u (id int NOT NULL, m int NOT NULL, CONSTRAINT u_pk PRIMARY KEY (id));" + foreignKey,
			up:      []string{"u_pk NONCLUSTERED"},
		},
		{
			name: "replace a nonclustered primary key under a new name",
			desired: "CREATE TABLE u (id int NOT NULL, m int NOT NULL, CONSTRAINT pk_renamed PRIMARY KEY (m)," +
				" CONSTRAINT u_id_key UNIQUE (id), CONSTRAINT u_m UNIQUE CLUSTERED (m));" + foreignKey,
			up: []string{"pk_renamed NONCLUSTERED", "u_id_key NONCLUSTERED", "u_m CLUSTERED"},
		},
		{
			name: "transfer clustering to the primary key",
			desired: "CREATE TABLE u (id int NOT NULL, m int NOT NULL, CONSTRAINT u_pk PRIMARY KEY CLUSTERED (id)," +
				" CONSTRAINT u_m UNIQUE NONCLUSTERED (m));" + foreignKey,
			up: []string{"u_m NONCLUSTERED", "u_pk CLUSTERED"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			up, down := sqlServerRoundTripBack(c,
				[]string{clusteredUniqueSchema, foreignKey, "INSERT INTO u VALUES (1, 2)", "INSERT INTO c VALUES (1)"},
				test.desired, clusteredUniqueSchema+foreignKey, keyLayouts, keyLayouts)
			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, []string{"u_m CLUSTERED", "u_pk NONCLUSTERED"})
		})
	}
}

// A clustered key or standalone index determines the remaining layout
// when the primary key of a new table omits it.
func TestSQLServerKeyClustering_Default(t *testing.T) {
	tests := []struct {
		name, source string
		want         []string
	}{
		{
			name: "clustered unique",
			source: "CREATE TABLE u (id int NOT NULL, m int NOT NULL, " +
				"CONSTRAINT u_pk PRIMARY KEY (id), CONSTRAINT u_m UNIQUE CLUSTERED (m));",
			want: []string{"u_m CLUSTERED", "u_pk NONCLUSTERED"},
		},
		{
			name: "standalone clustered index",
			source: "CREATE TABLE u (id int NOT NULL, m int NOT NULL); " +
				"CREATE CLUSTERED INDEX u_ix ON u (m); ALTER TABLE u ADD CONSTRAINT u_pk PRIMARY KEY (id);",
			want: []string{"u_ix CLUSTERED", "u_pk NONCLUSTERED"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)
			document := sqlServerSchemaFile(c, test.source)
			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
				"--schema-file", document, "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(keyLayouts(c, database), qt.DeepEquals, test.want)
		})
	}
}

// A standalone clustered rowstore index and a clustered key share the same
// slot on the table. Both directions drop its old holder before ADD.
func TestSQLServerKeyClustering_IndexHandover(t *testing.T) {
	c := qt.New(t)
	const before = "CREATE TABLE u (id int NOT NULL, m int NOT NULL, CONSTRAINT u_pk PRIMARY KEY NONCLUSTERED (id));"
	const index = "CREATE CLUSTERED INDEX u_ix ON u (m);"
	const after = "CREATE TABLE u (id int NOT NULL, m int NOT NULL, CONSTRAINT u_pk PRIMARY KEY CLUSTERED (id));"
	up, down := sqlServerRoundTripBack(c, []string{before, index}, after, before+index, keyLayouts, keyLayouts)
	c.Assert(up, qt.DeepEquals, []string{"u_pk CLUSTERED"})
	c.Assert(down, qt.DeepEquals, []string{"u_ix CLUSTERED", "u_pk NONCLUSTERED"})
}

// Omitting the primary key's layout preserves it when another declaration
// requests the clustered slot. The plan reports that conflict before apply.
func TestSQLServerKeyClustering_RetainedHolder(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE u (id int NOT NULL, m int NOT NULL, CONSTRAINT u_pk PRIMARY KEY (id));")
	document := sqlServerSchemaFile(c, "CREATE TABLE u (id int NOT NULL, m int NOT NULL, "+
		"CONSTRAINT u_pk PRIMARY KEY (id), CONSTRAINT u_m UNIQUE CLUSTERED (m));")
	plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", document, "--dry-run")
	c.Assert(plan.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(plan.Stderr, qt.Contains, `would have both "u_m" and "u_pk" clustered`)
	c.Assert(keyLayouts(c, database), qt.DeepEquals, []string{"u_pk CLUSTERED"})
}
