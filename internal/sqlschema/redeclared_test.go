package sqlschema_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

const keyDeclaredByAnExport = `CREATE TABLE owners (id bigint PRIMARY KEY);
CREATE TABLE items (id bigint PRIMARY KEY, owner_id bigint,
  CONSTRAINT items_owner_fk FOREIGN KEY (owner_id) REFERENCES owners (id));
`

// redeclarations reads sql as PostgreSQL and returns what it reports as
// redeclared.
func redeclarations(c *qt.C, sql string) []sqlschema.Redeclaration {
	c.Helper()
	var reported []sqlschema.Redeclaration
	_, _, err := sqlschema.ReadWith(context.Background(), []byte(sql), platform.Postgres, nil, sqlschema.Options{
		Owners:     builtintest.Runtime().SQL(),
		Redeclared: func(r sqlschema.Redeclaration) { reported = append(reported, r) },
	})
	c.Assert(err, qt.IsNil)
	return reported
}

// A key dropped and added again with another definition is reported, with
// what changed; the reading is the later statement's either way.
func TestRedeclared_ReportsAKeyAddedAgainDifferently(t *testing.T) {
	tests := []struct {
		name    string
		added   string
		changed []string
	}{
		{"only NOT VALID", "REFERENCES owners (id) NOT VALID", []string{"not valid"}},
		{"another action", "REFERENCES owners (id) ON DELETE CASCADE", []string{"on delete"}},
		{"another action and NOT VALID", "REFERENCES owners (id) ON DELETE CASCADE NOT VALID", []string{"on delete", "not valid"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			reported := redeclarations(c, keyDeclaredByAnExport+
				"ALTER TABLE items DROP CONSTRAINT items_owner_fk;\n"+
				"ALTER TABLE items ADD CONSTRAINT items_owner_fk FOREIGN KEY (owner_id) "+test.added+";\n")

			c.Assert(reported, qt.DeepEquals, []sqlschema.Redeclaration{
				{Kind: "foreign key", Table: "items", Name: "items_owner_fk", Changed: test.changed},
			})
		})
	}
}

// Every clause that defines a constraint is compared, on each kind of key that
// takes it.
func TestRedeclared_ReportsEveryPropertyThatChanged(t *testing.T) {
	const tables = "CREATE TABLE u (id int, r tstzrange, UNIQUE (id, r));\nCREATE TABLE t (a int, b int, r tstzrange);\n"
	tests := []struct {
		name    string
		first   string
		later   string
		kind    string
		changed []string
	}{
		{name: "INCLUDE is added", first: "UNIQUE (a)", later: "UNIQUE (a) INCLUDE (b)", kind: "unique", changed: []string{"included columns"}},
		{name: "INCLUDE is removed", first: "UNIQUE (a) INCLUDE (b)", later: "UNIQUE (a)", kind: "unique", changed: []string{"included columns"}},
		{name: "NULLS NOT DISTINCT is added", first: "UNIQUE (a)", later: "UNIQUE NULLS NOT DISTINCT (a)", kind: "unique", changed: []string{"nulls treatment"}},
		{
			name: "INCLUDE and NULLS NOT DISTINCT", first: "UNIQUE (a)", later: "UNIQUE NULLS NOT DISTINCT (a) INCLUDE (b)",
			kind: "unique", changed: []string{"included columns", "nulls treatment"},
		},
		{name: "the column order", first: "UNIQUE (a, b)", later: "UNIQUE (b, a)", kind: "unique", changed: []string{"columns"}},
		{name: "WITHOUT OVERLAPS is added", first: "UNIQUE (a, r)", later: "UNIQUE (a, r WITHOUT OVERLAPS)", kind: "unique", changed: []string{"without overlaps"}},
		{
			name: "PERIOD is added", first: "FOREIGN KEY (a, r) REFERENCES u (id, r)", later: "FOREIGN KEY (a, PERIOD r) REFERENCES u (id, PERIOD r)",
			kind: "foreign key", changed: []string{"period"},
		},
		{
			name: "the columns of ON DELETE SET NULL", first: "FOREIGN KEY (a, r) REFERENCES u (id, r) ON DELETE SET NULL",
			later: "FOREIGN KEY (a, r) REFERENCES u (id, r) ON DELETE SET NULL (a)", kind: "foreign key", changed: []string{"options"},
		},
		{
			name: "INITIALLY DEFERRED", first: "UNIQUE (a) DEFERRABLE", later: "UNIQUE (a) DEFERRABLE INITIALLY DEFERRED",
			kind: "unique", changed: []string{"deferrable"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			reported := redeclarations(c, tables+"ALTER TABLE t ADD CONSTRAINT k "+test.first+";\n"+
				"ALTER TABLE t DROP CONSTRAINT k;\nALTER TABLE t ADD CONSTRAINT k "+test.later+";\n")

			c.Assert(reported, qt.DeepEquals, []sqlschema.Redeclaration{{Kind: test.kind, Table: "t", Name: "k", Changed: test.changed}})
		})
	}
}

// The same definition again, in any spelling that means the same, and a key
// added under a name nothing dropped, are not redeclarations of another
// definition.
func TestRedeclared_IgnoresTheSameDefinition(t *testing.T) {
	tests := []struct{ name, sql string }{
		{"the same words", "ALTER TABLE items DROP CONSTRAINT items_owner_fk;\n" +
			"ALTER TABLE items ADD CONSTRAINT items_owner_fk FOREIGN KEY (owner_id) REFERENCES owners (id);\n"},
		{"the default action written out", "ALTER TABLE items DROP CONSTRAINT items_owner_fk, " +
			"ADD CONSTRAINT items_owner_fk FOREIGN KEY (owner_id) REFERENCES owners (id) MATCH SIMPLE ON DELETE NO ACTION;\n"},
		{"INITIALLY IMMEDIATE written out", "ALTER TABLE items ADD CONSTRAINT k FOREIGN KEY (owner_id) REFERENCES owners (id) DEFERRABLE;\n" +
			"ALTER TABLE items DROP CONSTRAINT k;\n" +
			"ALTER TABLE items ADD CONSTRAINT k FOREIGN KEY (owner_id) REFERENCES owners (id) DEFERRABLE INITIALLY IMMEDIATE;\n"},
		{"NULLS DISTINCT written out", "ALTER TABLE items ADD CONSTRAINT k UNIQUE (owner_id);\n" +
			"ALTER TABLE items DROP CONSTRAINT k;\nALTER TABLE items ADD CONSTRAINT k UNIQUE NULLS DISTINCT (owner_id);\n"},
		{"nothing dropped", "ALTER TABLE items ADD CONSTRAINT items_other_fk FOREIGN KEY (owner_id) REFERENCES owners (id) NOT VALID;\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(redeclarations(c, keyDeclaredByAnExport+test.sql), qt.HasLen, 0)
		})
	}
}

// SQL Server builds the index of a UNIQUE constraint as NONCLUSTERED where the
// statement writes no layout, measured on SQL Server 2022 (16.0.4335.5).
func TestRedeclared_SQLServerKeyLayout(t *testing.T) {
	tests := []struct {
		name    string
		first   string
		later   string
		changed []string
	}{
		{name: "the default layout is written out", first: "UNIQUE (a)", later: "UNIQUE NONCLUSTERED (a)"},
		{name: "the default layout is left out", first: "UNIQUE NONCLUSTERED (a)", later: "UNIQUE (a)"},
		{name: "the other layout is added", first: "UNIQUE (a)", later: "UNIQUE CLUSTERED (a)", changed: []string{"options"}},
		{name: "the other layout is removed", first: "UNIQUE CLUSTERED (a)", later: "UNIQUE (a)", changed: []string{"options"}},
		{name: "one layout replaces the other", first: "UNIQUE CLUSTERED (a)", later: "UNIQUE NONCLUSTERED (a)", changed: []string{"options"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var changed []string

			_, _, err := sqlschema.ReadWith(context.Background(), []byte("CREATE TABLE t (a int);\nALTER TABLE t ADD CONSTRAINT k "+test.first+";\n"+
				"ALTER TABLE t DROP CONSTRAINT k;\nALTER TABLE t ADD CONSTRAINT k "+test.later+";\n"), platform.SQLServer, nil, sqlschema.Options{
				Owners:     builtintest.Runtime().SQL(),
				Redeclared: func(r sqlschema.Redeclaration) { changed = append(changed, r.Changed...) },
			})

			c.Assert(err, qt.IsNil)
			c.Assert(changed, qt.DeepEquals, test.changed)
		})
	}
}

func TestRedeclaration_StringPointsAtTheDirectiveForNotValidAlone(t *testing.T) {
	c := qt.New(t)

	c.Assert(sqlschema.Redeclaration{Kind: "foreign key", Table: "items", Name: "items_owner_fk", Changed: []string{"not valid"}}.String(), qt.Equals,
		`foreign key "items_owner_fk" on table "items" is dropped and added again only to allow NOT VALID; `+
			`-- ptah:allow-not-valid CONSTRAINT "items_owner_fk" ON "items" allows it without declaring the key a second time`)
	c.Assert(sqlschema.Redeclaration{Kind: "foreign key", Table: "items", Name: "items_owner_fk", Changed: []string{"on delete", "not valid"}}.String(), qt.Equals,
		`foreign key "items_owner_fk" on table "items" is dropped and added again with another on delete, not valid; the later declaration decides it`)
}
