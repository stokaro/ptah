package atlasschema

// White-box testing required: the rehearsal scope check and the refusal of an
// unqualified table move decide on a connection's description and a
// comparison result, and the only exported path to either opens two
// databases. The engine tests under integration/ drive that path; these name
// the decisions without a server.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/planrefusal"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/urlname"
)

// realmInfo describes a PostgreSQL connection whose URL adds query and whose
// session resolved to schema.
func realmInfo(query, schema string) catalog.ServerInfo {
	return catalog.ServerInfo{
		Dialect: "postgres",
		URL:     "postgres://rebase@db.example/rebase" + query,
		Schema:  schema,
	}
}

// movedNotes is a comparison that creates notes in created and drops the
// notes the target read in dropped, empty for the connection's current schema.
func movedNotes(created, dropped string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableChanges{{Name: "notes", Table: schemamodel.Table{Name: "notes", Schema: created}}},
		TablesRemoved: difftypes.TableRemovals{{
			Name:    "notes",
			Current: schemacapture.TableObservation{Table: catalog.Table{Name: "notes", Schema: dropped}},
		}},
	}
}

// unqualifiedNotes is a desired schema that wrote the table notes and the
// sequence s1 without a schema.
var unqualifiedNotes = schemacompare.UnqualifiedNames{Tables: map[string]bool{"notes": true}, Sequences: map[string]bool{"s1": true}}

// movedSequence is a diff that creates sequence s1 in created and drops the
// one in dropped.
func movedSequence(created, dropped string) *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		SequencesAdded:   difftypes.SequenceChanges{{Name: "s1", Schema: created}},
		SequencesRemoved: difftypes.SequenceChanges{{Name: "s1", Schema: dropped}},
	}
}

func TestCheckSimulationSchemaScope_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name   string
		dev    catalog.ServerInfo
		target catalog.ServerInfo
	}{
		{
			name:   "realm URLs whose current schemas differ",
			dev:    realmInfo("", "public"),
			target: realmInfo("", "rebase"),
		},
		{
			name:   "bound URLs naming one schema",
			dev:    realmInfo("?search_path=app", "app"),
			target: realmInfo("?search_path=app", "app"),
		},
		{
			name:   "SQL Server URLs reading one schema and creating unqualified names in it",
			dev:    catalog.ServerInfo{Dialect: "sqlserver", Schema: "app"},
			target: catalog.ServerInfo{Dialect: "sqlserver", Schema: "app"},
		},
		{
			name:   "SQL Server URLs that both create unqualified names elsewhere",
			dev:    catalog.ServerInfo{Dialect: "sqlserver", Schema: "app", UnqualifiedSchema: "dbo"},
			target: catalog.ServerInfo{Dialect: "sqlserver", Schema: "app", UnqualifiedSchema: "dbo"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(checkSimulationSchemaScope(test.dev, test.target, urlname.Names{}), qt.IsNil)
		})
	}
}

func TestCheckSimulationSchemaScope_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name   string
		dev    catalog.ServerInfo
		target catalog.ServerInfo
		want   string
	}{
		{
			name:   "bound URLs naming different schemas",
			dev:    realmInfo("?search_path=public", "public"),
			target: realmInfo("?search_path=rebase", "rebase"),
			want:   `--dev-url schema scope "public" does not match --url schema scope "rebase"; point --dev-url at a dev database using the same schema`,
		},
		{
			name:   "a realm dev URL beside a bound target",
			dev:    realmInfo("", "public"),
			target: realmInfo("?search_path=rebase", "rebase"),
			want:   `--dev-url schema scope "public" does not match --url schema scope "rebase"; point --dev-url at a dev database using the same schema`,
		},
		{
			name:   "a SQL Server dev URL naming the target's schema for a user whose default schema is dbo",
			dev:    catalog.ServerInfo{Dialect: "sqlserver", Schema: "app", UnqualifiedSchema: "dbo"},
			target: catalog.ServerInfo{Dialect: "sqlserver", Schema: "app"},
			want:   `--dev-url default schema "dbo" does not match --url default schema "app"; give --dev-url a user whose default schema is "app"`,
		},
		{
			name:   "a SQL Server target URL naming the dev database's schema for another user",
			dev:    catalog.ServerInfo{Dialect: "sqlserver", Schema: "app"},
			target: catalog.ServerInfo{Dialect: "sqlserver", Schema: "app", UnqualifiedSchema: "dbo"},
			want:   `--dev-url default schema "app" does not match --url default schema "dbo"; give --dev-url a user whose default schema is "dbo"`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(checkSimulationSchemaScope(test.dev, test.target, urlname.Names{}), qt.ErrorMatches, test.want)
		})
	}
}

func TestNamingFor_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name   string
		target catalog.ServerInfo
		dev    *catalog.ServerInfo
		want   schemacompare.DesiredNaming
	}{
		{
			name:   "no dev database, the current schema is the default",
			target: realmInfo("", "public"),
			want:   schemacompare.DesiredNaming{Resolved: true, Schema: "public"},
		},
		{
			name:   "no dev database, another current schema",
			target: realmInfo("", "rebase"),
			want:   schemacompare.DesiredNaming{Resolved: true, Schema: "rebase", Other: "public"},
		},
		{
			name:   "a dev database that resolves alike",
			target: realmInfo("", "public"),
			dev:    new(realmInfo("", "public")),
			want:   schemacompare.DesiredNaming{Resolved: true, Schema: "public", FromDev: true},
		},
		{
			name:   "a dev database that resolves apart",
			target: realmInfo("", "rebase"),
			dev:    new(realmInfo("", "public")),
			want:   schemacompare.DesiredNaming{Resolved: true, Schema: "public", Other: "rebase", FromDev: true},
		},
		{
			name:   "a dev database that pins its schema",
			target: realmInfo("", "rebase"),
			dev:    new(realmInfo("?search_path=rebase", "rebase")),
			want:   schemacompare.DesiredNaming{Resolved: true, Schema: "rebase"},
		},
		{
			name:   "a target that pins its schema",
			target: realmInfo("?search_path=rebase", "rebase"),
			dev:    new(realmInfo("", "public")),
			want:   schemacompare.DesiredNaming{Resolved: true},
		},
		{
			name:   "an engine that resolves no search path",
			target: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://root@db.example/app", Schema: "app"},
			want:   schemacompare.DesiredNaming{Resolved: true},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemacompare.NamingFor(test.target, test.dev), qt.Equals, test.want)
		})
	}
}

func TestCheckDevNaming_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		planned schemacompare.DesiredNaming
		dev     catalog.ServerInfo
	}{
		{
			name:    "the dev database resolves where the plan placed",
			planned: schemacompare.NamingFor(realmInfo("", "rebase"), new(realmInfo("", "public"))),
			dev:     realmInfo("", "public"),
		},
		{
			name:    "the plan read no dev database",
			planned: schemacompare.NamingFor(realmInfo("", "rebase"), nil),
			dev:     realmInfo("", "public"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemacompare.CheckDevNaming(test.planned, realmInfo("", "rebase"), test.dev), qt.IsNil)
		})
	}
}

func TestCheckDevNaming_FailurePath(t *testing.T) {
	c := qt.New(t)
	planned := schemacompare.NamingFor(realmInfo("", "rebase"), new(realmInfo("", "public")))

	err := schemacompare.CheckDevNaming(planned, realmInfo("", "rebase"), realmInfo("", "app"))

	c.Assert(err, qt.ErrorMatches, `the plan places a name the desired schema writes without a schema in "public", `+
		`where the dev database resolved it, and the dev database now resolves it to "app"; plan again`)
}

func TestRefuseUnqualifiedMoves_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name        string
		target      catalog.ServerInfo
		dev         *catalog.ServerInfo
		unqualified schemacompare.UnqualifiedNames
		diff        *difftypes.SchemaDiff
	}{
		{
			name:   "the declaration names the schema",
			target: realmInfo("", "rebase"),
			diff:   movedNotes("rebase", "public"),
		},
		{
			name:   "the declaration names the sequence's schema",
			target: realmInfo("", "rebase"),
			diff:   movedSequence("rebase", "public"),
		},
		{
			name:        "a sequence of the name is dropped in neither reading",
			target:      realmInfo("", "rebase"),
			dev:         new(realmInfo("", "public")),
			unqualified: unqualifiedNotes,
			diff:        movedSequence("public", "app"),
		},
		{
			name:        "the current schema is the default",
			target:      realmInfo("", "public"),
			unqualified: unqualifiedNotes,
			diff:        movedNotes("public", "app"),
		},
		{
			name:        "the URL pins the schema",
			target:      realmInfo("?search_path=rebase", "rebase"),
			unqualified: unqualifiedNotes,
			diff:        movedNotes("", "public"),
		},
		{
			name:        "a dev database that resolves alike",
			target:      realmInfo("", "public"),
			dev:         new(realmInfo("", "public")),
			unqualified: unqualifiedNotes,
			diff:        movedNotes("public", "app"),
		},
		{
			name:        "the dropped table is in neither reading",
			target:      realmInfo("", "rebase"),
			dev:         new(realmInfo("", "public")),
			unqualified: unqualifiedNotes,
			diff:        movedNotes("public", "app"),
		},
		{
			name:        "nothing of the name is dropped",
			target:      realmInfo("", "rebase"),
			unqualified: unqualifiedNotes,
			diff: &difftypes.SchemaDiff{
				TablesAdded: difftypes.TableChanges{{Name: "notes", Table: schemamodel.Table{Name: "notes", Schema: "rebase"}}},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			naming := schemacompare.NamingFor(test.target, test.dev)
			c.Assert(schemacompare.RefuseUnqualifiedMoves(test.target, naming, test.unqualified, test.diff), qt.IsNil)
		})
	}
}

func TestRefuseUnqualifiedMoves_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name string
		dev  *catalog.ServerInfo
		diff *difftypes.SchemaDiff
		want string
	}{
		{
			name: "no dev database, the default schema holds the table",
			diff: movedNotes("rebase", "public"),
			want: `the desired schema names table "notes" without a schema, which this connection ` +
				`resolves to its current schema "rebase", and the plan would create it there and drop "public"."notes" ` +
				`with its rows; write the table as "public"."notes", or pin search_path in the URL`,
		},
		{
			name: "a dev database that resolves apart, the current schema holds the table",
			dev:  new(realmInfo("", "public")),
			diff: movedNotes("public", ""),
			want: `the desired schema names table "notes" without a schema, which the dev database resolves to "public" ` +
				`and this connection to its current schema "rebase", and the plan would create it in "public" and drop ` +
				`"rebase"."notes" with its rows; write the table as "rebase"."notes" to keep it, or as "public"."notes" to move it`,
		},
		{
			name: "no dev database, the default schema holds the sequence",
			diff: movedSequence("rebase", "public"),
			want: `the desired schema names sequence "s1" without a schema, which this connection ` +
				`resolves to its current schema "rebase", and the plan would create it there and drop "public"."s1" ` +
				`with its current value; write the sequence as "public"."s1", or pin search_path in the URL`,
		},
		{
			name: "a dev database that resolves apart, the current schema holds the sequence",
			dev:  new(realmInfo("", "public")),
			diff: movedSequence("public", ""),
			want: `the desired schema names sequence "s1" without a schema, which the dev database resolves to "public" ` +
				`and this connection to its current schema "rebase", and the plan would create it in "public" and drop ` +
				`"rebase"."s1" with its current value; write the sequence as "rebase"."s1" to keep it, or as "public"."s1" to move it`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := realmInfo("", "rebase")
			err := schemacompare.RefuseUnqualifiedMoves(target, schemacompare.NamingFor(target, test.dev), unqualifiedNotes, test.diff)
			c.Assert(err, qt.ErrorAs, new(*planrefusal.DeclarationError))
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
