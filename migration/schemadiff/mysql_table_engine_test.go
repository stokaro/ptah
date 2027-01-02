package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/schemadiff"
)

// engineDocument is a YAML schema of one table whose body starts with options.
func engineDocument(c *qt.C, options string) *schemamodel.Database {
	c.Helper()
	parsed, err := yamlschema.Parse(c.Context(), builtintest.Runtime().YAML(), []byte("tables:\n  t:\n"+options+"    columns:\n      id: {type: INT, primary: true}\n"))
	c.Assert(err, qt.IsNil)
	return parsed
}

// An engine a YAML schema states for every target is compared with the one the
// table holds. No plan moves a table to another engine, so the run says that it
// could not compare the two and does not report the table as synced.
func TestCompare_ReportsAnotherCommonEngine(t *testing.T) {
	tests := []struct {
		name, held, declared, want string
	}{
		{name: "two engines", held: "    engine: InnoDB\n", declared: "    engine: MyISAM\n", want: "MyISAM"},
		{name: "another engine than the server's default", declared: "    engine: MyISAM\n", want: "MyISAM"},
		{name: "a target's own engine", held: "    engine: MyISAM\n",
			declared: "    engine: MyISAM\n    platform:\n      mysql: {engine: InnoDB}\n      mariadb: {engine: InnoDB}\n", want: "InnoDB"},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				current := must.Must(goschematodb.ToDBSchema(c.Context(), engineDocument(c, test.held), dialect, builtintest.Runtime()))

				diff, diagnostics, err := schemadiff.CompareReportingUndecidedAdditions(
					c.Context(), engineDocument(c, test.declared), current, &config.CompareOptions{Dialect: dialect}, builtintest.Runtime())

				c.Assert(err, qt.IsNil)
				c.Assert(diff.HasChanges(), qt.IsFalse)
				c.Assert(diagnostics.Features, qt.HasLen, 1)
				c.Assert(diagnostics.Features[0].Reason, qt.Equals, "cannot plan a change to ENGINE="+test.want+" on an existing table")
			})
		}
	}
}

// One engine under two spellings, and an engine the declaration leaves to the
// server, are no difference.
func TestCompare_TheSameCommonEngineIsSynced(t *testing.T) {
	tests := []struct{ name, held, declared string }{
		{name: "the same engine", held: "    engine: MyISAM\n", declared: "    engine: myisam\n"},
		{name: "the server's default", declared: "    engine: InnoDB\n"},
		{name: "an alias", held: "    engine: MEMORY\n", declared: "    engine: HEAP\n"},
		{name: "no engine declared", held: "    engine: MyISAM\n"},
		{name: "a target's own engine over the common one", held: "    engine: InnoDB\n",
			declared: "    engine: MyISAM\n    platform:\n      mysql: {engine: InnoDB}\n      mariadb: {engine: InnoDB}\n"},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				current := must.Must(goschematodb.ToDBSchema(c.Context(), engineDocument(c, test.held), dialect, builtintest.Runtime()))

				diff, diagnostics, err := schemadiff.CompareReportingUndecidedAdditions(
					c.Context(), engineDocument(c, test.declared), current, &config.CompareOptions{Dialect: dialect}, builtintest.Runtime())

				c.Assert(err, qt.IsNil)
				c.Assert(diff.HasChanges(), qt.IsFalse)
				c.Assert(diagnostics.Features, qt.HasLen, 0)
			})
		}
	}
}
