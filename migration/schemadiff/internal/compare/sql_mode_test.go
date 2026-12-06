package compare_test

import (
	"maps"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// noChange is the changes of a definition that did not change.
var noChange = make(map[string]string)

// sqlModeCases are a declared and a held sql_mode, and the change the
// comparison reports for a routine or a trigger between them. A declaration
// that states none leaves the held mode alone, a server that keeps none
// (any engine but MySQL and MariaDB) has nothing to compare, and the modes
// compare as sets without the reading modes, so the mode a routine Ptah
// created reads back with compares equal.
var sqlModeCases = []struct {
	name           string
	declared, held *string
	want           map[string]string
}{
	{name: "the same mode", declared: new("NO_ENGINE_SUBSTITUTION"), held: new("NO_ENGINE_SUBSTITUTION"), want: noChange},
	{name: "another order and case", declared: new("no_zero_date,strict_all_tables"),
		held: new("STRICT_ALL_TABLES,NO_ZERO_DATE"), want: noChange},
	{name: "a reading mode the session added", declared: new("NO_ENGINE_SUBSTITUTION"),
		held: new("ANSI_QUOTES,NO_ENGINE_SUBSTITUTION"), want: noChange},
	{name: "a declaration stating none", held: new("NO_ENGINE_SUBSTITUTION"), want: noChange},
	{name: "a server keeping none", declared: new("NO_ENGINE_SUBSTITUTION"), want: noChange},
	{name: "another mode", declared: new("NO_ENGINE_SUBSTITUTION"),
		held: new("STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION"),
		want: map[string]string{"sql_mode": "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION -> NO_ENGINE_SUBSTITUTION"}},
	{name: "no mode declared", declared: new(""), held: new("NO_ENGINE_SUBSTITUTION"),
		want: map[string]string{"sql_mode": "NO_ENGINE_SUBSTITUTION -> (none)"}},
	{name: "no mode held", declared: new("NO_ENGINE_SUBSTITUTION"), held: new(""),
		want: map[string]string{"sql_mode": "(none) -> NO_ENGINE_SUBSTITUTION"}},
}

// TestFunctionDefinitions_ComparesTheSQLMode compares the sql_mode a routine
// runs with. A routine created again under another mode runs its body by
// other rules, so a mode that differs is a change of the routine.
func TestFunctionDefinitions_ComparesTheSQLMode(t *testing.T) {
	for _, test := range sqlModeCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compare.FunctionDefinitionsWithDialect(
				schemamodel.Function{Name: "f", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1", SQLMode: test.declared},
				catalog.Function{Name: "f", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1", SQLMode: test.held},
				platform.MySQL,
			)

			c.Assert(diff.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestTriggerDefinitions_ComparesTheSQLMode compares the sql_mode a trigger
// runs with, as a routine's.
func TestTriggerDefinitions_ComparesTheSQLMode(t *testing.T) {
	for _, test := range sqlModeCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compare.TriggerDefinitions(
				schemamodel.Trigger{Name: "trg", Table: "t", Timing: "BEFORE", Event: "INSERT", Body: "SET NEW.n = 1", SQLMode: test.declared},
				catalog.Trigger{Name: "trg", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 1", SQLMode: test.held},
				platform.MariaDB,
				identifier.ForDialect(platform.MariaDB),
			)

			c.Assert(diff.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestFunctionDefinitions_RecreatesWithTheHeldState holds a routine created
// again for a body change to what the server holds where the declaration
// states nothing: its sql_mode, and the data access a routine of the same
// kind and volatility keeps. A declaration that states either writes its
// own, and another volatility takes the access it implies. Without the carry
// the routine is created under the session's mode with the access its
// volatility implies, and a held CONTAINS SQL or a loose mode is lost.
func TestFunctionDefinitions_RecreatesWithTheHeldState(t *testing.T) {
	held := catalog.Function{Name: "p", Kind: "procedure", Volatility: "VOLATILE", DataAccess: "CONTAINS SQL",
		Body: "SELECT 1", SQLMode: new("NO_ENGINE_SUBSTITUTION")}
	tests := []struct {
		name        string
		declared    schemamodel.Function
		wantMode    *string
		wantAccess  string
		wantChanges []string
	}{
		{name: "states neither", declared: schemamodel.Function{Name: "p", Kind: "procedure", Volatility: "VOLATILE", Body: "SELECT 2"},
			wantMode: new("NO_ENGINE_SUBSTITUTION"), wantAccess: "CONTAINS SQL", wantChanges: []string{"body"}},
		{name: "states both", declared: schemamodel.Function{Name: "p", Kind: "procedure", Volatility: "VOLATILE",
			DataAccess: "MODIFIES SQL DATA", SQLMode: new(""), Body: "SELECT 2"},
			wantMode: new(""), wantAccess: "MODIFIES SQL DATA", wantChanges: []string{"body", "data_access", "sql_mode"}},
		{name: "another volatility", declared: schemamodel.Function{Name: "p", Kind: "procedure", Volatility: "STABLE", Body: "SELECT 1"},
			wantMode: new("NO_ENGINE_SUBSTITUTION"), wantAccess: "", wantChanges: []string{"volatility"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compare.FunctionDefinitionsWithDialect(test.declared, held, platform.MySQL)

			c.Assert(slices.Sorted(maps.Keys(diff.Changes)), qt.DeepEquals, test.wantChanges)
			c.Assert(diff.Desired.SQLMode, qt.DeepEquals, test.wantMode)
			c.Assert(diff.Desired.DataAccess, qt.Equals, test.wantAccess)
		})
	}
}

// TestTriggers_RecreatesWithTheHeldSQLMode holds a trigger created again for
// a body change to the sql_mode the server holds where the declaration states
// none, and to the declared one where it states one.
func TestTriggers_RecreatesWithTheHeldSQLMode(t *testing.T) {
	tests := []struct {
		name     string
		declared *string
		want     *string
	}{
		{name: "states none", want: new("NO_ENGINE_SUBSTITUTION")},
		{name: "states one", declared: new("STRICT_ALL_TABLES"), want: new("STRICT_ALL_TABLES")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}

			compare.TriggersWithDialect(&schemamodel.Database{Triggers: []schemamodel.Trigger{{
				Name: "trg", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 2", SQLMode: test.declared,
			}}}, &catalog.Database{Triggers: []catalog.Trigger{{
				Name: "trg", Table: "t", Timing: "BEFORE", Event: "INSERT", ForEach: "ROW", Body: "SET NEW.n = 1",
				SQLMode: new("NO_ENGINE_SUBSTITUTION"),
			}}}, diff, platform.MySQL)

			c.Assert(diff.TriggersModified, qt.HasLen, 1)
			c.Assert(diff.TriggersModified[0].Desired.SQLMode, qt.DeepEquals, test.want)
		})
	}
}
