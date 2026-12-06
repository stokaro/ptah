package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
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
