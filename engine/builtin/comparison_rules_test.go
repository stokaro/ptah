package builtin_test

import (
	"reflect"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemacomparison"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtindialects"
)

// registeredRules names the members of rules a target registered, in the
// order Rules declares them: each rule that is not nil, and each switch that
// is true.
func registeredRules(rules schemacomparison.Rules) []string {
	value := reflect.ValueOf(rules)
	var names []string
	for position := range value.NumField() {
		field := value.Field(position)
		if field.Kind() == reflect.Bool && field.Bool() || field.Kind() != reflect.Bool && !field.IsNil() {
			names = append(names, value.Type().Field(position).Name)
		}
	}
	return names
}

// TestComparisonRules_EachTargetRegistersItsOwnersRules pins which comparison
// rules the built-in runtime registers for every built-in target. The shared
// comparison reads an index definition, a partial index's predicate, a
// generated column's expression and the index a server builds for a foreign
// key through these rules alone, so a target missing one is compared as if
// its engine had none of that behavior.
func TestComparisonRules_EachTargetRegistersItsOwnersRules(t *testing.T) {
	want := map[string][]string{
		"postgres":    {"Indexes", "GeneratedExpressions", "Routines"},
		"mysql":       {"Constraints", "Indexes", "ForeignKeyIndexes", "GeneratedExpressions", "Routines", "Read"},
		"mariadb":     {"Constraints", "Indexes", "ForeignKeyIndexes", "GeneratedExpressions", "Routines", "Read"},
		"clickhouse":  {"Checks", "IndexDefinitions", "GeneratedExpressions", "ViewQueries"},
		"sqlite":      {"Indexes"},
		"sqlserver":   {"Constraints", "IndexDefinitions", "IndexPredicates", "GeneratedExpressions", "Routines"},
		"cockroachdb": {"Indexes", "Routines"},
		"yugabytedb":  {"Indexes", "Routines"},
		"oracle":      {"IndexDefinitions", "Routines"},
	}
	runtime := must.Must(builtin.New())
	described := builtindialects.Descriptors()
	c := qt.New(t)
	c.Assert(described, qt.HasLen, len(want))
	for _, dialect := range described {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			rules, err := runtime.ComparisonRules(dialect.Name)
			c.Assert(err, qt.IsNil)
			c.Assert(registeredRules(rules), qt.DeepEquals, want[dialect.Name])
		})
	}
}
