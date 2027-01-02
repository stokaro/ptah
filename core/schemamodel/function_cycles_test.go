package schemamodel_test

import (
	"bytes"
	"log/slog"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// callers declares one function for each name, whose body calls the functions
// listed for it.
func callers(names []string, calls map[string][]string) *schemamodel.Database {
	database := &schemamodel.Database{}
	for _, name := range names {
		body := "SELECT 1"
		for _, callee := range calls[name] {
			body += " + " + callee + "()"
		}
		database.Functions = append(database.Functions, schemamodel.Function{Name: name, Returns: "integer", Language: "sql", Body: body})
	}
	return database
}

func TestDatabase_FunctionCycles(t *testing.T) {
	tests := []struct {
		name  string
		calls map[string][]string
		want  [][]string
	}{
		{name: "a chain", calls: map[string][]string{"a": {"b"}, "b": {"c"}}},
		{name: "a function that calls itself", calls: map[string][]string{"a": {"a"}}},
		{name: "two functions", calls: map[string][]string{"a": {"b"}, "b": {"a"}}, want: [][]string{{"a", "b"}}},
		{name: "through a third", calls: map[string][]string{"c": {"a"}, "a": {"b"}, "b": {"c"}}, want: [][]string{{"a", "b", "c"}}},
		{name: "a caller of the cycle is not in it", calls: map[string][]string{"b": {"c"}, "c": {"b"}, "a": {"b"}},
			want: [][]string{{"b", "c"}}},
		{name: "two cycles", calls: map[string][]string{"d": {"b"}, "b": {"d"}, "c": {"a"}, "a": {"c"}},
			want: [][]string{{"a", "c"}, {"b", "d"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			merged, err := schemamodel.Merge(callers([]string{"d", "c", "b", "a"}, test.calls))

			c.Assert(err, qt.IsNil)
			c.Assert(merged.Functions, qt.HasLen, 4)
			c.Assert(merged.FunctionCycles(), qt.DeepEquals, test.want)
		})
	}
}

// A model with nothing to read holds no cycle, and an unfinalized one records
// no call.
func TestDatabase_FunctionCycles_NothingRecorded(t *testing.T) {
	c := qt.New(t)
	var none *schemamodel.Database

	c.Assert(none.FunctionCycles(), qt.IsNil)
	c.Assert(callers([]string{"a", "b"}, map[string][]string{"a": {"b"}, "b": {"a"}}).FunctionCycles(), qt.IsNil)
}

// The condition reaches the caller in the result alone. An application that
// embeds the model finds no line of it in its own log.
func TestMerge_LogsNoFunctionCycle(t *testing.T) {
	c := qt.New(t)
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	c.Cleanup(func() { slog.SetDefault(previous) })

	merged, err := schemamodel.Merge(callers([]string{"a", "b"}, map[string][]string{"a": {"b"}, "b": {"a"}}))

	c.Assert(err, qt.IsNil)
	c.Assert(merged.FunctionCycles(), qt.HasLen, 1)
	c.Assert(logs.String(), qt.Equals, "")
}
