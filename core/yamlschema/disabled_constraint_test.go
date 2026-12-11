package yamlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
)

// disabledYAML declares a CHECK and a foreign key on child, each with value as
// its disabled key, or without the key where value is empty.
func disabledYAML(value string) []byte {
	disabled := ""
	if value != "" {
		disabled = "\n        disabled: " + value
	}
	return []byte(`tables:
  parent:
    columns:
      id: {type: INTEGER, primary: true}
  child:
    columns:
      n: {type: INTEGER}
      parent_id: {type: INTEGER}
    constraints:
      ck_n:
        type: CHECK
        check: n > 0` + disabled + `
      fk_parent:
        type: FOREIGN KEY
        columns: [parent_id]
        foreign_table: parent
        foreign_columns: [id]` + disabled + `
`)
}

// TestParse_DisabledConstraint_HappyPath reads `disabled` on a CHECK and a
// foreign key, which SQL Server writes as NOCHECK CONSTRAINT
// (stokaro/ptah#7359).
func TestParse_DisabledConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  map[string]bool
	}{
		{name: "disabled", value: "true", want: map[string]bool{"ck_n": true, "fk_parent": true}},
		{name: "disabled false", value: "false", want: map[string]bool{"ck_n": false, "fk_parent": false}},
		{name: "left out", value: "", want: map[string]bool{"ck_n": false, "fk_parent": false}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := yamlschema.Parse(t.Context(), yamlext.None(), disabledYAML(test.value))

			c.Assert(err, qt.IsNil)
			states := make(map[string]bool, len(db.Constraints))
			for _, constraint := range db.Constraints {
				states[constraint.Name] = constraint.Disabled
			}
			c.Assert(states, qt.DeepEquals, test.want)
		})
	}
}

// TestParse_DisabledConstraint_FailurePath refuses a key with no value, and
// one that is no boolean: either would otherwise declare the constraint
// enabled.
func TestParse_DisabledConstraint_FailurePath(t *testing.T) {
	tests := []struct {
		name, value, wantErr string
	}{
		{name: "no value", value: "null", wantErr: `(?s).*constraint "ck_n" has disabled with no value; write true or false.*`},
		{name: "not a boolean", value: "maybe", wantErr: `(?s).*constraint "ck_n": disabled: .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := yamlschema.Parse(t.Context(), yamlext.None(), disabledYAML(test.value))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}
