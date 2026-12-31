package difftypes_test

import (
	"encoding/json"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
)

// TestSequenceChanges_TheWireShapeIsUnchanged is the same promise for the
// sequence family off `[]string`.
//
// One test per family rather than one shared table: the promise is per FIELD,
// and a table that iterated over an interface would pass for a family whose
// marshaller had never been written.
func TestSequenceChanges_TheWireShapeIsUnchanged(t *testing.T) {
	increment := int64(5)
	tests := []struct {
		name    string
		changes difftypes.SequenceChanges
		want    string
		why     string
	}{
		{
			name:    "nil is null",
			changes: nil,
			want:    "null",
			why:     "null is a comparison that did not run",
		},
		{
			name:    "empty is an empty array",
			changes: difftypes.SequenceChanges{},
			want:    "[]",
			why:     "[] is a comparison that ran and found nothing",
		},
		{
			name: "the definition does not reach the wire",
			changes: difftypes.SequenceChanges{
				{Name: "s", AsType: "bigint", Increment: &increment, OwnedBy: "orders.id"},
			},
			want: `["s"]`,
			why:  "a name list is what format_version 1 has always carried here",
		},
		{
			name:    "a schema-qualified sequence keeps its qualified spelling",
			changes: difftypes.SequenceChanges{{Name: "s", Schema: "app"}},
			want:    `["app.s"]`,
			why:     "the identity a consumer keys on is unchanged",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := json.Marshal(test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want, qt.Commentf("%s", test.why))
		})
	}
}

// TestEnumChanges_TheWireShapeIsUnchanged is the same promise for the fifth
// family off `[]string`.
func TestEnumChanges_TheWireShapeIsUnchanged(t *testing.T) {
	tests := []struct {
		name    string
		changes difftypes.EnumChanges
		want    string
		why     string
	}{
		{
			name:    "nil is null",
			changes: nil,
			want:    "null",
			why:     "null is a comparison that did not run",
		},
		{
			name:    "empty is an empty array",
			changes: difftypes.EnumChanges{},
			want:    "[]",
			why:     "[] is a comparison that ran and found nothing",
		},
		{
			name:    "the values do not reach the wire",
			changes: difftypes.EnumChanges{{Name: "status", Values: []string{"draft", "live"}}},
			want:    `["status"]`,
			why:     "a name list is what format_version 1 has always carried here",
		},
		{
			name:    "a schema-qualified enum keeps its qualified spelling",
			changes: difftypes.EnumChanges{{Name: "status", Schema: "app"}},
			want:    `["app.status"]`,
			why:     "the identity a consumer keys on is unchanged",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := json.Marshal(test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want, qt.Commentf("%s", test.why))
		})
	}
}

// TestViewChanges_TheWireShapeIsUnchanged is the same promise for the seventh
// family off `[]string`.
func TestViewChanges_TheWireShapeIsUnchanged(t *testing.T) {
	tests := []struct {
		name    string
		changes difftypes.ViewChanges
		want    string
		why     string
	}{
		{
			name:    "nil is null",
			changes: nil,
			want:    "null",
			why:     "null is a comparison that did not run",
		},
		{
			name:    "empty is an empty array",
			changes: difftypes.ViewChanges{},
			want:    "[]",
			why:     "[] is a comparison that ran and found nothing",
		},
		{
			name: "the body, the check option and the attributes do not reach the wire",
			changes: difftypes.ViewChanges{{
				Name:       "active_users",
				Body:       "SELECT id FROM users",
				WithCheck:  true,
				Attributes: []string{"SCHEMABINDING"},
			}},
			want: `["active_users"]`,
			why:  "a name list is what format_version 1 has always carried here",
		},
		{
			name:    "a schema-qualified view keeps its qualified spelling",
			changes: difftypes.ViewChanges{{Name: "reporting.active_users"}},
			want:    `["reporting.active_users"]`,
			why:     "the schema is folded into the name, so the name IS the identity a consumer keys on",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := json.Marshal(test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want, qt.Commentf("%s", test.why))
		})
	}
}

// TestMaterializedViewChanges_TheWireShapeIsUnchanged is the same promise for
// the eighth family off `[]string`.
func TestMaterializedViewChanges_TheWireShapeIsUnchanged(t *testing.T) {
	tests := []struct {
		name    string
		changes difftypes.MaterializedViewChanges
		want    string
		why     string
	}{
		{
			name:    "nil is null",
			changes: nil,
			want:    "null",
			why:     "null is a comparison that did not run",
		},
		{
			name:    "empty is an empty array",
			changes: difftypes.MaterializedViewChanges{},
			want:    "[]",
			why:     "[] is a comparison that ran and found nothing",
		},
		{
			name: "the body and the refresh schedule do not reach the wire",
			changes: difftypes.MaterializedViewChanges{{
				Name:   "reporting.user_counts",
				Body:   "SELECT count() FROM users",
				Facets: hourlyRefresh(),
			}},
			want: `["reporting.user_counts"]`,
			why:  "a name list is what format_version 1 has always carried here",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := json.Marshal(test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want, qt.Commentf("%s", test.why))
		})
	}
}

// hourlyRefresh is a ClickHouse refresh schedule as source decoding attaches
// it to a materialized view.
func hourlyRefresh() schemaext.Facets {
	schedule := &chschema.DesiredRefresh{Schedule: chschema.Schedule{Mode: chschema.RefreshEvery, Interval: "1 HOUR"}}
	return must.Must(must.Must(schemaext.NewFacets(schedule)).WithTargetScope(chschema.RefreshKind, "clickhouse"))
}

// TestColumnChanges_TheWireShapeIsUnchanged is the same promise for the
// twelfth family off `[]string`. Hypertables and continuous aggregates are
// owner changes and carry their operands in the owner's codec.
func TestColumnChanges_TheWireShapeIsUnchanged(t *testing.T) {
	tests := []struct {
		name    string
		changes difftypes.ColumnChanges
		want    string
		why     string
	}{
		{
			name:    "nil is null",
			changes: nil,
			want:    "null",
			why:     "null is a comparison that did not run",
		},
		{
			name:    "empty is an empty array",
			changes: difftypes.ColumnChanges{},
			want:    "[]",
			why:     "[] is a comparison that ran and found nothing",
		},
		{
			name: "the definition does not reach the wire",
			changes: difftypes.ColumnChanges{{
				StructName: "User",
				Name:       "email",
				Type:       "VARCHAR(255)",
				Nullable:   true,
				Foreign:    "accounts(id)",
			}},
			want: `["email"]`,
			why:  "a name list is what format_version 1 has always carried here",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := json.Marshal(test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want, qt.Commentf("%s", test.why))
		})
	}
}

// TestRoleChanges_TheWireShapeIsUnchanged is the same promise for the
// thirteenth family off `[]string`, and the one where it is a security
// property rather than only a compatibility one.
func TestRoleChanges_TheWireShapeIsUnchanged(t *testing.T) {
	tests := []struct {
		name    string
		changes difftypes.RoleChanges
		want    string
		why     string
	}{
		{
			name:    "nil is null",
			changes: nil,
			want:    "null",
			why:     "null is a comparison that did not run",
		},
		{
			name:    "empty is an empty array",
			changes: difftypes.RoleChanges{},
			want:    "[]",
			why:     "[] is a comparison that ran and found nothing",
		},
		{
			name: "the attributes do not reach the wire, and neither does the password",
			changes: difftypes.RoleChanges{{
				Name:      "app_user",
				Login:     true,
				Superuser: true,
				Password:  "hunter2",
			}},
			want: `["app_user"]`,
			why:  "a role's password must not appear in a migration document",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := json.Marshal(test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want, qt.Commentf("%s", test.why))
			c.Assert(string(encoded), qt.Not(qt.Contains), "hunter2",
				qt.Commentf("asserted separately from the shape, because this is the half that matters"))
		})
	}
}

// TestFunctionChanges_TheWireShapeIsUnchanged is the same promise for the
// fourteenth family off `[]string`, the one that retires a parallel field.
func TestFunctionChanges_TheWireShapeIsUnchanged(t *testing.T) {
	tests := []struct {
		name    string
		changes difftypes.FunctionChanges
		want    string
		why     string
	}{
		{
			name:    "nil is null",
			changes: nil,
			want:    "null",
			why:     "null is a comparison that did not run",
		},
		{
			name:    "empty is an empty array",
			changes: difftypes.FunctionChanges{},
			want:    "[]",
			why:     "[] is a comparison that ran and found nothing",
		},
		{
			name: "neither the body nor the drop signature reaches the wire",
			changes: difftypes.FunctionChanges{{
				Function: schemamodel.Function{
					Name: "bump", Parameters: "a integer", Returns: "integer",
					Language: "sql", Body: "SELECT a + 1",
				},
				Signature: new("integer"),
			}},
			want: `["bump"]`,
			why:  "a name list is what format_version 1 has always carried here",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			encoded, err := json.Marshal(test.changes)

			c.Assert(err, qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.want, qt.Commentf("%s", test.why))
		})
	}
}

// TestFunctionChanges_TheSignatureIsNotTheParameters is the distinction this
// family exists to keep.
//
// `Parameters` is what the author wrote -- names, defaults, OUT arguments and
// all -- and `Signature` is what identifies an overload to `DROP FUNCTION`.
// PostgreSQL answers a bare name with `function name "f" is not unique`
// whenever a schema holds more than one, and IF EXISTS does not help, because
// the refusal is about ambiguity rather than existence (stokaro/ptah#2296).
func TestFunctionChanges_TheSignatureIsNotTheParameters(t *testing.T) {
	c := qt.New(t)

	changes := difftypes.FunctionChanges{{
		Function:  schemamodel.Function{Name: "bump", Parameters: "a integer DEFAULT 1"},
		Signature: new("integer"),
	}}

	c.Assert(changes[0].Parameters, qt.Equals, "a integer DEFAULT 1",
		qt.Commentf("what the author wrote, which a CREATE renders"))
	c.Assert(changes[0].Signature, qt.DeepEquals, new("integer"),
		qt.Commentf("what identifies the overload, which a DROP addresses"))
	c.Assert(changes.Removals(), qt.DeepEquals,
		[]difftypes.RoutineRemoval{{Name: "bump", Signature: new("integer")}},
		qt.Commentf("and this is the shape the parallel list used to hold"))
}
