package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/migration/safety"
)

// TestSafety_ARowPolicyRestatedAsItIsIsNotDestructive assesses the statement a
// plan writes for a policy ClickHouse kept past the drop of its table. Where the
// declaration states the same policy, its users gain and lose no row. A change of
// the filter stays an unknown effect.
func TestSafety_ARowPolicyRestatedAsItIsIsNotDestructive(t *testing.T) {
	kept := &chschema.ObservedRowPolicy{Filter: new("tenant = 1"), Composition: chschema.Permissive, Roles: chschema.RoleSelection{Names: []string{"alice"}}}
	tests := []struct {
		name, filter, reason string
		severity             safety.Severity
		access               schemaext.Access
	}{
		{name: "the same policy", filter: "tenant = 1", severity: safety.Warning, access: schemaext.AccessUnchanged,
			reason: "restating a row policy as it is keeps the rows its users read; it deletes no data"},
		{name: "another filter", filter: "tenant = 2", severity: safety.Destructive, access: schemaext.AccessUnknown,
			reason: "access effect is unknown: changing a row policy's filter changes the rows its users see; .*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			change := chdiff.NewRowPolicy(kept, &chschema.DesiredRowPolicy{Filter: new(test.filter), Roles: chschema.RoleSelection{Names: []string{"alice"}}})
			operation := chast.NewRowPolicy(chschema.RowPolicyRef("app", "orders", "tenant"), *change)

			assessed := safety.Assess([]ast.Node{&ast.ExtensionStatement{Payload: operation}})

			c.Assert(assessed, qt.HasLen, 1)
			c.Assert(assessed[0].Severity, qt.Equals, test.severity)
			c.Assert(assessed[0].Access, qt.Equals, test.access)
			c.Assert(assessed[0].Reason, qt.Matches, test.reason)
		})
	}
}
