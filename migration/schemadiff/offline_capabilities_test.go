package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// declaredWorkload declares the ClickHouse workload all, from a source that
// makes no claim about the server's other workload entities, as a SQL schema
// file does.
func declaredWorkload() *schemamodel.Database {
	entity := must.Must(chschema.DesiredWorkloadEntityObject(chschema.WorkloadEntityRef("all"),
		chschema.DesiredWorkloadEntity{WorkloadEntity: chschema.WorkloadEntity{Workload: &chschema.Workload{}}}))
	return &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(entity))}
}

// TestCompareReportingUndecidedAdditionsFor_RefusesAWorkloadTheCapabilitiesCannotHold
// compares a declared workload with no connection, under capabilities that
// lack [capability.WorkloadEntities]: the zero set, which takes the dialect's
// default preset, ClickHouse 24.10, and that preset named. Both refuse the
// workload by name with a completed schema refusal.
func TestCompareReportingUndecidedAdditionsFor_RefusesAWorkloadTheCapabilitiesCannotHold(t *testing.T) {
	tests := []struct {
		name string
		caps capability.Capabilities
	}{
		{name: "zero set", caps: capability.Capabilities{}},
		{name: "ClickHouse 24.10", caps: capability.ClickHouse24()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())

			diff, _, err := schemadiff.CompareReportingUndecidedAdditionsFor(t.Context(), declaredWorkload(), &catalog.Database{},
				&config.CompareOptions{Dialect: platform.ClickHouse}, test.caps, runtime)

			var refusal *schemavalidation.RefusalError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*ClickHouse WORKLOAD "all" cannot be declared on this server: `+
				`workload entities need ClickHouse 24\.11 or later.*`)
			c.Assert(diff, qt.IsNil)
		})
	}
}

// TestCompareReportingUndecidedAdditionsFor_LeavesAWorkloadUndecidedWhereTheCapabilitiesHoldIt
// compares the same workload for ClickHouse 24.11. Nothing describes the
// server's workload entities, so the workload is reported as undecided and no
// change is planned for it.
func TestCompareReportingUndecidedAdditionsFor_LeavesAWorkloadUndecidedWhereTheCapabilitiesHoldIt(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())

	diff, diagnostics, err := schemadiff.CompareReportingUndecidedAdditionsFor(t.Context(), declaredWorkload(), &catalog.Database{},
		&config.CompareOptions{Dialect: platform.ClickHouse}, capability.ClickHouse2411(), runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
	c.Assert(diagnostics.Features, qt.HasLen, 1)
	c.Assert(diagnostics.Features[0].Subject, qt.DeepEquals, chschema.WorkloadEntityRef("all"))
}

// TestCompareReportingUndecidedAdditionsFor_ComparesATriggerConditionTheCurrentSideStates
// compares a declared CockroachDB trigger condition under CockroachDB 25,
// whose reader cannot report one. A current side read from such a server says
// so, and the condition is left alone. A current side that a document states,
// such as the --from file of a two-file diff, holds its own condition, and a
// different one is a change on that line as on every other (stokaro/ptah#7341).
func TestCompareReportingUndecidedAdditionsFor_ComparesATriggerConditionTheCurrentSideStates(t *testing.T) {
	tests := []struct {
		name         string
		caps         capability.Capabilities
		currentWhen  string
		whenUnread   bool
		wantModified int
	}{
		{name: "a CockroachDB 25 read", caps: capability.CockroachDB25(), whenUnread: true, wantModified: 0},
		{name: "a document under CockroachDB 25", caps: capability.CockroachDB25(), currentWhen: "NEW.id > 1", wantModified: 1},
		{name: "a document under the default preset", caps: capability.Capabilities{}, currentWhen: "NEW.id > 1", wantModified: 1},
		{name: "a document stating the same condition", caps: capability.CockroachDB25(), currentWhen: "NEW.id > 0", wantModified: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{Name: "orders", StructName: "Order"}},
				Fields: []schemamodel.Field{{Name: "id", StructName: "Order", Type: "INT8", Primary: true}},
				Triggers: []schemamodel.Trigger{{
					StructName: "Order", Name: "touch_orders", Table: "orders", Timing: "BEFORE", Event: "UPDATE",
					ForEach: "ROW", Body: "RETURN NEW;", When: "NEW.id > 0",
				}},
			}
			schemamodel.Finalize(desired)
			current := &catalog.Database{
				Tables: []catalog.Table{{Name: "orders", Schema: "public", Columns: []catalog.Column{
					{Name: "id", DataType: "INT8", IsPrimaryKey: true},
				}}},
				Triggers: []catalog.Trigger{{
					Name: "touch_orders", Schema: "public", Table: "orders", Timing: "BEFORE", Event: "UPDATE",
					ForEach: "ROW", Body: "RETURN NEW;", When: test.currentWhen, WhenUnread: test.whenUnread,
				}},
			}

			diff, _, err := schemadiff.CompareReportingUndecidedAdditionsFor(t.Context(), desired, current,
				&config.CompareOptions{Dialect: platform.CockroachDB}, test.caps, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TriggersModified, qt.HasLen, test.wantModified)
		})
	}
}

// TestCompareReportingUndecidedAdditionsFor_PlansForTheNamedPostgreSQLRelease
// compares a PostgreSQL role membership whose INHERIT option the declaration
// and the current side state differently. PostgreSQL 16 holds the option, so
// the default preset plans the change. PostgreSQL 14 has no such option,
// [capability.RoleMembershipInheritSet], so the comparison leaves it alone:
// the capabilities an offline diff names decide what it plans on an engine
// other than ClickHouse too.
func TestCompareReportingUndecidedAdditionsFor_PlansForTheNamedPostgreSQLRelease(t *testing.T) {
	tests := []struct {
		name         string
		caps         capability.Capabilities
		wantModified int
	}{
		{name: "default preset", caps: capability.Capabilities{}, wantModified: 1},
		{name: "PostgreSQL 14", caps: capability.Postgres14(), wantModified: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			desired := &schemamodel.Database{Roles: []schemamodel.Role{
				{Name: "readers", Inherit: true},
				{Name: "app", Inherit: true, MemberOf: []string{"readers"},
					MemberOptions: map[string]schemamodel.RoleMembershipOptions{"readers": {Inherit: new(false)}}},
			}}
			current := &catalog.Database{
				Roles: []catalog.Role{{Name: "readers", Inherit: true}, {Name: "app", Inherit: true}},
				RoleMemberships: []catalog.RoleMembership{
					{Role: "readers", Member: "app", InheritOption: new(true), SetOption: new(true)},
				},
			}

			diff, _, err := schemadiff.CompareReportingUndecidedAdditionsFor(t.Context(), desired, current,
				&config.CompareOptions{Dialect: platform.Postgres}, test.caps, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.RoleMembershipsModified, qt.HasLen, test.wantModified)
		})
	}
}
