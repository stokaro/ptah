package chcompare_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
	"ptah.run/dialect/clickhouse/chcompare"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

func workload(parent string, settings ...chschema.WorkloadSetting) chschema.WorkloadEntity {
	return chschema.WorkloadEntity{Workload: &chschema.Workload{Parent: parent, Settings: settings}}
}

func diskResource(disk string) chschema.WorkloadEntity {
	return chschema.WorkloadEntity{Resource: &chschema.Resource{Clauses: []chschema.ResourceClause{{Access: chschema.DiskRead, Disk: disk}}}}
}

func desiredEntities(c *qt.C, entities map[string]chschema.WorkloadEntity) schemaext.Objects {
	c.Helper()
	var objects []schemaext.Object
	for name, entity := range entities {
		object, err := chschema.DesiredWorkloadEntityObject(chschema.WorkloadEntityRef(name), chschema.DesiredWorkloadEntity{WorkloadEntity: entity})
		c.Assert(err, qt.IsNil)
		objects = append(objects, object)
	}
	collection, err := schemaext.NewObjects(objects...)
	c.Assert(err, qt.IsNil)
	return collection
}

func currentEntities(c *qt.C, entities map[string]chschema.WorkloadEntity, unread ...schemaext.SubjectCoverage) schemaext.ObjectState {
	c.Helper()
	var objects []schemaext.Object
	for name, entity := range entities {
		object, err := chschema.ObservedWorkloadEntityObject(chschema.WorkloadEntityRef(name), chschema.ObservedWorkloadEntity{WorkloadEntity: entity})
		c.Assert(err, qt.IsNil)
		objects = append(objects, object)
	}
	collection, err := schemaext.NewObjects(objects...)
	c.Assert(err, qt.IsNil)
	coverage, err := chschema.WorkloadEntityCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, unread)
	c.Assert(err, qt.IsNil)
	return schemaext.ObjectState{Objects: collection, Coverage: coverage}
}

func compareWorkloads(c *qt.C, desired schemaext.Objects, current schemaext.ObjectState) schemaext.ObjectComparisonResult {
	c.Helper()
	result, err := chcompare.WorkloadEntityService{}.CompareObjects(context.Background(), schemaext.ObjectComparisonRequest{
		Target: platform.ClickHouse, Capabilities: capability.ClickHouse2411(), Kinds: []schemaext.Kind{chschema.WorkloadEntityKind},
		Desired: schemaext.ObjectState{Objects: desired}, Current: current,
	})
	c.Assert(err, qt.IsNil)
	return result
}

type changeSummary struct {
	Name          string
	Before, After string
}

func summarize(changes []schemaext.ChangeRecord) []changeSummary {
	summaries := make([]changeSummary, len(changes))
	for i, change := range changes {
		before, after, _ := strings.Cut(change.Value.(*chdiff.WorkloadEntity).String(), " -> ")
		summaries[i] = changeSummary{Name: change.Subject.Name.Source, Before: before, After: after}
	}
	return summaries
}

// notes is the line a report writes for each unmanaged entity, in order.
func notes(unmanaged []schemaext.UnmanagedObject) []string {
	lines := make([]string, len(unmanaged))
	for i, object := range unmanaged {
		lines[i] = object.Note()
	}
	return lines
}

// unmanagedWorkload is the report line for an undeclared workload.
func unmanagedWorkload(name string) string {
	return "ClickHouse workload " + name + ": the schema does not declare it, so nothing is planned for it; DROP WORKLOAD in a migration removes it"
}

// unmanagedResource is the report line for an undeclared resource.
func unmanagedResource(name string) string {
	return "ClickHouse resource " + name + ": the schema does not declare it, so nothing is planned for it; DROP RESOURCE in a migration removes it"
}

// TestWorkloadEntityService_HappyPath covers the authority a declaration
// takes: it creates and replaces what it declares and keeps every other
// entity the server holds, reporting each one it read as unmanaged, a
// workload below a declared workload included. An entity the read could not
// describe is kept and not reported.
func TestWorkloadEntityService_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired := desiredEntities(c, map[string]chschema.WorkloadEntity{
		"io":    diskResource("default"),
		"team":  workload("all", chschema.WorkloadSetting{Name: "weight", Value: "5"}),
		"leaf":  workload("team", chschema.WorkloadSetting{Name: "max_io_requests", Value: "10", Resource: "io"}),
		"same":  workload("all", chschema.WorkloadSetting{Name: "weight", Value: "1.50"}),
		"named": workload("kept_below_team"),
	})
	current := currentEntities(c, map[string]chschema.WorkloadEntity{
		"all":             workload(""),
		"io":              diskResource("s3"),
		"team":            workload("all", chschema.WorkloadSetting{Name: "weight", Value: "2"}),
		"gone":            workload("team"),
		"gone_child":      workload("gone"),
		"kept_below_team": workload("team"),
		"same":            workload("all", chschema.WorkloadSetting{Name: "weight", Value: "1.5"}),
		"other":           workload("all"),
		"other_io":        diskResource("default"),
	}, schemaext.SubjectCoverage{Kind: chschema.WorkloadEntityKind, Subject: chschema.WorkloadEntityRef("cpu"),
		Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "a CPU resource"}})

	result := compareWorkloads(c, desired, current)

	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(summarize(result.Changes), qt.DeepEquals, []changeSummary{
		{Name: "io", Before: "RESOURCE", After: "RESOURCE"},
		{Name: "leaf", Before: "none", After: "WORKLOAD"},
		{Name: "named", Before: "none", After: "WORKLOAD"},
		{Name: "team", Before: "WORKLOAD", After: "WORKLOAD"},
	})
	c.Assert(notes(result.Unmanaged), qt.DeepEquals, []string{
		unmanagedWorkload("all"), unmanagedWorkload("gone"), unmanagedWorkload("gone_child"),
		unmanagedWorkload("kept_below_team"), unmanagedWorkload("other"), unmanagedResource("other_io"),
	})
	c.Assert(result.Counts, qt.DeepEquals, []schemaext.ObjectCount{{Kind: chdiff.WorkloadEntityKind, Matched: 3, Added: 2}})
}

// TestWorkloadEntityService_HierarchyClaimsNothing holds an undeclared
// workload below a declared one. The hierarchy gives the declaration no
// authority over it: whatever its parent, it is kept, reported as unmanaged
// and never dropped, and so are its own children. On 24.11 to 25.x a server
// holds one root, so a declaration that states the root and a child of it
// is the first row.
func TestWorkloadEntityService_HierarchyClaimsNothing(t *testing.T) {
	tests := []struct {
		name             string
		desired, current map[string]chschema.WorkloadEntity
		unmanaged        []string
	}{
		{
			name:      "undeclared child of a declared root",
			desired:   map[string]chschema.WorkloadEntity{"root": workload(""), "team": workload("root")},
			current:   map[string]chschema.WorkloadEntity{"root": workload(""), "team": workload("root"), "stray": workload("root")},
			unmanaged: []string{unmanagedWorkload("stray")},
		},
		{
			name:    "undeclared child of a declared non-root workload",
			desired: map[string]chschema.WorkloadEntity{"root": workload(""), "team": workload("root")},
			current: map[string]chschema.WorkloadEntity{
				"root": workload(""), "team": workload("root"), "stray": workload("team"), "stray_child": workload("stray"),
			},
			unmanaged: []string{unmanagedWorkload("stray"), unmanagedWorkload("stray_child")},
		},
		{
			name:    "declared parent taken out of the declaration with an undeclared child",
			desired: map[string]chschema.WorkloadEntity{"root": workload("")},
			current: map[string]chschema.WorkloadEntity{
				"root": workload(""), "team": workload("root"), "member": workload("team"),
			},
			unmanaged: []string{unmanagedWorkload("member"), unmanagedWorkload("team")},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result := compareWorkloads(c, desiredEntities(c, test.desired), currentEntities(c, test.current))

			c.Assert(result.Changes, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(notes(result.Unmanaged), qt.DeepEquals, test.unmanaged)
		})
	}
}

// TestWorkloadEntityService_DeclaresNothing shows that a declaration stating
// no entity changes none, whatever the server holds, and reports each one.
func TestWorkloadEntityService_DeclaresNothing(t *testing.T) {
	c := qt.New(t)
	current := currentEntities(c, map[string]chschema.WorkloadEntity{
		"all": workload(""), "child": workload("all"), "io": diskResource("default"),
	})

	result := compareWorkloads(c, desiredEntities(c, nil), current)

	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(notes(result.Unmanaged), qt.DeepEquals, []string{unmanagedWorkload("all"), unmanagedWorkload("child"), unmanagedResource("io")})
}

func TestWorkloadEntityService_FailurePath(t *testing.T) {
	t.Run("form changes", func(t *testing.T) {
		c := qt.New(t)
		desired := desiredEntities(c, map[string]chschema.WorkloadEntity{"x": workload("")})
		current := currentEntities(c, map[string]chschema.WorkloadEntity{"x": diskResource("default")})

		result := compareWorkloads(c, desired, current)

		c.Assert(result.Changes, qt.HasLen, 0)
		c.Assert(result.Undecided, qt.HasLen, 1)
		c.Assert(result.Undecided[0].Reason, qt.Matches, `the declaration states a WORKLOAD and the server holds a RESOURCE .*`)
	})
	t.Run("unread entity of the declared name", func(t *testing.T) {
		c := qt.New(t)
		desired := desiredEntities(c, map[string]chschema.WorkloadEntity{"cpu": diskResource("default")})
		current := currentEntities(c, nil, schemaext.SubjectCoverage{Kind: chschema.WorkloadEntityKind, Subject: chschema.WorkloadEntityRef("cpu"),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "a CPU resource"}})

		result := compareWorkloads(c, desired, current)

		c.Assert(result.Changes, qt.HasLen, 0)
		c.Assert(result.Undecided, qt.HasLen, 1)
		c.Assert(result.Undecided[0].Reason, qt.Equals, "the server's workload entity of this name, or its absence, was not established: a CPU resource")
	})
	for _, test := range []struct {
		name string
		caps capability.Capabilities
	}{
		{name: "server without workload entities", caps: capability.ClickHouse24()},
		{name: "no capabilities named", caps: capability.Capabilities{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := chcompare.WorkloadEntityService{}.CompareObjects(context.Background(), schemaext.ObjectComparisonRequest{
				Target: platform.ClickHouse, Capabilities: test.caps, Kinds: []schemaext.Kind{chschema.WorkloadEntityKind},
				Desired: schemaext.ObjectState{Objects: desiredEntities(c, map[string]chschema.WorkloadEntity{
					"io": diskResource("default"), "team": workload(""),
				})},
				Current: currentEntities(c, nil),
			})

			// A completed refusal, not a failed comparison: callers that tell
			// the two apart, such as the schema census, read it as a refusal.
			var refusal *schemavalidation.RefusalError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `ClickHouse RESOURCE "io" cannot be declared on this server: `+
				`workload entities need ClickHouse 24\.11 or later, and the capabilities this run plans with lack workload_entities`)
			c.Assert(result.Complete, qt.IsFalse)
		})
	}
	t.Run("wrong target", func(t *testing.T) {
		c := qt.New(t)
		result, err := chcompare.WorkloadEntityService{}.CompareObjects(context.Background(), schemaext.ObjectComparisonRequest{
			Target: platform.MySQL, Kinds: []schemaext.Kind{chschema.WorkloadEntityKind},
		})
		c.Assert(err, qt.ErrorMatches, `.*ClickHouse workload entity comparison on "mysql"`)
		c.Assert(result.Complete, qt.IsFalse)
	})
}

// TestWorkloadEntityService_PlansWhereTheTargetHoldsThem is the control for
// the refusal above: the same declaration against the same read, a server
// whose entities were read completely and hold none, is planned once the
// target carries capability.WorkloadEntities.
func TestWorkloadEntityService_PlansWhereTheTargetHoldsThem(t *testing.T) {
	c := qt.New(t)
	desired := desiredEntities(c, map[string]chschema.WorkloadEntity{"io": diskResource("default"), "team": workload("")})

	result := compareWorkloads(c, desired, currentEntities(c, nil))

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(summarize(result.Changes), qt.DeepEquals, []changeSummary{
		{Name: "io", Before: "none", After: "RESOURCE"},
		{Name: "team", Before: "none", After: "WORKLOAD"},
	})
}

// TestWorkloadEntityService_RefusesWithoutTheCapabilityWhenNothingDiffers
// shows that the refusal is about the target rather than a planned
// statement: an entity declared on both sides of a comparison for a target
// without capability.WorkloadEntities is refused as well.
func TestWorkloadEntityService_RefusesWithoutTheCapabilityWhenNothingDiffers(t *testing.T) {
	c := qt.New(t)

	result, err := chcompare.WorkloadEntityService{}.CompareObjects(context.Background(), schemaext.ObjectComparisonRequest{
		Target: platform.ClickHouse, Capabilities: capability.ClickHouse24(), Kinds: []schemaext.Kind{chschema.WorkloadEntityKind},
		Desired: schemaext.ObjectState{Objects: desiredEntities(c, map[string]chschema.WorkloadEntity{"team": workload("")})},
		Current: currentEntities(c, map[string]chschema.WorkloadEntity{"team": workload("")}),
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `ClickHouse WORKLOAD "team" cannot be declared on this server: .*`)
	c.Assert(result.Complete, qt.IsFalse)
}

// TestWorkloadEntityService_LeavesADeclaredEntityUndecidedWhereNothingWasRead
// compares a declaration with a server whose entities were not inspected,
// as for an account that system.tables lists neither catalog to. The target
// can hold entities, so nothing is refused, and the read established nothing
// about either name, so nothing is planned: each declared entity is
// undecided.
func TestWorkloadEntityService_LeavesADeclaredEntityUndecidedWhereNothingWasRead(t *testing.T) {
	c := qt.New(t)
	coverage, err := chschema.WorkloadEntityCoverage(schemaext.Observed,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the account sees 0 of the catalogs"}, nil)
	c.Assert(err, qt.IsNil)
	desired := desiredEntities(c, map[string]chschema.WorkloadEntity{"io": diskResource("default"), "team": workload("")})

	result := compareWorkloads(c, desired, schemaext.ObjectState{Coverage: coverage})

	c.Assert(result.Changes, qt.HasLen, 0)
	c.Assert(undecidedNames(result.Undecided), qt.DeepEquals, []string{"io", "team"})
	c.Assert(result.Undecided[0].Reason, qt.Equals,
		"the server's workload entity of this name, or its absence, was not established: the account sees 0 of the catalogs")
}

// undecidedNames is the name of each undecided subject, sorted.
func undecidedNames(undecided []schemaext.UndecidedChange) []string {
	names := make([]string, len(undecided))
	for i, record := range undecided {
		names[i] = record.Subject.Name.Source
	}
	slices.Sort(names)
	return names
}
