package schemamodel

import (
	"maps"
	"slices"
)

// Clone returns a table with independent key, partition, and option definitions.
// Immutable facets retain their value ownership in both copies.
func (t Table) Clone() Table {
	if t.Mode != nil {
		t.Mode = new(*t.Mode)
		if t.Mode.Period != nil {
			t.Mode.Period = new(*t.Mode.Period)
		}
	}
	t.Projections = slices.Clone(t.Projections)
	t.Assumptions = slices.Clone(t.Assumptions)
	t.PrimaryKey = slices.Clone(t.PrimaryKey)
	t.PrimaryKeyParts = slices.Clone(t.PrimaryKeyParts)
	t.PrimaryKeyInclude = slices.Clone(t.PrimaryKeyInclude)
	t.Checks = slices.Clone(t.Checks)
	t.DependsOn = slices.Clone(t.DependsOn)
	t.Overrides = cloneOverrides(t.Overrides)
	return t
}

// Clone returns a field with independent enum values and target overrides.
func (f Field) Clone() Field {
	f.Enum = slices.Clone(f.Enum)
	f.Overrides = cloneOverrides(f.Overrides)
	return f
}

// Clone returns a constraint with independent column lists and optional values.
func (c Constraint) Clone() Constraint {
	c.Columns = slices.Clone(c.Columns)
	c.IncludeColumns = slices.Clone(c.IncludeColumns)
	c.ForeignColumns = slices.Clone(c.ForeignColumns)
	c.Requires = slices.Clone(c.Requires)
	if c.NullsDistinct != nil {
		c.NullsDistinct = new(*c.NullsDistinct)
	}
	return c
}

// Clone returns an enum with an independent value list.
func (e Enum) Clone() Enum {
	e.Values = slices.Clone(e.Values)
	return e
}

// Clone returns a trigger with independent argument and target lists and
// sql_mode.
func (t Trigger) Clone() Trigger {
	t.FunctionArguments = slices.Clone(t.FunctionArguments)
	t.Dialects = slices.Clone(t.Dialects)
	if t.SQLMode != nil {
		t.SQLMode = new(*t.SQLMode)
	}
	return t
}

func cloneOverrides(overrides map[string]map[string]string) map[string]map[string]string {
	result := maps.Clone(overrides)
	for target, properties := range result {
		result[target] = maps.Clone(properties)
	}
	return result
}
