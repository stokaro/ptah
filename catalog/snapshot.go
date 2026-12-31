package catalog

import (
	"slices"
)

// Clone returns a table with independent columns and mutable settings.
// Immutable facets retain their value ownership in both copies.
func (t Table) Clone() Table {
	if t.Mode != nil {
		t.Mode = new(*t.Mode)
		if t.Mode.Period != nil {
			t.Mode.Period = new(*t.Mode.Period)
		}
	}
	t.Columns = slices.Clone(t.Columns)
	for i := range t.Columns {
		t.Columns[i] = t.Columns[i].Clone()
	}
	t.PrimaryKeyOrder = slices.Clone(t.PrimaryKeyOrder)
	t.Parents = slices.Clone(t.Parents)
	t.Projections = slices.Clone(t.Projections)
	t.Assumptions = slices.Clone(t.Assumptions)
	return t
}

// Clone returns a column with independent optional metadata.
func (c Column) Clone() Column {
	c.ColumnDefault = cloneScalar(c.ColumnDefault)
	c.CharacterMaxLength = cloneScalar(c.CharacterMaxLength)
	c.NumericPrecision = cloneScalar(c.NumericPrecision)
	c.NumericScale = cloneScalar(c.NumericScale)
	c.DatetimePrecision = cloneScalar(c.DatetimePrecision)
	c.GeneratedExpression = cloneScalar(c.GeneratedExpression)
	c.StorageClauses = slices.Clone(c.StorageClauses)
	return c
}

// Clone returns a constraint with independent column lists and optional values.
func (c Constraint) Clone() Constraint {
	c.ColumnNames = slices.Clone(c.ColumnNames)
	c.PrimaryKeyParts = slices.Clone(c.PrimaryKeyParts)
	c.ForeignColumns = slices.Clone(c.ForeignColumns)
	c.IncludeColumns = slices.Clone(c.IncludeColumns)
	c.Requires = slices.Clone(c.Requires)
	c.ForeignTable = cloneScalar(c.ForeignTable)
	c.ForeignColumn = cloneScalar(c.ForeignColumn)
	c.DeleteRule = cloneScalar(c.DeleteRule)
	c.UpdateRule = cloneScalar(c.UpdateRule)
	c.CheckClause = cloneScalar(c.CheckClause)
	c.NullsDistinct = cloneScalar(c.NullsDistinct)
	c.UsingMethod = cloneScalar(c.UsingMethod)
	return c
}

// Clone returns a trigger with an independent function argument list and
// sql_mode.
func (t Trigger) Clone() Trigger {
	t.FunctionArguments = slices.Clone(t.FunctionArguments)
	t.SQLMode = cloneScalar(t.SQLMode)
	return t
}

// Clone returns an ownership observation with independent login knowledge.
func (o ObjectOwner) Clone() ObjectOwner {
	o.OwnerCanLogin = cloneScalar(o.OwnerCanLogin)
	return o
}

func cloneScalar[T ~string | ~int | ~bool](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
}
