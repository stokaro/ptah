//go:build integration

package providercli_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/schemadiff"
)

func columnDeclarations() *schemamodel.Database {
	return &schemamodel.Database{Tables: []schemamodel.Table{{Name: "records", StructName: "Record", PrimaryKey: []string{"id"}}}, Fields: []schemamodel.Field{
		{Name: "id", StructName: "Record", Type: "BIGINT", Nullable: true},
		{Name: "value", StructName: "Record", Type: "TEXT", Nullable: true, Default: "", DefaultSet: true},
	}}
}

func columnObservation() *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{{Name: "records", Type: "TABLE", Columns: []catalog.Column{
		{Name: "id", DataType: "Int64", ColumnType: "Int64", IsNullable: "NO", IsPrimaryKey: true, OrdinalPosition: 1},
		{Name: "value", DataType: "TEXT", ColumnType: "TEXT", IsNullable: "YES", ColumnDefault: new("typed()"), OrdinalPosition: 2},
	}}}}
}

func TestProviderColumnsComparisonReadbackAndPrediction(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "column-semantics")
	desired, current := columnDeclarations(), columnObservation()
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "fixture", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
	c.Assert(desired.Fields[0].Nullable, qt.IsTrue)
	c.Assert(desired.Fields[0].Primary, qt.IsFalse)
	c.Assert(*current.Tables[0].Columns[1].ColumnDefault, qt.Equals, "typed()")

	read, err := dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), current, "fixture-columns", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(read.Fields[1].DefaultSet, qt.IsTrue)
	c.Assert(read.Fields[1].Default, qt.Equals, "")
	c.Assert(read.Fields[1].DefaultExpr, qt.Equals, "")
	c.Assert(read.Fields[0].DefaultSet, qt.IsFalse)

	predicted, err := goschematodb.ToDBSchema(c.Context(), desired, "fixture", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(predicted.Tables[0].Columns[0].ColumnType, qt.Equals, "Int64")
	c.Assert(predicted.Tables[0].Columns[0].IsNullable, qt.Equals, "NO")
	c.Assert(*predicted.Tables[0].Columns[1].ColumnDefault, qt.Equals, "typed()")
	diff, err = schemadiff.CompareWithDialect(c.Context(), desired, predicted, "fixture", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
	c.Assert(desired.Fields[0].Nullable, qt.IsTrue)
}

// A provider that answers the collation apart from the type reports a column
// whose collation alone changes as a collation change, with no type change.
// The same provider without schema.column-collations folds the collation into
// the type, so the comparison sees a type change instead.
func TestProviderColumnsCollation(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment []string
		want        map[string]string
	}{
		{"a provider that answers the collation", nil, map[string]string{"collation": " -> NOCASE"}},
		{"a provider without the feature", []string{"FIXTURE_COLUMN_COLLATIONS=off"}, map[string]string{"type": "TEXT -> TEXT COLLATE NOCASE"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, runtime := yamlProviderEnvironment(c, "column-semantics", test.environment)
			desired, current := columnDeclarations(), columnObservation()
			desired.Fields[1].Collate = "NOCASE"

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "fixture", runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes, qt.DeepEquals, test.want)
		})
	}
}

func TestProviderColumnsTrueNullabilityAndChangedDefault(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "column-semantics")
	desired, current := columnDeclarations(), columnObservation()
	desired.Tables[0].Comment = "nullable keys"
	current.Tables[0].Comment = "nullable keys"
	current.Tables[0].Columns[0].IsNullable = "YES"
	desired.Fields[1].Default = "next"
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "fixture", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	changed := diff.TablesModified[0].ColumnsModified[0]
	c.Assert(changed.Changes, qt.DeepEquals, map[string]string{"default": " -> next"})
	c.Assert(changed.Desired.Default, qt.Equals, "next")
	c.Assert(changed.Desired.DefaultSet, qt.IsTrue)
}

func TestProviderColumnsIncludesRemovedDefaultsAndSequenceSettings(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "column-semantics")
	desired, current := columnDeclarations(), columnObservation()
	current.Tables[0].Columns = append(current.Tables[0].Columns, catalog.Column{Name: "removed", DataType: "TEXT", IsNullable: "YES", ColumnDefault: new("typed()"), OrdinalPosition: 3})
	desired.Tables[0].Comment = "parent declaration"
	current.Tables[0].Comment = "parent observation"
	desired.Fields[0].Comment = "require complete parents"
	current.Tables[0].Columns[0].Comment = "require complete parents"
	desired.Fields[0].AutoInc = true
	desired.Fields[0].IdentityStart = "5"
	current.Tables[0].Columns[0].IsAutoIncrement = true
	current.Tables[0].Columns[0].IdentityStart = "1"
	current.Tables[0].Columns[0].SequenceRestart = "7"
	info := catalog.ServerInfo{Dialect: "fixture", Capabilities: capability.Of(map[capability.Capability]bool{capability.SerialColumns: true, capability.SerialSequenceOptions: true})}
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, info, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	table := diff.TablesModified[0]
	c.Assert(table.ColumnsModified, qt.HasLen, 1)
	c.Assert(table.ColumnsModified[0].Changes, qt.DeepEquals, map[string]string{"identity_start": "1 -> 5"})
	c.Assert(table.ColumnsModified[0].CurrentSequenceRestart, qt.Equals, "7")
	c.Assert(table.ColumnsRemoved, qt.HasLen, 1)
	c.Assert(table.ColumnsRemoved[0].DefaultSet, qt.IsTrue)
	c.Assert(table.ColumnsRemoved[0].Default, qt.Equals, "")
	info.Capabilities = capability.Capabilities{}
	diff, err = schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, info, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 0)
}

func TestProviderColumnsRefusesIncompleteFactsAndCancellation(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "column-semantics")
	for _, test := range []struct{ name, wantErr string }{
		{"incomplete", `provider compare columns failed \(Internal\)`},
		{"missing_default", `provider read column defaults failed \(Internal\)`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := columnDeclarations(), columnObservation()
			desired.Fields[1].Name = test.name
			current.Tables[0].Columns[1].Name = test.name
			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "fixture", runtime)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(diff, qt.IsNil)
		})
	}
	source := columnDeclarations()
	source.Tables[0].Name = "incomplete"
	projected, err := goschematodb.ToDBSchema(c.Context(), source, "fixture", runtime)
	c.Assert(err, qt.ErrorMatches, `provider project table creations failed \(Internal\)`)
	c.Assert(projected, qt.IsNil)
	current := columnObservation()
	current.Tables[0].Columns[1].Name = "missing_default"
	read, err := dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), current, "fixture", runtime)
	c.Assert(err, qt.ErrorMatches, `provider read column defaults failed \(Internal\)`)
	c.Assert(read, qt.IsNil)
	ctx, cancel := context.WithCancel(c.Context())
	cancel()
	diff, err := schemadiff.CompareWithDialect(ctx, columnDeclarations(), columnObservation(), "fixture", runtime)
	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(diff, qt.IsNil)
}

func TestProviderColumnsKeepsDistinctCapturedIdentities(t *testing.T) {
	c := qt.New(t)
	_, runtime := yamlProviderCommand(c, "column-semantics")
	desired, current := columnDeclarations(), columnObservation()
	current.Tables[0].Name = "RECORDS"
	current.Tables[0].Columns[0].Name = "ID"
	info := catalog.ServerInfo{Dialect: "fixture", IdentifierSemantics: comparisonRules()}
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, info, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
	c.Assert(current.Tables[0].Name, qt.Equals, "RECORDS")
	c.Assert(current.Tables[0].Columns[0].Name, qt.Equals, "ID")
}

// TestProviderColumnsTypeRounding compares a column type change a provider
// answers, the way YDB's provider owns the type aspect, and reads what the
// change does to the values with the readings the provider states. With them,
// Double under Float keeps fewer significant digits and is recorded for the
// scan, Int32 under Utf8 keeps every value, and Int32 under a name they leave
// out is recorded as a conversion whose values nothing reads, which the apply
// refuses. Without them, as for a provider that states conditions alone,
// each is planned as the provider answered it.
func TestProviderColumnsTypeRounding(t *testing.T) {
	for _, test := range []struct {
		name, rounding string
		held, declared string
		want           *difftypes.Rounding
	}{
		{"a double under a float, read", "read", "Double", "Float", &difftypes.Rounding{HeldType: "Double", DeclaredType: "Float"}},
		{"an integer under text, read", "read", "Int32", "Utf8", nil},
		{"an integer under a name the readings leave out", "read", "Int32", "Json",
			&difftypes.Rounding{HeldType: "Int32", DeclaredType: "Json", Unread: true}},
		{"a double under a float, without readings", "stated", "Double", "Float", nil},
		{"an integer under a name nothing reads, without readings", "stated", "Int32", "Json", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, runtime := yamlProviderEnvironment(c, "column-semantics", []string{"FIXTURE_ROUNDING=" + test.rounding})
			desired, current := columnDeclarations(), columnObservation()
			desired.Fields[1].Type = test.declared
			current.Tables[0].Columns[1].DataType = test.held
			current.Tables[0].Columns[1].ColumnType = test.held

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "fixture", runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			column := diff.TablesModified[0].ColumnsModified[0]
			c.Assert(column.Changes, qt.DeepEquals, map[string]string{"type": test.held + " -> " + test.declared})
			c.Assert(column.Rounding, qt.DeepEquals, test.want)
		})
	}
}
