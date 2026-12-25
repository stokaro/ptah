package chprepare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/core/schemaprojection"
	"ptah.run/dialect/clickhouse/chprepare"
	"ptah.run/dialect/clickhouse/chschema"
)

// keyNullabilityDeclaration is a MergeTree table whose sorting key holds id
// and n as elements of their own and reads d inside ifNull. d and n declare
// themselves nullable, and r has the raw type Nullable(String) without
// declaring itself nullable.
func keyNullabilityDeclaration(settings string) schemacapture.TableDeclaration {
	desired := &chschema.DesiredTable{
		Engine:  chschema.Setting{State: chschema.Explicit, Value: "MergeTree"},
		OrderBy: chschema.Setting{State: chschema.Explicit, Value: "(id, ifNull(d, toDate('1970-01-01')), n)"},
	}
	if settings != "" {
		desired.Settings = chschema.Setting{State: chschema.Explicit, Value: settings}
	}
	return schemacapture.TableDeclaration{
		Table: schemamodel.Table{Name: "events", Facets: must.Must(schemaext.NewFacets(desired))},
		Fields: []schemamodel.Field{
			{Name: "id", Type: "Int32"},
			{Name: "d", Type: "Date", Nullable: true},
			{Name: "n", Type: "Int32", Nullable: true},
			{Name: "r", Type: "Nullable(String)", TypeRawSQL: true},
		},
	}
}

// A column the key reads inside an expression keeps the nullability it
// declares, a bare key element is NOT NULL unless allow_nullable_key is on, and
// a raw Nullable type holds NULL. Key membership still covers every column the
// key reads, as system.columns.is_in_primary_key reports it.
func TestPrepareTables_StatesColumnNullability(t *testing.T) {
	for _, test := range []struct {
		name     string
		settings string
		want     map[string]bool
	}{
		{name: "the default", want: map[string]bool{"n": false, "r": true}},
		{name: "allow_nullable_key", settings: "allow_nullable_key = 1", want: map[string]bool{"r": true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := schemapreparation.Request{Target: "clickhouse", Tables: []schemapreparation.Table{{
				Subject:          objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).TableParts("", "events"),
				Desired:          keyNullabilityDeclaration(test.settings),
				CurrentKnowledge: schemaext.Knowledge{State: schemaext.Absent},
			}}}

			result, err := (chprepare.Service{}).PrepareTables(t.Context(), request)
			c.Assert(err, qt.IsNil)
			capture, err := schemapreparation.Accept(request, result)

			c.Assert(err, qt.IsNil)
			prepared := capture.Prepared[0]
			c.Assert(prepared.ColumnNullability, qt.DeepEquals, test.want)
			c.Assert(prepared.Desired.Fields[1].Nullable, qt.IsTrue)
			c.Assert(prepared.Desired.Fields[2].Nullable, qt.IsTrue)
			c.Assert(prepared.ColumnPrimaryKeysPrepared, qt.IsTrue)
			c.Assert([]bool{
				prepared.Desired.Fields[0].Primary, prepared.Desired.Fields[1].Primary,
				prepared.Desired.Fields[2].Primary, prepared.Desired.Fields[3].Primary,
			}, qt.DeepEquals, []bool{true, true, true, false})
		})
	}
}

// A table declared with no key clause takes its ORDER BY from its primary-key
// columns, so a composite key member declared nullable is created NOT NULL.
func TestPrepareTables_StatesDerivedKeyNullability(t *testing.T) {
	c := qt.New(t)
	request := schemapreparation.Request{Target: "clickhouse", Tables: []schemapreparation.Table{{
		Subject: objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).TableParts("", "events"),
		Desired: schemacapture.TableDeclaration{
			Table: schemamodel.Table{Name: "events", PrimaryKey: []string{"id", "d"}},
			Fields: []schemamodel.Field{
				{Name: "id", Type: "Int32", Primary: true},
				{Name: "d", Type: "Date", Nullable: true, Primary: true},
				{Name: "n", Type: "Int32", Nullable: true},
			},
		},
		CurrentKnowledge: schemaext.Knowledge{State: schemaext.Absent},
	}}}

	result, err := (chprepare.Service{}).PrepareTables(t.Context(), request)
	c.Assert(err, qt.IsNil)

	c.Assert(result.Tables[0].ColumnNullability, qt.DeepEquals, map[string]bool{"d": false})
}

// An engine outside the MergeTree family takes no sorting key from the
// primary-key columns, so a composite key member keeps the nullability it
// declares.
func TestPrepareTables_DerivesNoKeyOutsideMergeTree(t *testing.T) {
	c := qt.New(t)
	request := schemapreparation.Request{Target: "clickhouse", Tables: []schemapreparation.Table{{
		Subject: objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).TableParts("", "events"),
		Desired: schemacapture.TableDeclaration{
			Table: schemamodel.Table{Name: "events", Engine: "Memory", PrimaryKey: []string{"id", "d"}},
			Fields: []schemamodel.Field{
				{Name: "id", Type: "Int32", Primary: true},
				{Name: "d", Type: "Date", Nullable: true, Primary: true},
			},
		},
		CurrentKnowledge: schemaext.Knowledge{State: schemaext.Absent},
	}}}

	result, err := (chprepare.Service{}).PrepareTables(t.Context(), request)
	c.Assert(err, qt.IsNil)

	c.Assert(result.Tables[0].ColumnNullability, qt.IsNil)
}

// The creation projection predicts what a read of the created table reports,
// which the file-as-current side of a comparison takes.
func TestProjectTableCreations_StatesColumnNullability(t *testing.T) {
	for _, test := range []struct {
		name     string
		settings string
		want     map[string]bool
	}{
		{name: "the default", want: map[string]bool{"n": false, "r": true}},
		{name: "allow_nullable_key", settings: "allow_nullable_key = 1", want: map[string]bool{"r": true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := schemaprojection.TableCreationRequest{Target: "clickhouse", Identifiers: identifier.ForDialect("clickhouse"),
				Tables: []schemaprojection.TableCreationInput{{
					Subject:     objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).TableParts("", "events"),
					Declaration: keyNullabilityDeclaration(test.settings),
				}}}

			result, err := (chprepare.Service{}).ProjectTableCreations(t.Context(), request)
			c.Assert(err, qt.IsNil)
			result, err = schemaprojection.AcceptTableCreations(request, result)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Tables[0].ColumnNullability, qt.DeepEquals, test.want)
			c.Assert(result.Tables[0].ColumnPrimaryKeys, qt.DeepEquals, []string{"id", "d", "n"})
		})
	}
}

// A table whose ClickHouse facet is excluded for this target is created from
// the declaration alone, with the ORDER BY the renderer derives from its
// primary-key columns. The creation projection states the nullability that
// table holds, as preparation does for the same declaration, so the
// file-as-current side of a comparison reads the column the renderer writes.
func TestProjectTableCreations_StatesNullabilityWithAnExcludedFacet(t *testing.T) {
	c := qt.New(t)
	facets := must.Must(must.Must(schemaext.NewFacets(&chschema.DesiredTable{})).WithTargetScope(chschema.TableKind, "other"))
	declaration := schemacapture.TableDeclaration{
		Table: schemamodel.Table{
			Name: "events", PrimaryKey: []string{"id", "d"},
			Facets: must.Must(facets.ForTarget(must.Must(schemaext.NewTargetSelection("clickhouse")))),
		},
		Fields: []schemamodel.Field{
			{Name: "id", Type: "Int32", Primary: true},
			{Name: "d", Type: "Date", Nullable: true, Primary: true},
			{Name: "n", Type: "Int32", Nullable: true},
		},
	}
	subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).TableParts("", "events")
	creation := schemaprojection.TableCreationRequest{Target: "clickhouse", Identifiers: identifier.ForDialect("clickhouse"),
		Tables: []schemaprojection.TableCreationInput{{Subject: subject, Declaration: declaration}}}
	preparation := schemapreparation.Request{Target: "clickhouse", Tables: []schemapreparation.Table{{
		Subject: subject, Desired: declaration, CurrentKnowledge: schemaext.Knowledge{State: schemaext.Absent},
	}}}

	projected, err := (chprepare.Service{}).ProjectTableCreations(t.Context(), creation)
	c.Assert(err, qt.IsNil)
	projected, err = schemaprojection.AcceptTableCreations(creation, projected)
	c.Assert(err, qt.IsNil)
	prepared, err := (chprepare.Service{}).PrepareTables(t.Context(), preparation)
	c.Assert(err, qt.IsNil)

	c.Assert(projected.Tables[0].Facets, qt.HasLen, 0)
	c.Assert(projected.Tables[0].ColumnNullability, qt.DeepEquals, map[string]bool{"d": false})
	c.Assert(prepared.Tables[0].ColumnNullability, qt.DeepEquals, map[string]bool{"d": false})
}

// tupleKeyDeclaration sorts a table by an element of the Tuple column t, named
// or given by its position.
func tupleKeyDeclaration(element string) schemacapture.TableDeclaration {
	declaration := keyNullabilityDeclaration("")
	declaration.Table.Facets = must.Must(schemaext.NewFacets(&chschema.DesiredTable{
		Engine:  chschema.Setting{State: chschema.Explicit, Value: "MergeTree"},
		OrderBy: chschema.Setting{State: chschema.Explicit, Value: "(id, " + element + ")"},
	}))
	declaration.Fields = append(declaration.Fields, schemamodel.Field{Name: "t", Type: "Tuple(x String)"})
	return declaration
}

// The server marks no column for a key over a Tuple element given by its name.
// Both sides of a comparison say so: the declared one and the one a file stands
// for, or a file would differ from itself.
func TestKeyOverATupleElement(t *testing.T) {
	for _, test := range []struct {
		name, element string
		inKey         bool
		columns       []string
	}{
		{name: "by its name", element: "t.x", columns: []string{"id"}},
		{name: "by its position", element: "t.1", inKey: true, columns: []string{"id", "t"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).TableParts("", "events")
			declaration := tupleKeyDeclaration(test.element)

			prepared, err := (chprepare.Service{}).PrepareTables(t.Context(), schemapreparation.Request{Target: "clickhouse", Tables: []schemapreparation.Table{{
				Subject: subject, Desired: declaration, CurrentKnowledge: schemaext.Knowledge{State: schemaext.Absent},
			}}})
			c.Assert(err, qt.IsNil)
			created, err := (chprepare.Service{}).ProjectTableCreations(t.Context(), schemaprojection.TableCreationRequest{
				Target: "clickhouse", Identifiers: identifier.ForDialect("clickhouse"),
				Tables: []schemaprojection.TableCreationInput{{Subject: subject, Declaration: declaration}},
			})
			c.Assert(err, qt.IsNil)

			fields := prepared.Tables[0].Desired.Fields
			c.Assert(fields[len(fields)-1].Name, qt.Equals, "t")
			c.Assert(fields[len(fields)-1].Primary, qt.Equals, test.inKey)
			c.Assert(created.Tables[0].ColumnPrimaryKeys, qt.DeepEquals, test.columns)
		})
	}
}
