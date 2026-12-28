package concurrentindex_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/concurrentindex"
)

// desiredWithConcurrentIndex is one table and one index on it, with the
// declaration's answer under the caller's control.
func desiredWithConcurrentIndex(concurrently bool) *schemamodel.Database {
	return &schemamodel.Database{
		Tables:  []schemamodel.Table{{StructName: "Widget", Name: "widget"}},
		Indexes: []schemamodel.Index{{StructName: "Widget", Name: "idx_widget_a", Fields: []string{"a"}, Concurrently: concurrently}},
	}
}

// diffAddingIndex is the comparison that adds the index above.
func diffAddingIndex() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		IndexesAdded: difftypes.IndexChanges{{Index: schemamodel.Index{StructName: "Widget", Name: "idx_widget_a", Fields: []string{"a"}}, TableName: "widget"}},
	}
}

func postgresInfo() catalog.ServerInfo {
	return catalog.ServerInfo{Dialect: "postgres", Capabilities: capability.ForDialect("postgres")}
}

// TestDeclaredRefs_HonorsTheDeclaration is the reproduction from
// stokaro/ptah#2019, at the layer that decides it.
func TestDeclaredRefs_HonorsTheDeclaration(t *testing.T) {
	c := qt.New(t)

	refs := concurrentindex.DeclaredRefs(diffAddingIndex(), desiredWithConcurrentIndex(true), nil, postgresInfo())

	c.Assert(refs, qt.DeepEquals, []difftypes.IndexRef{{Name: "idx_widget_a", TableName: "widget"}})
}

// TestDeclaredRefs_LeavesAnUndeclaredIndexAlone is the control for the test
// above: without it, a function returning every addition would pass it.
func TestDeclaredRefs_LeavesAnUndeclaredIndexAlone(t *testing.T) {
	c := qt.New(t)

	refs := concurrentindex.DeclaredRefs(diffAddingIndex(), desiredWithConcurrentIndex(false), nil, postgresInfo())

	c.Assert(refs, qt.HasLen, 0)
}

// TestDeclaredRefs_GatesOnTargetAndCapability pins the two gates the
// generator's tests already proved it needs. A target that cannot run the
// statement must get the plain build rather than one its server refuses.
func TestDeclaredRefs_GatesOnTargetAndCapability(t *testing.T) {
	tests := []struct {
		name string
		info catalog.ServerInfo
		want int
	}{
		{
			name: "postgres with the capability",
			info: postgresInfo(),
			want: 1,
		},
		{
			name: "outside the PostgreSQL family",
			info: catalog.ServerInfo{Dialect: "mysql", Capabilities: capability.ForDialect("mysql")},
			want: 0,
		},
		{
			// The nil set answers false for every key. A caller that resolves
			// no capabilities must not be handed a statement on that silence.
			name: "no capabilities established",
			info: catalog.ServerInfo{Dialect: "postgres"},
			want: 0,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			refs := concurrentindex.DeclaredRefs(diffAddingIndex(), desiredWithConcurrentIndex(true), nil, test.info)

			c.Assert(refs, qt.HasLen, test.want)
		})
	}
}

// TestDeclaredRefs_ExcludesAPartitionedParent records why the decision cannot
// live in the planner: whether a table is a partitioned parent is a CATALOG
// fact, and PostgreSQL supports no concurrent index form for relkind 'p'.
//
// It is excluded rather than refused, because refusing would leave a project
// with a partitioned table unable to plan an index change at all.
func TestDeclaredRefs_ExcludesAPartitionedParent(t *testing.T) {
	tests := []struct {
		name        string
		partitioned bool
		want        int
	}{
		{name: "an ordinary table takes the declaration", partitioned: false, want: 1},
		{name: "a partitioned parent does not", partitioned: true, want: 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			currentCatalog := &catalog.Database{
				Tables: []catalog.Table{{Name: "widget", Partitioned: test.partitioned}},
			}

			refs := concurrentindex.DeclaredRefs(diffAddingIndex(), desiredWithConcurrentIndex(true), currentCatalog, postgresInfo())

			c.Assert(refs, qt.HasLen, test.want)
		})
	}
}

// TestDeclaredRefs_DoesNotApplyThePopulatedTableFilter separates a declaration
// from the generator's heuristic.
//
// The heuristic builds concurrently only for a table that already holds rows,
// because it is GUESSING what the operator would have wanted. A declaration is
// not guessing, so an index declared concurrent on an empty table is still
// built concurrently.
func TestDeclaredRefs_DoesNotApplyThePopulatedTableFilter(t *testing.T) {
	c := qt.New(t)
	empty := &catalog.Database{
		Tables: []catalog.Table{{Name: "widget", EstimatedRows: 0}},
	}

	refs := concurrentindex.DeclaredRefs(diffAddingIndex(), desiredWithConcurrentIndex(true), empty, postgresInfo())

	c.Assert(refs, qt.HasLen, 1)
}

func TestMergeRefs_IsAUnionKeepingFirstOrder(t *testing.T) {
	c := qt.New(t)
	a := difftypes.IndexRef{Name: "a", TableName: "t"}
	b := difftypes.IndexRef{Name: "b", TableName: "t"}

	c.Assert(concurrentindex.MergeRefs([]difftypes.IndexRef{a}, []difftypes.IndexRef{b, a}), qt.DeepEquals,
		[]difftypes.IndexRef{a, b})
}

func TestDeclaredRefs_NewPartitionedParent(t *testing.T) {
	c := qt.New(t)
	desired := desiredWithConcurrentIndex(true)
	partition, err := desired.Tables[0].Facets.With(&pgtable.DesiredPartition{Type: "LIST", Parts: []pgtable.PartitionPart{{Name: "a"}}})
	c.Assert(err, qt.IsNil)
	desired.Tables[0].Facets = partition
	c.Assert(concurrentindex.DeclaredRefs(diffAddingIndex(), desired, nil, postgresInfo()), qt.HasLen, 0)
}

func TestDeclaredRefs_ParentOnSearchPath(t *testing.T) {
	for _, test := range []struct {
		schema string
		want   int
	}{{"app", 0}, {"other", 1}} {
		t.Run(test.schema, func(t *testing.T) {
			c := qt.New(t)
			desired := desiredWithConcurrentIndex(true)
			desired.Tables[0].Schema = test.schema
			current := &catalog.Database{Tables: []catalog.Table{{Name: "widget", Partitioned: true}}}
			diff := diffAddingIndex()
			semantics := identifier.ForDialect("postgres")
			semantics.DefaultSchema = "app"
			diff.IdentifierSemantics = &semantics
			diff.IndexesAdded[0].TableName = test.schema + ".widget"
			c.Assert(concurrentindex.DeclaredRefs(diff, desired, current, postgresInfo()), qt.HasLen, test.want)
		})
	}
}

func TestPolicy_RefusesPartitionedParents(t *testing.T) {
	current := &catalog.Database{Tables: []catalog.Table{{Name: "widget", Partitioned: true}}}
	diff := diffAddingIndex()
	drop := &difftypes.SchemaDiff{IndexesRemoved: diff.IndexAdditions()}
	for _, test := range []struct {
		name string
		diff *difftypes.SchemaDiff
		want string
	}{
		{"create", diff, "CREATE INDEX CONCURRENTLY requested by diff.concurrent_index.create"},
		{"drop", drop, "DROP INDEX CONCURRENTLY requested by diff.concurrent_index.drop"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := (concurrentindex.Policy{Create: true, Drop: true}).Resolve(test.diff, nil, current, "postgres")
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, test.want)
			c.Assert(err.Error(), qt.Contains, `"idx_widget_a" on "widget"`)
		})
	}
}

func TestPolicy_KeepsIndexWithRemovedTableOrColumn(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{Indexes: []catalog.Index{
		{Name: "t_a", TableName: "t", Columns: []string{"a"}},
		{Name: "t_b", TableName: "t", Columns: []string{"b"}},
		{Name: "o_a", TableName: "o", Columns: []string{"a"}},
	}}
	diff := &difftypes.SchemaDiff{
		IndexesRemoved: []difftypes.IndexRef{{TableName: "t", Name: "t_a"}, {TableName: "t", Name: "t_b"}, {TableName: "o", Name: "o_a"}},
		TablesRemoved:  difftypes.TableRemovals{{Name: "o"}},
		TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsRemoved: difftypes.ColumnChanges{{Name: "b"}}}},
	}
	drops, err := (concurrentindex.Policy{Drop: true}).Resolve(diff, nil, current, "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(drops, qt.DeepEquals, []difftypes.IndexRef{{TableName: "t", Name: "t_a"}})
}
