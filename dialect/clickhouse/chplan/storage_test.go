package chplan_test

import (
	"cmp"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chplan"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
)

const commonOwner = "example.org/common"

var builder = objectidentity.NewBuilder(identifier.ForDialect("clickhouse"))

// storageFixture is a table with columns a, b and u, sorted by (a, u) with the
// primary key a, whose declaration changes the storage to after. settings is
// the table's settings before and after, index_granularity = 8192 when empty.
type storageFixture struct {
	after    func(*chschema.DesiredTable)
	columns  []*ast.ColumnNode
	dropped  []string
	settings string
}

func (f storageFixture) request() featureplan.Request {
	subject := builder.Table("events")
	before := &chschema.ObservedTable{Engine: "MergeTree", OrderBy: "a, u", PrimaryKey: "a", Settings: cmp.Or(f.settings, "index_granularity = 8192")}
	after := before.Desired()
	f.after(after)
	runtime := must.Must(builtin.New())
	models := runtime.Codecs().Definitions()
	model := models[slices.IndexFunc(models, func(v schemaext.CodecIdentity) bool {
		return v.Kind == chschema.TableKind && v.Representation == schemaext.Observed
	})]
	coverage := must.Must(schemaext.NewCoverage(schemaext.Observed, []schemaext.KindCoverage{{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}}, nil))
	table := featureplan.Table{Subject: subject, Action: featureplan.AlterTable}
	table.Current.Table = catalog.Table{Name: "events", Facets: must.Must(schemaext.NewFacets(before)), Columns: []catalog.Column{
		{Name: "a", DataType: "Int32"}, {Name: "b", DataType: "Int32"}, {Name: "u", DataType: "UInt64"},
	}}
	table.Current.FeatureCoverage = coverage
	table.Desired.Table = schemamodel.Table{Name: "events", StructName: "Event", Facets: must.Must(schemaext.NewFacets(after))}
	for _, name := range slices.DeleteFunc([]string{"a", "b", "u"}, func(name string) bool { return slices.Contains(f.dropped, name) }) {
		table.Desired.Fields = append(table.Desired.Fields, schemamodel.Field{StructName: "Event", Name: name, Type: "Int32"})
	}
	request := featureplan.Request{
		Target: "clickhouse", Identifiers: identifier.ForDialect("clickhouse"), Tables: []featureplan.Table{table}, ParentKinds: []schemaext.Kind{chschema.TableKind},
		Changes: []schemaext.ChangeRecord{{Subject: subject, Value: &chdiff.Table{Before: before, After: after}}},
	}
	for _, column := range f.columns {
		request.Tables[0].Desired.Fields = append(request.Tables[0].Desired.Fields, schemamodel.Field{StructName: "Event", Name: column.Name, Type: column.Type})
		request.CommonSteps = append(request.CommonSteps, featureplan.CommonStep{
			ID: plangraph.StepID{Owner: commonOwner, Name: "add-" + column.Name}, Parent: subject, AddedColumn: column,
			Effects: []plangraph.Effect{{Subject: subject, Action: plangraph.Read}, {Subject: builder.Column("events", column.Name), Action: plangraph.Create}},
		})
	}
	for _, name := range f.dropped {
		request.CommonSteps = append(request.CommonSteps, featureplan.CommonStep{
			ID: plangraph.StepID{Owner: commonOwner, Name: "drop-" + name}, Parent: subject,
			Effects: []plangraph.Effect{{Subject: subject, Action: plangraph.Read}, {Subject: builder.Column("events", name), Action: plangraph.Drop}},
		})
	}
	return request
}

// commonContribution is the host's side of the request, its steps in order.
func commonContribution(request featureplan.Request) plangraph.Contribution[featureplan.Operation] {
	common := plangraph.Contribution[featureplan.Operation]{Owner: commonOwner}
	for _, step := range request.CommonSteps {
		common.Steps = append(common.Steps, plangraph.Step[featureplan.Operation]{ID: step.ID, Effects: step.Effects})
	}
	for i := 1; i < len(request.CommonSteps); i++ {
		common.Dependencies = append(common.Dependencies, plangraph.Dependency{Before: request.CommonSteps[i-1].ID, After: request.CommonSteps[i].ID})
	}
	return common
}

func stepNames(steps []plangraph.Step[featureplan.Operation]) []string {
	names := make([]string, len(steps))
	for i, step := range steps {
		names[i] = step.ID.Name
	}
	return names
}

// A sorting key that gains a column takes over every column addition of the
// table, so the columns and the key change in one ALTER TABLE, and a column the
// new key does not use keeps its default.
func TestStoragePlanAddsKeyColumnsWithTheNewSortingKey(t *testing.T) {
	c := qt.New(t)
	request := storageFixture{
		after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" },
		columns: []*ast.ColumnNode{
			{Name: "k", Type: "Int32", Comment: "key"},
			{Name: "note", Type: "String", Nullable: true, Default: &ast.DefaultValue{Value: "n", ValueSet: true}},
		},
	}.request()
	result, err := must.Must(builtin.New()).PlanFeatures(t.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Err(request), qt.IsNil)
	c.Assert(result.Contributions, qt.HasLen, 1)
	step := result.Contributions[0].Steps[0]
	c.Assert(result.Rewrites, qt.DeepEquals, []plangraph.Rewrite{{Sources: []plangraph.StepID{request.CommonSteps[0].ID, request.CommonSteps[1].ID}, Replacement: step.ID}})
	op := step.Payload.Payload.(*chast.AlterStorage)
	c.Assert(op.Columns, qt.DeepEquals, []chast.Column{
		{Name: "k", Type: "Int32", Comment: "key"},
		{Name: "note", Type: "Nullable(String)", Value: "DEFAULT", Expression: "'n'"},
	})
	c.Assert(result.Changes[0].Strategy, qt.Contains, "added in the ALTER TABLE that changes the sorting key")
	plan, err := plangraph.ScheduleRewritten(t.Context(), commonContribution(request), result.Rewrites, result.Contributions...)
	c.Assert(err, qt.IsNil)
	c.Assert(stepNames(plan.Steps), qt.DeepEquals, []string{step.ID.Name})
}

// A nullable column the new sorting key reads inside an expression whose
// result is not Nullable, or holds on its own on a table that turns
// allow_nullable_key on, is added Nullable in the ALTER TABLE that changes the
// key. Measured on 26.3, the server accepts both.
func TestStoragePlanAddsANullableColumnTheNewKeyAccepts(t *testing.T) {
	for _, test := range []struct {
		name     string
		orderBy  string
		settings string
	}{
		{name: "inside ifNull", orderBy: "a, u, ifNull(k, 0)"},
		{name: "inside ifNull under arithmetic", orderBy: "a, u, ifNull(k, 0) + 1"},
		{name: "inside coalesce", orderBy: "a, u, coalesce(k, 0)"},
		{name: "inside isNull", orderBy: "a, u, isNull(k)"},
		{name: "tested with IS NOT NULL", orderBy: "a, u, k IS NOT NULL"},
		{name: "in the condition of if", orderBy: "a, u, if(k > 0, 1, 0)"},
		{name: "in a CASE condition", orderBy: "a, u, CASE WHEN k > 0 THEN 1 ELSE 0 END"},
		{name: "under a cast to a type that is not Nullable", orderBy: "a, u, k::Int64"},
		{name: "in a NULL-safe comparison", orderBy: "a, u, k <=> 1"},
		{name: "on its own with allow_nullable_key", orderBy: "a, u, k", settings: "allow_nullable_key = 1, index_granularity = 8192"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := storageFixture{
				after:    func(v *chschema.DesiredTable) { v.OrderBy.Value = test.orderBy },
				columns:  []*ast.ColumnNode{{Name: "k", Type: "Int32", Nullable: true}},
				settings: test.settings,
			}.request()

			result, err := must.Must(builtin.New()).PlanFeatures(t.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Err(request), qt.IsNil)
			c.Assert(result.Contributions, qt.HasLen, 1)
			op := result.Contributions[0].Steps[0].Payload.Payload.(*chast.AlterStorage)
			c.Assert(op.Columns, qt.DeepEquals, []chast.Column{{Name: "k", Type: "Nullable(Int32)"}})
		})
	}
}

// A key expression removed from the end of the sorting key is removed before
// the column it used is dropped.
func TestStoragePlanDropsATrailingKeyColumnAfterTheKey(t *testing.T) {
	c := qt.New(t)
	request := storageFixture{after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a" }, dropped: []string{"u"}}.request()
	result, err := must.Must(builtin.New()).PlanFeatures(t.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Err(request), qt.IsNil)
	c.Assert(result.Rewrites, qt.HasLen, 0)
	plan, err := plangraph.ScheduleRewritten(t.Context(), commonContribution(request), result.Rewrites, result.Contributions...)
	c.Assert(err, qt.IsNil)
	c.Assert(stepNames(plan.Steps), qt.DeepEquals, []string{"table-storage/0", "drop-u"})
}

func TestStoragePlanRefusesWhatClickHouseCannotChangeInPlace(t *testing.T) {
	for _, test := range []struct {
		name    string
		fixture storageFixture
		code    schemavalidation.Code
		want    string
	}{
		{name: "engine", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.Engine.Value = "ReplacingMergeTree" }},
			code: schemavalidation.UnsupportedFeature, want: "no ALTER TABLE that changes a table's ENGINE"},
		{name: "partition", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.PartitionBy.Value = "b" }},
			code: schemavalidation.UnsupportedFeature, want: "no ALTER TABLE that changes a table's PARTITION BY"},
		{name: "primary key", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.PrimaryKey.Value = "a, u" }},
			code: schemavalidation.UnsupportedFeature, want: "no ALTER TABLE that changes a table's PRIMARY KEY"},
		{name: "existing column joins the key", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, b" }},
			code: schemavalidation.UnsupportedFeature, want: `column "b" is already in the table`},
		{name: "key reordered", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "u, a" }},
			code: schemavalidation.UnsupportedFeature, want: "u is already in the key"},
		{name: "primary key no longer a prefix", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "k, a, u" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Int32"}},
		}, code: schemavalidation.UnsupportedFeature, want: "a prefix of the sorting key"},
		{name: "nullable key column", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Int32", Nullable: true}},
		}, code: schemavalidation.UnsupportedFeature, want: "must be NOT NULL"},
		{name: "nullable column under a function", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, toYYYYMM(k)" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Date", Nullable: true}},
		}, code: schemavalidation.UnsupportedFeature, want: "must be NOT NULL"},
		{name: "nullable column under arithmetic", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k + 1" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Int32", Nullable: true}},
		}, code: schemavalidation.UnsupportedFeature, want: "must be NOT NULL"},
		{name: "nullable column in a tuple element", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, (k, 1)" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Int32", Nullable: true}},
		}, code: schemavalidation.UnsupportedFeature, want: "must be NOT NULL"},
		{name: "new element that introduces NULL", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, nullIf(k, 0)" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Int32"}},
		}, code: schemavalidation.UnsupportedFeature, want: "the new sorting key reads nullIf, which makes a key element Nullable"},
		{name: "new element of an array that holds NULL", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k[1]" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Array(Nullable(Int32))", TypeRawSQL: true}},
		}, code: schemavalidation.UnsupportedFeature, want: "the new sorting key holds k[1], whose value holds NULL inside it"},
		{name: "raw Nullable key column", fixture: storageFixture{
			after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Nullable(Int32)", TypeRawSQL: true}},
		}, code: schemavalidation.UnsupportedFeature, want: "must be NOT NULL"},
		{name: "raw LowCardinality(Nullable) key column", fixture: storageFixture{
			after:   func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" },
			columns: []*ast.ColumnNode{{Name: "k", Type: "LowCardinality(Nullable(String))", TypeRawSQL: true}},
		}, code: schemavalidation.UnsupportedFeature, want: "must be NOT NULL"},
		{name: "key column with a default", fixture: storageFixture{
			after:   func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" },
			columns: []*ast.ColumnNode{{Name: "k", Type: "Int32", Default: &ast.DefaultValue{Value: "1", ValueSet: true}}},
		}, code: schemavalidation.UnsupportedFeature, want: "refuses a DEFAULT value"},
		{name: "computed key column", fixture: storageFixture{
			after:   func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" },
			columns: []*ast.ColumnNode{{Name: "k", Type: "Int32", GeneratedExpression: "a + 1", GeneratedKind: "ALIAS"}},
		}, code: schemavalidation.UnsupportedFeature, want: "refuses a ALIAS value"},
		{name: "sampling key outside the primary key", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.SampleBy.Value = "u" }},
			code: schemavalidation.UnsupportedFeature, want: "sampling key u to be an expression of the primary key a"},
		{name: "fixed setting", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.Settings.Value = "index_granularity = 4096" }},
			code: schemavalidation.UnsupportedFeature, want: "fixes table setting index_granularity"},
		{name: "repeated setting", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.Settings.Value = "a = 1, a = 2" }},
			code: schemavalidation.InvalidSchema, want: "names a twice"},
		{name: "key column dropped", fixture: storageFixture{after: func(v *chschema.DesiredTable) { v.TTL.Value = "toDateTime(a)" }, dropped: []string{"u"}},
			code: schemavalidation.UnsupportedFeature, want: `column "u" is used by the table's storage clauses after the change`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := test.fixture.request()
			result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.ValidateOutcome(request), qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 1)
			c.Assert(result.Diagnostics[0].Problem.Code, qt.Equals, test.code)
			c.Assert(result.Diagnostics[0].Problem.Message, qt.Contains, test.want)
			c.Assert(result.Contributions, qt.HasLen, 0)
			c.Assert(result.Rewrites, qt.HasLen, 0)
		})
	}
}

// A non-MergeTree engine has no MODIFY SETTING, MODIFY ORDER BY or MODIFY
// SAMPLE BY: measured on 26.9, `ALTER TABLE ... MODIFY SETTING` on a Log table
// answers `Alter of type 'MODIFY_SETTING' is not supported by storage Log`.
func TestStoragePlanRefusesChangesOutsideMergeTree(t *testing.T) {
	c := qt.New(t)
	request := storageFixture{after: func(v *chschema.DesiredTable) { v.Settings.Value = "flush_interval_milliseconds = 10" }}.request()
	change := request.Changes[0].Value.(*chdiff.Table)
	change.Before.Engine, change.After.Engine.Value = "Log", "Log"
	request.Tables[0].Current.Table.Facets = must.Must(schemaext.NewFacets(change.Before))
	request.Tables[0].Desired.Table.Facets = must.Must(schemaext.NewFacets(change.After))
	result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Diagnostics[0].Problem.Message, qt.Contains, "changing a table's SETTINGS in place requires a MergeTree engine")
}

// A column addition that does not carry its definition cannot be taken over,
// and the plan says which column it lacks.
func TestStoragePlanRefusesAnAdditionWithoutItsDefinition(t *testing.T) {
	c := qt.New(t)
	request := storageFixture{after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" }, columns: []*ast.ColumnNode{{Name: "k", Type: "Int32"}}}.request()
	request.CommonSteps[0].AddedColumn = nil
	result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Diagnostics[0].Problem.Code, qt.Equals, schemavalidation.InvalidSchema)
	c.Assert(result.Diagnostics[0].Problem.Message, qt.Contains, `adds column "k" without its definition`)
}

// alterColumn is a host step that alters column name of the fixture's table,
// marked as changing only its comment or default where metadataOnly is set.
func alterColumn(name string, metadataOnly bool) featureplan.CommonStep {
	subject := builder.Table("events")
	return featureplan.CommonStep{
		ID: plangraph.StepID{Owner: commonOwner, Name: "alter-" + name}, Parent: subject, ColumnMetadataOnly: metadataOnly,
		Effects: []plangraph.Effect{{Subject: subject, Action: plangraph.Read}, {Subject: builder.Column("events", name), Action: plangraph.Alter}},
	}
}

// unchangedStorage is the fixture's table with its storage clauses unchanged
// and step on top of its column additions.
func unchangedStorage(step featureplan.CommonStep) featureplan.Request {
	request := storageFixture{after: func(*chschema.DesiredTable) {}}.request()
	request.Changes = nil
	request.CommonSteps = append(request.CommonSteps, step)
	return request
}

// ClickHouse changes the comment or the default of a column its storage
// clauses read in place: measured on 26.3, `MODIFY COLUMN d Date DEFAULT ...`,
// `MODIFY COLUMN d REMOVE DEFAULT` and `COMMENT COLUMN d '...'` run on a
// column of the sorting key, the partition key, the sampling key and the TTL.
// A step the host marks as such a change passes the storage owner, alone and
// beside a change of the sorting key.
func TestStoragePlanLetsAColumnMetadataChangePass(t *testing.T) {
	t.Run("column of the retained sorting key", func(t *testing.T) {
		c := qt.New(t)
		request := unchangedStorage(alterColumn("a", true))

		result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)

		c.Assert(err, qt.IsNil)
		c.Assert(result.Diagnostics, qt.HasLen, 0)
	})
	for _, column := range []string{"a", "u"} {
		t.Run("column of a sorting key that drops u: "+column, func(t *testing.T) {
			c := qt.New(t)
			request := storageFixture{after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a" }}.request()
			request.CommonSteps = append(request.CommonSteps, alterColumn(column, true))

			result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
		})
	}
}

// The same steps without the mark may change the column's type, which
// ClickHouse refuses on a column its storage clauses read: measured on 26.3,
// `MODIFY COLUMN p Int64` on a partition key column answers Code 524.
func TestStoragePlanRefusesAColumnChangeTheStorageReads(t *testing.T) {
	t.Run("column of the retained sorting key", func(t *testing.T) {
		c := qt.New(t)
		request := unchangedStorage(alterColumn("a", false))

		result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)

		c.Assert(err, qt.IsNil)
		c.Assert(result.Diagnostics, qt.HasLen, 1)
		c.Assert(result.Diagnostics[0].Problem.Message, qt.Contains, `column "a" is used by ClickHouse storage; its removal or modification requires a storage rewrite`)
	})
	t.Run("column the new sorting key keeps", func(t *testing.T) {
		c := qt.New(t)
		request := storageFixture{after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a" }}.request()
		request.CommonSteps = append(request.CommonSteps, alterColumn("a", false))

		result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)

		c.Assert(err, qt.IsNil)
		c.Assert(result.Diagnostics, qt.HasLen, 1)
		c.Assert(result.Diagnostics[0].Problem.Message, qt.Contains, `column "a" is used by the table's storage clauses after the change; its alter cannot be scheduled`)
	})
}

// nullableKeyFixture is the fixture's table with u Nullable(UInt64), which
// its sorting key (a, u) holds, while the table turns allow_nullable_key on.
func nullableKeyFixture(after func(*chschema.DesiredTable)) featureplan.Request {
	request := storageFixture{after: after, settings: "allow_nullable_key = 1"}.request()
	columns := request.Tables[0].Current.Table.Columns
	u := &columns[slices.IndexFunc(columns, func(column catalog.Column) bool { return column.Name == "u" })]
	u.DataType, u.IsNullable = "Nullable(UInt64)", "YES"
	return request
}

// ClickHouse runs `MODIFY SETTING allow_nullable_key = 0` on a table whose
// key holds a Nullable element (measured on 26.3) and refuses the same table
// at CREATE TABLE, so the plan refuses a declaration that turns the setting
// off under such a key.
func TestStoragePlanRefusesTurningAllowNullableKeyOffUnderANullableKey(t *testing.T) {
	c := qt.New(t)
	request := nullableKeyFixture(func(v *chschema.DesiredTable) { v.Settings.Value = "merge_with_ttl_timeout = 100" })

	result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Diagnostics, qt.HasLen, 1)
	c.Assert(result.Diagnostics[0].Problem.Message, qt.Contains,
		"the sorting key holds an element that can be NULL, which ClickHouse accepts only while allow_nullable_key is on; keep allow_nullable_key = 1 in the table's SETTINGS")
}

// The setting may go off once nothing in the kept key can be NULL, and may
// stay on beside another settings change.
func TestStoragePlanTurnsAllowNullableKeyOffWhereTheKeyHoldsNoNull(t *testing.T) {
	for _, test := range []struct {
		name  string
		after func(*chschema.DesiredTable)
	}{
		{name: "the new key drops the Nullable column", after: func(v *chschema.DesiredTable) {
			v.OrderBy.Value, v.Settings.Value = "a", "merge_with_ttl_timeout = 100"
		}},
		{name: "the setting stays on", after: func(v *chschema.DesiredTable) {
			v.Settings.Value = "allow_nullable_key = 1, merge_with_ttl_timeout = 100"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := nullableKeyFixture(test.after)

			result, err := (chplan.Service{}).PlanFeatures(t.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
		})
	}
}
