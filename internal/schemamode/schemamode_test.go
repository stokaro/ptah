package schemamode_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/selectext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/projectpolicy"
	"ptah.run/internal/schemamode"
)

// rolesAlone is what a block that sets objects = false and roles = true, and
// nothing else, leaves undecided.
func rolesAlone() []projectpolicy.SchemaModeSetting {
	set := func(value bool) projectconfig.ConfigBool { return projectconfig.ConfigBool{Value: value, Set: true} }
	return atlasschema.UndecidedSchemaObjects(projectconfig.SchemaModeConfig{Roles: set(true), Objects: set(false)})
}

// tablesDecided is rolesAlone of a block that also says something about tables.
func tablesDecided() []projectpolicy.SchemaModeSetting {
	set := func(value bool) projectconfig.ConfigBool { return projectconfig.ConfigBool{Value: value, Set: true} }
	return atlasschema.UndecidedSchemaObjects(projectconfig.SchemaModeConfig{Roles: set(true), Objects: set(false), Tables: set(true)})
}

// droppedDomain is the removal of the domain public.zip.
func droppedDomain() schemaext.ChangeRecord {
	return schemaext.ChangeRecord{
		Subject: pgtype.Ref(pgtype.DomainKind, "public", "zip"),
		Value:   &pgtype.DomainChange{Before: &pgtype.ObservedDomain{BaseType: "text"}},
	}
}

// everyDrop drops one object of each kind a schema holds, and a role, which no
// undecided setting names.
func everyDrop() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		SchemasRemoved:           []string{"billing"},
		TablesRemoved:            difftypes.TableRemovals{{Name: "billing.keep"}},
		ViewsRemoved:             difftypes.ViewChanges{{Name: "billing.v"}},
		MaterializedViewsRemoved: difftypes.MaterializedViewChanges{{Name: "billing.mv"}},
		TriggersRemoved:          []difftypes.TriggerRef{{TriggerName: "tr", TableName: "billing.keep"}},
		FunctionsRemoved:         difftypes.FunctionChanges{{Function: schemamodel.Function{Name: "billing.f"}}},
		ProceduresRemoved:        difftypes.FunctionChanges{{Function: schemamodel.Function{Name: "billing.p"}}},
		EnumsRemoved:             difftypes.EnumChanges{{Name: "billing.mood"}},
		FeatureChanges:           []schemaext.ChangeRecord{droppedDomain()},
		RolesRemoved:             difftypes.RoleChanges{{Name: "old"}},
	}
}

// rolesOnly is the desired state of an env that manages roles: a role, a grant
// of it, and the schema block it is written in.
func rolesOnly() *schemamodel.Database {
	return &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "public"}},
		Roles:   []schemamodel.Role{{Name: "app"}},
		Grants:  []schemamodel.Grant{{Role: "app", Privileges: []string{"USAGE"}, OnSchema: "public"}},
	}
}

// TestRefuseDrops_FailurePath refuses a plan of a roles-only env that drops
// what a schema holds, and names the object, the setting that leaves it alone
// and the setting that states the drop.
func TestRefuseDrops_FailurePath(t *testing.T) {
	const advice = ", and the desired schema declares no object a schema holds. " +
		"The mode block sets objects = false and roles = true and says nothing about these objects. " +
		"To leave them alone, set schemas = false in the block. To drop them, set "
	tests := []struct {
		name      string
		undecided []projectpolicy.SchemaModeSetting
		diff      *difftypes.SchemaDiff
		want      string
	}{
		{name: "a schema", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{SchemasRemoved: []string{"billing"}}, want: "schema billing" + advice + "schemas = true"},
		{name: "a table", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{TablesRemoved: everyDrop().TablesRemoved}, want: "table billing.keep" + advice + "tables = true"},
		{name: "a view", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{ViewsRemoved: everyDrop().ViewsRemoved}, want: "view billing.v" + advice + "views = true"},
		{name: "a materialized view", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{MaterializedViewsRemoved: everyDrop().MaterializedViewsRemoved}, want: "materialized view billing.mv" + advice + "views = true"},
		{name: "a trigger", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{TriggersRemoved: everyDrop().TriggersRemoved}, want: "trigger billing.keep.tr" + advice + "triggers = true"},
		{name: "a function", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{FunctionsRemoved: everyDrop().FunctionsRemoved}, want: "function billing.f" + advice + "funcs = true"},
		{name: "a procedure", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{ProceduresRemoved: everyDrop().ProceduresRemoved}, want: "function billing.p" + advice + "funcs = true"},
		{name: "an enum", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{EnumsRemoved: everyDrop().EnumsRemoved}, want: "enum billing.mood" + advice + "types = true"},
		{name: "a domain", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{FeatureChanges: everyDrop().FeatureChanges}, want: "domain public.zip" + advice + "types = true"},
		{
			name: "every kind", undecided: rolesAlone(), diff: everyDrop(),
			want: "schema billing, table billing.keep, view billing.v, materialized view billing.mv, trigger billing.keep.tr and 4 more" +
				advice + "schemas = true, tables = true, views = true, triggers = true, funcs = true, types = true",
		},
		{
			name: "the kinds a block with a setting for tables leaves", undecided: tablesDecided(),
			diff: &difftypes.SchemaDiff{TablesRemoved: everyDrop().TablesRemoved, ViewsRemoved: everyDrop().ViewsRemoved},
			want: "view billing.v" + advice + "views = true",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemamode.RefuseDrops(builtintest.Runtime(), test.undecided, test.diff, rolesOnly())

			c.Assert(err, qt.ErrorIs, schemamode.ErrUndecidedDrops)
			c.Assert(err.Error(), qt.Equals, "the schema mode leaves drops undecided: the plan drops "+test.want)
		})
	}
}

// TestRefuseDrops_HappyPath permits a plan the block decides about, one that
// drops nothing a schema holds, and one whose desired state declares an object
// a schema holds, which says what the env manages.
func TestRefuseDrops_HappyPath(t *testing.T) {
	declaring := func(declared schemamodel.Database) *schemamodel.Database { return &declared }
	tests := []struct {
		name      string
		undecided []projectpolicy.SchemaModeSetting
		diff      *difftypes.SchemaDiff
		desired   *schemamodel.Database
	}{
		{name: "nothing undecided", diff: everyDrop(), desired: rolesOnly()},
		{name: "a decided kind", undecided: tablesDecided(), diff: &difftypes.SchemaDiff{TablesRemoved: everyDrop().TablesRemoved}, desired: rolesOnly()},
		{name: "a dropped role", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{RolesRemoved: everyDrop().RolesRemoved}, desired: rolesOnly()},
		{name: "no comparison", undecided: rolesAlone(), desired: rolesOnly()},
		{name: "no change", undecided: rolesAlone(), diff: &difftypes.SchemaDiff{}, desired: rolesOnly()},
		{name: "a declared table", undecided: rolesAlone(), diff: everyDrop(), desired: declaring(schemamodel.Database{Tables: []schemamodel.Table{{Name: "t"}}})},
		{name: "a declared view", undecided: rolesAlone(), diff: everyDrop(), desired: declaring(schemamodel.Database{Views: []schemamodel.View{{Name: "v"}}})},
		{name: "a declared materialized view", undecided: rolesAlone(), diff: everyDrop(), desired: declaring(schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "mv"}}})},
		{name: "a declared trigger", undecided: rolesAlone(), diff: everyDrop(), desired: declaring(schemamodel.Database{Triggers: []schemamodel.Trigger{{Name: "tr", Table: "t"}}})},
		{name: "a declared function", undecided: rolesAlone(), diff: everyDrop(), desired: declaring(schemamodel.Database{Functions: []schemamodel.Function{{Name: "f"}}})},
		{name: "a declared enum", undecided: rolesAlone(), diff: everyDrop(), desired: declaring(schemamodel.Database{Enums: []schemamodel.Enum{{Name: "mood"}}})},
		{
			name: "a declared domain", undecided: rolesAlone(), diff: everyDrop(),
			desired: declaring(schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(schemaext.Object{
				Ref: droppedDomain().Subject, Value: &pgtype.DesiredDomain{BaseType: "text"},
			}))}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemamode.RefuseDrops(builtintest.Runtime(), test.undecided, test.diff, test.desired), qt.IsNil)
		})
	}
}

// TestRefuseDrops_NeedsARuntimeThatNamesTheKinds refuses to decide without the
// scope selections, which name the kind of an object an engine owns.
func TestRefuseDrops_NeedsARuntimeThatNamesTheKinds(t *testing.T) {
	c := qt.New(t)
	c.Assert(schemamode.RefuseDrops(nil, rolesAlone(), everyDrop(), rolesOnly()), qt.ErrorIs, selectext.ErrUnselected)
}

// cleaned is one object a cleanup drops of each kind a schema holds, spelled
// with the selector types that name it, and a sequence, which no undecided
// setting names.
func cleaned() []schemamode.CleanupObject {
	return []schemamode.CleanupObject{
		{Types: []string{"table"}, Name: "billing.keep"},
		{Types: []string{"function", "procedure"}, Name: "billing.p"},
		{Types: []string{"composite_type", "composite"}, Name: "billing.pair"},
		{Types: []string{"sequence"}, Name: "billing.sq"},
	}
}

// TestRefuseCleanup_FailurePath refuses a cleanup of a roles-only env that
// drops what a schema holds, and names the settings that state the drops.
func TestRefuseCleanup_FailurePath(t *testing.T) {
	const advice = ". The mode block sets objects = false and roles = true and says nothing about these objects. " +
		"To leave them alone, set schemas = false in the block. To drop them, set "
	tests := []struct {
		name      string
		undecided []projectpolicy.SchemaModeSetting
		want      string
	}{
		{name: "no setting for what a schema holds", undecided: rolesAlone(),
			want: "table billing.keep, function billing.p, composite type billing.pair" + advice + "tables = true, funcs = true, types = true"},
		{name: "a setting for tables", undecided: tablesDecided(),
			want: "function billing.p, composite type billing.pair" + advice + "funcs = true, types = true"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemamode.RefuseCleanup(test.undecided, cleaned())

			c.Assert(err, qt.ErrorIs, schemamode.ErrUndecidedDrops)
			c.Assert(err.Error(), qt.Equals, "the schema mode leaves drops undecided: the cleanup drops "+test.want)
		})
	}
}

// TestRefuseCleanup_HappyPath permits a cleanup the block decides about, and
// one that drops nothing a schema holds.
func TestRefuseCleanup_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		undecided []projectpolicy.SchemaModeSetting
		objects   []schemamode.CleanupObject
	}{
		{name: "nothing undecided", objects: cleaned()},
		{name: "a decided kind", undecided: tablesDecided(), objects: cleaned()[:1]},
		{name: "a kind no undecided setting names", undecided: rolesAlone(), objects: cleaned()[3:]},
		{name: "nothing to drop", undecided: rolesAlone()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemamode.RefuseCleanup(test.undecided, test.objects), qt.IsNil)
		})
	}
}
