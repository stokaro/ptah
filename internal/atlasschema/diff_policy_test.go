package atlasschema_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemacompare"
	"ptah.run/migration/diffpolicy"
)

// skipping is a diff policy that skips kinds and nothing else.
func skipping(kinds ...planext.ChangeKind) schemacompare.DiffPolicy {
	return schemacompare.DiffPolicy{SkipChangeKinds: kinds}
}

// everyKindRemoved is a diff holding one removal of each kind the policy can
// skip: a table, a column of a kept table, a standalone index and an enum.
func everyKindRemoved() *difftypes.SchemaDiff {
	diff := &difftypes.SchemaDiff{
		TablesRemoved:  difftypes.TableRemovals{{Name: "legacy"}},
		TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsRemoved: difftypes.ColumnChanges{{Name: "b"}}}},
		EnumsRemoved:   difftypes.EnumChanges{{Name: "status"}},
	}
	diff.SetIndexRemovals([]difftypes.IndexRef{{Name: "t_a", TableName: "t"}})
	return diff
}

// removals names what diff still removes, one entry per change, so a row can
// state the whole remaining plan as data.
func removals(diff *difftypes.SchemaDiff) []string {
	var names []string
	for _, name := range diff.TablesRemoved.Names() {
		names = append(names, "table "+name)
	}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsRemoved {
			names = append(names, "column "+table.TableName+"."+column.Name)
		}
	}
	for _, ref := range diff.IndexRemovals() {
		names = append(names, "index "+ref.TableName+"."+ref.Name)
	}
	for _, name := range diff.EnumsRemoved.Names() {
		names = append(names, "enum "+name)
	}
	return names
}

// TestApplyDiffPolicy_OmitsEveryKindThePolicyNames pins that each kind the
// project file can name reaches the filter. A policy that carried the table
// drop alone would leave the column, index and enum rows planning the drop the
// project asked to keep.
func TestApplyDiffPolicy_OmitsEveryKindThePolicyNames(t *testing.T) {
	tests := []struct {
		name        string
		kinds       []planext.ChangeKind
		wantOmitted []diffpolicy.SkippedChange
		wantLeft    []string
	}{
		{
			name:     "nothing skipped",
			wantLeft: []string{"table legacy", "column t.b", "index t.t_a", "enum status"},
		},
		{
			name:        "drop_table",
			kinds:       []planext.ChangeKind{planext.DropTable},
			wantOmitted: []diffpolicy.SkippedChange{{Kind: planext.DropTable, Object: "legacy"}},
			wantLeft:    []string{"column t.b", "index t.t_a", "enum status"},
		},
		{
			name:        "drop_column",
			kinds:       []planext.ChangeKind{planext.DropColumn},
			wantOmitted: []diffpolicy.SkippedChange{{Kind: planext.DropColumn, Object: "t.b"}},
			wantLeft:    []string{"table legacy", "index t.t_a", "enum status"},
		},
		{
			name:        "drop_index",
			kinds:       []planext.ChangeKind{planext.DropIndex},
			wantOmitted: []diffpolicy.SkippedChange{{Kind: planext.DropIndex, Object: "t.t_a"}},
			wantLeft:    []string{"table legacy", "column t.b", "enum status"},
		},
		{
			name:        "drop_enum",
			kinds:       []planext.ChangeKind{planext.DropEnum},
			wantOmitted: []diffpolicy.SkippedChange{{Kind: planext.DropEnum, Object: "status"}},
			wantLeft:    []string{"table legacy", "column t.b", "index t.t_a"},
		},
		{
			name:  "every kind",
			kinds: diffpolicy.AllChangeKinds(),
			wantOmitted: []diffpolicy.SkippedChange{
				{Kind: planext.DropTable, Object: "legacy"},
				{Kind: planext.DropColumn, Object: "t.b"},
				{Kind: planext.DropIndex, Object: "t.t_a"},
				{Kind: planext.DropEnum, Object: "status"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			diff := everyKindRemoved()

			got, omitted := schemacompare.ApplyDiffPolicy(diff, skipping(tt.kinds...), platform.Postgres)

			c.Assert(omitted, qt.DeepEquals, tt.wantOmitted)
			c.Assert(removals(got), qt.DeepEquals, tt.wantLeft)
			c.Assert(removals(diff), qt.DeepEquals, []string{"table legacy", "column t.b", "index t.t_a", "enum status"})
		})
	}
}

// TestDiffPolicy_CompareOptions_HappyPath pins which removals the comparison
// is told the policy deletes. The SQLite virtual-table guard reads the three
// kinds a SQLite diff can carry; an enum drop is not one of them.
func TestDiffPolicy_CompareOptions_HappyPath(t *testing.T) {
	tests := []struct {
		name                                 string
		kinds                                []planext.ChangeKind
		wantTables, wantColumns, wantIndexes bool
	}{
		{name: "nothing skipped"},
		{name: "drop_table", kinds: []planext.ChangeKind{planext.DropTable}, wantTables: true},
		{name: "drop_column", kinds: []planext.ChangeKind{planext.DropColumn}, wantColumns: true},
		{name: "drop_index", kinds: []planext.ChangeKind{planext.DropIndex}, wantIndexes: true},
		{name: "drop_enum", kinds: []planext.ChangeKind{planext.DropEnum}},
		{name: "every kind", kinds: diffpolicy.AllChangeKinds(), wantTables: true, wantColumns: true, wantIndexes: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			got := skipping(tt.kinds...).CompareOptions()

			c.Assert(got.SkipTableDrops, qt.Equals, tt.wantTables)
			c.Assert(got.SkipColumnDrops, qt.Equals, tt.wantColumns)
			c.Assert(got.SkipIndexDrops, qt.Equals, tt.wantIndexes)
		})
	}
}

// TestReportOmitted_HappyPath pins the line written for each change the policy
// left out: the plan comment's words, without the comment marker.
func TestReportOmitted_HappyPath(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	schemacompare.ReportOmitted(&out, []diffpolicy.SkippedChange{
		{Kind: planext.DropColumn, Object: "t.b"},
		{Kind: planext.DropIndex, Object: "t.t_a"},
	})

	c.Assert(out.String(), qt.Equals, "SKIP: DROP COLUMN of t.b omitted by diff policy (skip: drop_column)\n"+
		"SKIP: DROP INDEX of t.t_a omitted by diff policy (skip: drop_index)\n")
}

func TestApplyDiffPolicy_SkipDropTableFiltersOnlyDroppedTableRemovals(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		TablesRemoved: difftypes.TableRemovals{{Name: "old_users"}},
		IndexesRemoved: []difftypes.IndexRef{
			{Name: "old_users_email_idx", TableName: "old_users"},
			{Name: "posts_title_idx", TableName: "posts"},
		},
		ConstraintsRemoved: []difftypes.ConstraintRemovalInfo{
			{Name: "old_users_account_fk", TableName: "old_users", Type: "FOREIGN KEY"},
			{Name: "posts_author_fk", TableName: "posts", Type: "FOREIGN KEY"},
		},
		TriggersRemoved: []difftypes.TriggerRef{
			{TriggerName: "old_users_audit", TableName: "old_users"},
			{TriggerName: "posts_audit", TableName: "posts"},
		},
		RLSPoliciesRemoved: []difftypes.RLSPolicyRef{
			{PolicyName: "old_users_policy", TableName: "old_users"},
			{PolicyName: "posts_policy", TableName: "posts"},
		},
		RLSEnabledTablesRemoved: difftypes.RLSEnabledTableChanges{{Table: "old_users"}, {Table: "posts"}},
		GrantsRemoved: []difftypes.GrantRef{
			{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "old_users"},
			{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "posts"},
			{Role: "app", Privilege: "USAGE", ObjectType: "SCHEMA", ObjectName: "old_users"},
		},
	}

	got, omitted := schemacompare.ApplyDiffPolicy(diff, skipping(planext.DropTable), platform.Postgres)

	c.Assert(omitted, qt.DeepEquals, []diffpolicy.SkippedChange{{Kind: planext.DropTable, Object: "old_users"}})
	c.Assert(got.TablesRemoved.Names(), qt.IsNil)
	c.Assert(got.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef{
		{Name: "posts_title_idx", TableName: "posts"},
	})
	c.Assert(got.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"posts_author_fk"})
	c.Assert(got.ConstraintsRemoved, qt.DeepEquals, difftypes.ConstraintRemovals{
		{Name: "posts_author_fk", TableName: "posts", Type: "FOREIGN KEY"},
	})
	c.Assert(got.TriggersRemoved, qt.DeepEquals, []difftypes.TriggerRef{
		{TriggerName: "posts_audit", TableName: "posts"},
	})
	c.Assert(got.RLSPoliciesRemoved, qt.DeepEquals, []difftypes.RLSPolicyRef{
		{PolicyName: "posts_policy", TableName: "posts"},
	})
	c.Assert(got.RLSEnabledTablesRemoved.Names(), qt.DeepEquals, []string{"posts"})
	c.Assert(got.GrantsRemoved, qt.DeepEquals, []difftypes.GrantRef{
		{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "posts"},
		{Role: "app", Privilege: "USAGE", ObjectType: "SCHEMA", ObjectName: "old_users"},
	})
	c.Assert(diff.TablesRemoved.Names(), qt.DeepEquals, []string{"old_users"})
	c.Assert(diff.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef{
		{Name: "old_users_email_idx", TableName: "old_users"},
		{Name: "posts_title_idx", TableName: "posts"},
	})
	c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"old_users_account_fk", "posts_author_fk"})
	c.Assert(diff.TriggersRemoved, qt.DeepEquals, []difftypes.TriggerRef{
		{TriggerName: "old_users_audit", TableName: "old_users"},
		{TriggerName: "posts_audit", TableName: "posts"},
	})
	c.Assert(diff.RLSPoliciesRemoved, qt.DeepEquals, []difftypes.RLSPolicyRef{
		{PolicyName: "old_users_policy", TableName: "old_users"},
		{PolicyName: "posts_policy", TableName: "posts"},
	})
	c.Assert(diff.RLSEnabledTablesRemoved.Names(), qt.DeepEquals, []string{"old_users", "posts"})
	c.Assert(diff.GrantsRemoved, qt.DeepEquals, []difftypes.GrantRef{
		{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "old_users"},
		{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "posts"},
		{Role: "app", Privilege: "USAGE", ObjectType: "SCHEMA", ObjectName: "old_users"},
	})
}

// TestDiffPolicy_RequestReorder pins what the note about an order left as it is
// may advise: the variable, and nothing where the caller's policy refuses it.
func TestDiffPolicy_RequestReorder(t *testing.T) {
	tests := []struct {
		name   string
		policy schemacompare.DiffPolicy
		want   string
	}{
		{name: "a policy that takes the request", want: "PTAH_POSTGRES_ENUM_REORDER=1"},
		{name: "a policy that refuses it", policy: schemacompare.DiffPolicy{HidesReorderRequest: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := test.policy.CompareOptions()

			err := test.policy.RequestReorder(opts)

			c.Assert(err, qt.IsNil)
			c.Assert(opts.ReorderRequest, qt.Equals, test.want)
			c.Assert(opts.RebuildReorderedEnums, qt.IsFalse)
		})
	}
}

func TestDiffPolicy_AllowsTableRebuild(t *testing.T) {
	tests := []struct {
		name    string
		policy  schemacompare.DiffPolicy
		dialect string
		want    bool
	}{
		{name: "asked for every dialect", policy: schemacompare.DiffPolicy{AllowTableRebuild: true}, dialect: platform.ClickHouse, want: true},
		{name: "asked for the dialect by name", policy: schemacompare.DiffPolicy{TableRebuildDialects: []string{platform.ClickHouse}}, dialect: platform.ClickHouse, want: true},
		{name: "asked for another dialect only", policy: schemacompare.DiffPolicy{TableRebuildDialects: []string{platform.ClickHouse}}, dialect: platform.Postgres},
		{name: "asked for nothing", policy: schemacompare.DiffPolicy{}, dialect: platform.ClickHouse},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.policy.AllowsTableRebuild(test.dialect), qt.Equals, test.want)
		})
	}
}

func TestDiffPolicy_ForDialect_HappyPath(t *testing.T) {
	unlabeled := schemacompare.DiffPolicy{
		SkipChangeKinds: []planext.ChangeKind{planext.DropColumn}, ConcurrentIndexCreate: true, TableRebuildDialects: []string{platform.SQLite},
	}
	topLevel := schemacompare.DialectDiffPolicy{TopLevel: schemacompare.DiffSettings{
		schemacompare.SkipSetting(planext.DropTable): true, schemacompare.ConcurrentIndexDropSetting: true,
	}}
	overridden := schemacompare.DialectDiffPolicy{
		TopLevel: schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): true},
		Env: schemacompare.DiffSettings{
			schemacompare.SkipSetting(planext.DropTable): false, schemacompare.SkipSetting(planext.DropColumn): false,
			schemacompare.ConcurrentIndexCreateSetting: false,
		},
	}
	tests := []struct {
		name    string
		policy  schemacompare.DiffPolicy
		dialect string
		want    schemacompare.DiffPolicy
	}{
		{
			name:    "the labeled block's values over the unlabeled block's",
			policy:  withDialects(unlabeled, map[string]schemacompare.DialectDiffPolicy{platform.SQLite: topLevel}),
			dialect: platform.SQLite,
			want: withDialects(schemacompare.DiffPolicy{
				SkipChangeKinds: []planext.ChangeKind{planext.DropTable, planext.DropColumn}, ConcurrentIndexCreate: true, ConcurrentIndexDrop: true,
				TableRebuildDialects: []string{platform.SQLite},
			}, map[string]schemacompare.DialectDiffPolicy{platform.SQLite: topLevel}),
		},
		{
			name:    "the env's values over the top level's",
			policy:  withDialects(unlabeled, map[string]schemacompare.DialectDiffPolicy{platform.SQLite: overridden}),
			dialect: platform.SQLite,
			want: withDialects(schemacompare.DiffPolicy{
				ConcurrentIndexCreateDisabled: true, TableRebuildDialects: []string{platform.SQLite},
			}, map[string]schemacompare.DialectDiffPolicy{platform.SQLite: overridden}),
		},
		{
			name:    "the unlabeled policy where no block names the dialect",
			policy:  withDialects(unlabeled, map[string]schemacompare.DialectDiffPolicy{platform.Postgres: topLevel}),
			dialect: platform.SQLite,
			want:    withDialects(unlabeled, map[string]schemacompare.DialectDiffPolicy{platform.Postgres: topLevel}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := test.policy.ForDialect(test.dialect)

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(got.ForDialect(test.dialect), qt.DeepEquals, test.want)
		})
	}
}

// tableDropped is a comparison that removes the table "old" and nothing else.
func tableDropped() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{TablesRemoved: difftypes.TableRemovals{{Name: "old"}}}
}

// indexAdded is a comparison that adds the index "t_a" and nothing else.
func indexAdded() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{IndexesAdded: difftypes.IndexChanges{{TableName: "t", Index: schemamodel.Index{Name: "t_a", Fields: []string{"a"}}}}}
}

// indexRemoved is a comparison that removes the index "t_a" and nothing else.
func indexRemoved() *difftypes.SchemaDiff {
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexRemovals([]difftypes.IndexRef{{Name: "t_a", TableName: "t"}})
	return diff
}

// A labeled block for another dialect that would change nothing in the plan is
// reported, and the plan goes on: the plan holds no change, a nearer block
// decides the value, the plan already follows the value, the plan holds no
// change of the kind, or the dialect has no grammar for the value.
func TestDiffPolicy_ReviewOtherDialects_HappyPath(t *testing.T) {
	dropTable := schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): true}
	notice := `the diff "postgres" block of the project file is not applied to this plan for "sqlite": ` +
		"Ptah applies it only to a plan for postgres, and it changes nothing in this one\n"
	tests := []struct {
		name       string
		policy     schemacompare.DiffPolicy
		dialect    string
		compared   *difftypes.SchemaDiff
		wantNotice string
	}{
		{
			name:       "a plan with no change",
			policy:     withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{platform.Postgres: {TopLevel: dropTable}}),
			dialect:    platform.SQLite,
			compared:   &difftypes.SchemaDiff{},
			wantNotice: notice,
		},
		{
			name: "the env's block for the plan's dialect decides the value",
			policy: withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{
				platform.Postgres: {TopLevel: dropTable},
				platform.SQLite:   {Env: schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): false}},
			}),
			dialect:    platform.SQLite,
			compared:   tableDropped(),
			wantNotice: notice,
		},
		{
			name:       "the plan follows the value already",
			policy:     withDialects(skipping(planext.DropTable), map[string]schemacompare.DialectDiffPolicy{platform.Postgres: {TopLevel: dropTable}}),
			dialect:    platform.SQLite,
			compared:   tableDropped(),
			wantNotice: notice,
		},
		{
			name:       "a plan with no change of the kind",
			policy:     withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{platform.Postgres: {TopLevel: dropTable}}),
			dialect:    platform.SQLite,
			compared:   &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{TableName: "t", ColumnsRemoved: difftypes.ColumnChanges{{Name: "b"}}}}},
			wantNotice: notice,
		},
		{
			name: "a concurrent_index value for a dialect with no concurrent grammar",
			policy: withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{
				platform.Postgres: {TopLevel: schemacompare.DiffSettings{schemacompare.ConcurrentIndexCreateSetting: true}},
			}),
			dialect:    platform.SQLite,
			compared:   indexAdded(),
			wantNotice: notice,
		},
		{
			name:     "a block for the plan's own dialect",
			policy:   withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{platform.SQLite: {TopLevel: dropTable}}),
			dialect:  platform.SQLite,
			compared: tableDropped(),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var diagnostics bytes.Buffer

			err := test.policy.ReviewOtherDialects(&diagnostics, test.compared, test.dialect, capability.Capabilities{})

			c.Assert(err, qt.IsNil)
			c.Assert(diagnostics.String(), qt.Equals, test.wantNotice)
		})
	}
}

// A labeled block for another dialect that would change the plan is refused:
// the community binary applies it to every dialect, so its result differs.
func TestDiffPolicy_ReviewOtherDialects_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		policy   schemacompare.DiffPolicy
		dialect  string
		compared *difftypes.SchemaDiff
		wantErr  string
	}{
		{
			name: "a skip value over a change of its kind",
			policy: withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{
				platform.Postgres: {TopLevel: schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): true}},
			}),
			dialect:  platform.SQLite,
			compared: tableDropped(),
			wantErr: `a labeled diff block holds a policy for another dialect: the diff "postgres" block of the project file sets drop_table = true ` +
				`in its skip block, which Ptah applies only to a plan for postgres\. ` +
				`This plan is for "sqlite" and holds a change that value decides: drop_table of "old"\. ` +
				`The community binary ignores the label and applies the block to every dialect\. ` +
				`Move the value into an unlabeled diff block to apply it to every dialect, or into the env of the postgres database`,
		},
		{
			name: "a skip value that keeps what the plan leaves out",
			policy: withDialects(skipping(planext.DropTable), map[string]schemacompare.DialectDiffPolicy{
				platform.Postgres: {TopLevel: schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): false}},
			}),
			dialect:  platform.SQLite,
			compared: tableDropped(),
			wantErr:  `.*sets drop_table = false in its skip block.*`,
		},
		{
			name: "an env block for another dialect beside the env block for the plan's",
			policy: withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{
				platform.Postgres: {Env: schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): true}},
				platform.SQLite:   {Env: schemacompare.DiffSettings{schemacompare.SkipSetting(planext.DropTable): false}},
			}),
			dialect:  platform.SQLite,
			compared: tableDropped(),
			wantErr:  `.*the diff "postgres" block of the project file sets drop_table = true.*`,
		},
		{
			name: "a concurrent_index create value over an index addition",
			policy: withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{
				platform.SQLite: {TopLevel: schemacompare.DiffSettings{schemacompare.ConcurrentIndexCreateSetting: true}},
			}),
			dialect:  platform.Postgres,
			compared: indexAdded(),
			wantErr:  `.*sets create = true in its concurrent_index block.* holds a change that value decides: index "t_a" is added\..*`,
		},
		{
			name: "a concurrent_index drop value over an index removal",
			policy: withDialects(schemacompare.DiffPolicy{}, map[string]schemacompare.DialectDiffPolicy{
				platform.SQLite: {TopLevel: schemacompare.DiffSettings{schemacompare.ConcurrentIndexDropSetting: true}},
			}),
			dialect:  platform.Postgres,
			compared: indexRemoved(),
			wantErr:  `.*sets drop = true in its concurrent_index block.* holds a change that value decides: index "t_a" is removed\..*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var diagnostics bytes.Buffer

			err := test.policy.ReviewOtherDialects(&diagnostics, test.compared, test.dialect, capability.Capabilities{})

			c.Assert(err, qt.ErrorIs, schemacompare.ErrDiffPolicyForAnotherDialect)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(diagnostics.String(), qt.Equals, "")
		})
	}
}

func withDialects(policy schemacompare.DiffPolicy, dialects map[string]schemacompare.DialectDiffPolicy) schemacompare.DiffPolicy {
	policy.Dialects = dialects
	return policy
}

// The names a policy ignores join Ptah's own list, each once.
func TestDiffPolicyCompareOptionsIgnoresExtensions_HappyPath(t *testing.T) {
	c := qt.New(t)
	policy := schemacompare.DiffPolicy{IgnoredExtensions: []string{"pg_trgm", "plpgsql"}}

	got := policy.CompareOptions()

	c.Assert(got.IgnoredExtensions, qt.DeepEquals, []string{"plpgsql", "pg_trgm"})
}
