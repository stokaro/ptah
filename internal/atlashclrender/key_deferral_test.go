package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// deferrableKeyDatabase is a table whose primary key or UNIQUE defers its
// check, as named.
func deferrableKeyDatabase(primaryKey, unique bool) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{
			StructName: "Slot", Name: "slots", PrimaryKey: []string{"id"}, PrimaryKeyDeferrable: primaryKey,
		}},
		Fields: []schemamodel.Field{
			{StructName: "Slot", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "Slot", Name: "pos", Type: "INTEGER"},
		},
		Constraints: []schemamodel.Constraint{{
			StructName: "Slot", Table: "slots", Name: "slots_pos_key", Type: "UNIQUE",
			Columns: []string{"pos"}, Deferrable: unique,
		}},
	}
}

// TestRender_DeferrableKey_FailurePath refuses a key that defers its check:
// Atlas HCL writes a UNIQUE as a unique index, which cannot defer, and has no
// deferral on a primary key. Written plain, the key would reject at once the
// rows its author arranged to fix before commit. A UNIQUE the server named,
// which a description leaves unnamed, is named by its table and columns.
func TestRender_DeferrableKey_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		primaryKey bool
		unique     bool
		uniqueName string
		wantErr    string
	}{
		{name: "a primary key", primaryKey: true, uniqueName: "slots_pos_key", wantErr: `the primary key of table "slots" defers its check, which Atlas HCL cannot represent`},
		{name: "a UNIQUE", unique: true, uniqueName: "slots_pos_key", wantErr: `UNIQUE "slots_pos_key" defers its check, which Atlas HCL cannot represent`},
		{name: "an unnamed UNIQUE", unique: true, wantErr: `the UNIQUE on table "slots" over \(pos\) defers its check, which Atlas HCL cannot represent`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database := deferrableKeyDatabase(test.primaryKey, test.unique)
			database.Constraints[0].Name = test.uniqueName

			result, err := atlashclrender.RenderInspected(database, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "postgres"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(result, qt.DeepEquals, atlashclrender.Result{})
		})
	}
}

// TestRender_DeferrableKey_HappyPath is the control: the same keys that do not
// defer are written.
func TestRender_DeferrableKey_HappyPath(t *testing.T) {
	c := qt.New(t)

	result, err := atlashclrender.RenderInspected(deferrableKeyDatabase(false, false), "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Contains, `table "slots"`)
}

// TestRender_DeferrableForeignKey_HappyPath is the other control: a foreign
// key that defers is not a key, and HCL writes its deferral.
func TestRender_DeferrableForeignKey_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := deferrableKeyDatabase(false, false)
	database.Constraints = append(database.Constraints, schemamodel.Constraint{
		StructName: "Slot", Table: "slots", Name: "slots_next_fk", Type: "FOREIGN KEY",
		Columns: []string{"pos"}, ForeignTable: "slots", ForeignColumns: []string{"id"}, Deferrable: true,
	})

	result, err := atlashclrender.RenderInspected(database, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Contains, "deferrable")
}

// TestRender_ACommentedForeignKeyKeepsItsDeferral writes a multi-column foreign
// key that has a comment, which the foreign_key block has no place for, and
// reads the document back. The constraint block it falls back to states when
// the key is checked too: without it the key read back is an immediate one, and
// an apply replaces the deferred key.
func TestRender_ACommentedForeignKeyKeepsItsDeferral(t *testing.T) {
	for _, test := range []struct {
		name, initially, want string
		deferrable            bool
	}{
		{name: "deferred", deferrable: true, initially: "deferred", want: "    deferrable = true\n    initially = \"deferred\"\n    comment = \"why\"\n"},
		{name: "deferrable", deferrable: true, want: "    deferrable = true\n    comment = \"why\"\n"},
		{name: "immediate", want: "    foreign_columns = [\"a\", \"b\"]\n    comment = \"why\"\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables: []schemamodel.Table{
					{StructName: "P", Name: "p", PrimaryKey: []string{"a", "b"}},
					{StructName: "Q", Name: "q"},
				},
				Fields: []schemamodel.Field{
					{StructName: "P", Name: "a", Type: "INTEGER"},
					{StructName: "P", Name: "b", Type: "INTEGER"},
					{StructName: "Q", Name: "a", Type: "INTEGER", Nullable: true},
					{StructName: "Q", Name: "b", Type: "INTEGER", Nullable: true},
				},
				Constraints: []schemamodel.Constraint{{
					StructName: "Q", Table: "q", Name: "q_fk", Type: "FOREIGN KEY", Columns: []string{"a", "b"},
					ForeignTable: "p", ForeignColumns: []string{"a", "b"},
					Deferrable: test.deferrable, Initially: test.initially, Comment: "why",
				}},
			}
			schemamodel.Finalize(database)

			rendered, err := atlashclrender.Render(database, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.IsNil)
			c.Assert(string(rendered.Data), qt.Contains, test.want)
			parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl",
				atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", rendered.Data))
			c.Assert(parsed.Constraints, qt.HasLen, 1)
			c.Assert(parsed.Constraints[0].Deferrable, qt.Equals, test.deferrable)
			c.Assert(parsed.Constraints[0].Initially, qt.Equals, test.initially)
			c.Assert(parsed.Constraints[0].Comment, qt.Equals, "why")
		})
	}
}
