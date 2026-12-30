package astbuilder_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/astbuilder"
)

func TestNewIndex(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_users_email", "users", "email")

	c.Assert(index, qt.IsNotNil)

	result := index.Build()
	c.Assert(result, qt.IsNotNil)
	c.Assert(result.Name, qt.Equals, "idx_users_email")
	c.Assert(result.Table, qt.Equals, "users")
	c.Assert(result.Columns, qt.DeepEquals, []string{"email"})
	c.Assert(result.Unique, qt.IsFalse)
	c.Assert(result.Type, qt.Equals, "")
	c.Assert(result.Comment, qt.Equals, "")
}

func TestIndexBuilder_Unique(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_users_email", "users", "email").
		Unique()

	result := index.Build()

	c.Assert(result.Unique, qt.IsTrue)
}

func TestIndexBuilder_Type(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_users_email", "users", "email").
		Type("BTREE")

	result := index.Build()

	c.Assert(result.Type, qt.Equals, "BTREE")
}

func TestIndexBuilder_Comment(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_users_email", "users", "email").
		Comment("Index for fast email lookups")

	result := index.Build()

	c.Assert(result.Comment, qt.Equals, "Index for fast email lookups")
}

func TestIndexBuilder_IfNotExists(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_users_email", "users", "email").
		IfNotExists()

	result := index.Build()

	c.Assert(result.IfNotExists, qt.IsTrue)
}

func TestIndexBuilder_MultipleColumns(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_posts_user_created", "posts", "user_id", "created_at")

	result := index.Build()

	c.Assert(result.Name, qt.Equals, "idx_posts_user_created")
	c.Assert(result.Table, qt.Equals, "posts")
	c.Assert(result.Columns, qt.DeepEquals, []string{"user_id", "created_at"})
}

func TestIndexBuilder_ComplexIndex(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_users_email_status", "users", "email", "status").
		Unique().
		Type("BTREE").
		IfNotExists().
		Comment("Unique index on email and status for fast user lookups")

	result := index.Build()

	c.Assert(result.Name, qt.Equals, "idx_users_email_status")
	c.Assert(result.Table, qt.Equals, "users")
	c.Assert(result.Columns, qt.DeepEquals, []string{"email", "status"})
	c.Assert(result.Unique, qt.IsTrue)
	c.Assert(result.Type, qt.Equals, "BTREE")
	c.Assert(result.IfNotExists, qt.IsTrue)
	c.Assert(result.Comment, qt.Equals, "Unique index on email and status for fast user lookups")
}

func TestIndexBuilder_FluentChaining(t *testing.T) {
	c := qt.New(t)

	// Test that all methods return the index builder for chaining
	index := astbuilder.NewIndex("test_index", "test_table", "col1")

	result1 := index.Unique()
	c.Assert(result1, qt.Equals, index)

	result2 := index.Type("HASH")
	c.Assert(result2, qt.Equals, index)

	result3 := index.Comment("test comment")
	c.Assert(result3, qt.Equals, index)
}

func TestIndexBuilder_IndependentColumnLists(t *testing.T) {
	for _, kind := range []string{"HASH", "GIN", "BTREE"} {
		t.Run(kind, func(t *testing.T) {
			c := qt.New(t)
			columns := []string{"code", "label"}
			schema := astbuilder.NewSchema()
			schema.Index("i", "t", columns...).Unique().Type(kind)
			index := astbuilder.NewIndex("i", "t", columns...).Unique().Type(kind).Build()
			columns[0] = "changed"
			c.Assert(index.Columns, qt.DeepEquals, []string{"code", "label"})
			c.Assert(index.Type, qt.Equals, kind)
			c.Assert(schema.Build().Statements[0], qt.DeepEquals, index)
		})
	}
}

func TestIndexBuilder_NoColumns(t *testing.T) {
	c := qt.New(t)

	index := astbuilder.NewIndex("idx_empty", "test_table")

	result := index.Build()

	c.Assert(result.Name, qt.Equals, "idx_empty")
	c.Assert(result.Table, qt.Equals, "test_table")
	c.Assert(result.Columns, qt.HasLen, 0)
}
