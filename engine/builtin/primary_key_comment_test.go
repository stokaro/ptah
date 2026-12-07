package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

// commentedKeySchema is table app.users with a named primary key on id that
// carries a comment.
func commentedKeySchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Users", Name: "users", Schema: "app", PrimaryKey: []string{"id"},
			PrimaryKeyName: "users_pkey", PrimaryKeyComment: "the key"}},
		Fields: []schemamodel.Field{{StructName: "Users", Name: "id", Type: "INT"}},
	}
}

// A target that stores a constraint's comment writes the primary key's with
// COMMENT ON CONSTRAINT, as it writes any other constraint's.
func TestRender_PrimaryKeyComment_HappyPath(t *testing.T) {
	for _, dialect := range []string{"postgres", "yugabytedb", "cockroachdb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := builtin.GetOrderedCreateStatements(commentedKeySchema(), dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, `COMMENT ON CONSTRAINT "users_pkey" ON "app"."users" IS 'the key';`)
		})
	}
}

// A target that keeps no comment on a constraint refuses the primary key's
// rather than drop it.
func TestRender_PrimaryKeyComment_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := builtin.GetOrderedCreateStatements(commentedKeySchema(), "sqlite")

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*primary key of "app.users" declares an index COMMENT, which sqlite does not support.*`)
	c.Assert(statements, qt.IsNil)
}
