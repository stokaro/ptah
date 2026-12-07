package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// inlineKeysFixture declares a primary key, a CHECK, a UNIQUE and a foreign
// key on columns, none of them named, so each carries the name the server
// gives it: users_pkey, users_n_check, users_e_key and orders_user_id_fkey.
const inlineKeysFixture = "CREATE SCHEMA app;\n" +
	"CREATE TABLE app.users (id int PRIMARY KEY, n int CHECK (n > 0), e text UNIQUE);\n" +
	"CREATE TABLE app.orders (id int, user_id int REFERENCES app.users (id) ON DELETE CASCADE);\n"

// keyComments lists the primary key comment of every table and the comment of
// every table constraint, by the name it carries.
func keyComments(database schemamodel.Database) map[string]string {
	comments := make(map[string]string)
	for _, table := range database.Tables {
		if table.PrimaryKeyComment != "" {
			comments["primary key "+table.PrimaryKeyName+" on "+table.QualifiedName()] = table.PrimaryKeyComment
		}
	}
	for _, constraint := range database.Constraints {
		if constraint.Comment != "" {
			comments[constraint.Type+" "+constraint.Name+" on "+constraint.Table] = constraint.Comment
		}
	}
	return comments
}

// TestRead_CommentOnInlineConstraint_HappyPath reads COMMENT ON CONSTRAINT
// for a constraint the file writes on a column or as the primary key, under
// the name the server gives it, and for a key pg_dump writes with ALTER
// TABLE ONLY ... ADD CONSTRAINT.
func TestRead_CommentOnInlineConstraint_HappyPath(t *testing.T) {
	tests := []struct {
		name, sql string
		want      map[string]string
	}{
		{name: "a primary key a column declares", sql: inlineKeysFixture + "COMMENT ON CONSTRAINT users_pkey ON app.users IS 'k';",
			want: map[string]string{"primary key users_pkey on app.users": "k"}},
		{name: "a primary key as pg_dump writes it",
			sql: "CREATE SCHEMA app;\nCREATE TABLE app.users (id integer NOT NULL);\n" +
				"ALTER TABLE ONLY app.users\n    ADD CONSTRAINT users_pkey PRIMARY KEY (id);\n" +
				"COMMENT ON CONSTRAINT users_pkey ON app.users IS 'the key';",
			want: map[string]string{"primary key users_pkey on app.users": "the key"}},
		{name: "a column's CHECK", sql: inlineKeysFixture + "COMMENT ON CONSTRAINT users_n_check ON app.users IS 'c';",
			want: map[string]string{"CHECK users_n_check on app.users": "c"}},
		{name: "a column's UNIQUE", sql: inlineKeysFixture + "COMMENT ON CONSTRAINT users_e_key ON app.users IS 'u';",
			want: map[string]string{"UNIQUE users_e_key on app.users": "u"}},
		{name: "a column's foreign key", sql: inlineKeysFixture + "COMMENT ON CONSTRAINT orders_user_id_fkey ON app.orders IS 'f';",
			want: map[string]string{"FOREIGN KEY orders_user_id_fkey on app.orders": "f"}},
		{name: "a column's named CHECK", sql: "CREATE SCHEMA app;\nCREATE TABLE app.users (n int CONSTRAINT nck CHECK (n > 0));\n" +
			"COMMENT ON CONSTRAINT nck ON app.users IS 'c';",
			want: map[string]string{"CHECK nck on app.users": "c"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := readWithCommentOwners([]byte(test.sql), "postgres")

			c.Assert(err, qt.IsNil)
			c.Assert(keyComments(database), qt.DeepEquals, test.want)
		})
	}
}

// TestRead_CommentOnInlineConstraint_MovesTheColumnCopy pins that a column
// constraint carrying a comment is declared once, on the table, with
// everything the column said about it.
func TestRead_CommentOnInlineConstraint_MovesTheColumnCopy(t *testing.T) {
	c := qt.New(t)

	database, _, err := readWithCommentOwners([]byte(inlineKeysFixture+
		"COMMENT ON CONSTRAINT orders_user_id_fkey ON app.orders IS 'f';\n"+
		"COMMENT ON CONSTRAINT users_n_check ON app.users IS 'c';"), "postgres")

	c.Assert(err, qt.IsNil)
	for _, field := range database.Fields {
		c.Assert(field.Foreign, qt.Equals, "", qt.Commentf("column %s", field.Name))
		c.Assert(field.Check, qt.Equals, "", qt.Commentf("column %s", field.Name))
	}
	c.Assert(database.Constraints, qt.ContentEquals, []schemamodel.Constraint{
		{StructName: database.Tables[0].StructName, Name: "users_n_check", Type: "CHECK", Table: "app.users", CheckExpression: "n > 0", Comment: "c"},
		{StructName: database.Tables[1].StructName, Name: "orders_user_id_fkey", Type: "FOREIGN KEY", Table: "app.orders",
			Columns: []string{"user_id"}, ForeignTable: "app.users", ForeignColumn: "id", ForeignColumns: []string{"id"},
			OnDelete: "CASCADE", Comment: "f"},
	})
}

// TestRead_CommentOnInlineConstraint_FailurePath pins the names that still
// reach nothing: a name the server gives no constraint of the table, and the
// primary key's name on another table.
func TestRead_CommentOnInlineConstraint_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, sql, wantErr string
	}{
		{name: "a name no constraint carries", dialect: "postgres", sql: inlineKeysFixture + "COMMENT ON CONSTRAINT users_id_check ON app.users IS 'x';",
			wantErr: `.*COMMENT ON CONSTRAINT users_id_check names an object this schema does not declare`},
		{name: "the primary key name on another table", dialect: "postgres", sql: inlineKeysFixture + "COMMENT ON CONSTRAINT users_pkey ON app.orders IS 'x';",
			wantErr: `.*COMMENT ON CONSTRAINT users_pkey names an object this schema does not declare`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := readWithCommentOwners([]byte(test.sql), test.dialect)

			c.Assert(err, qt.ErrorIs, sqlschema.ErrUnmodeledStatement)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}
