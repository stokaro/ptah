package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

// A table constraint of app.orders references users, and the document declares
// one in app and one without a schema. MySQL reads the name in the database of
// the referencing table, so the reader writes that database. The other engines
// read it in the session, so it stays as written and names the other table.
func TestRead_ReferenceWithoutASchema(t *testing.T) {
	const document = `CREATE TABLE users (id INT PRIMARY KEY);
CREATE TABLE app.users (id INT PRIMARY KEY);
CREATE TABLE app.orders (id INT PRIMARY KEY, u INT, CONSTRAINT fk_o FOREIGN KEY (u) REFERENCES users (id));
`
	tests := []struct{ dialect, want string }{
		{dialect: platform.MySQL, want: "app.users"},
		{dialect: platform.MariaDB, want: "app.users"},
		{dialect: platform.SQLServer, want: "users"},
		{dialect: platform.Oracle, want: "users"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(document), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Constraints, qt.HasLen, 1)
			c.Assert(database.Constraints[0].ForeignTable, qt.Equals, test.want)
		})
	}
}
