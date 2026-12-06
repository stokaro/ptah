package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

// TestRead_TriggerOrderClause reads MySQL's trigger_order clause into the
// order the server runs the triggers of a group in: each trigger's Follows,
// with the clause out of the body. `ptah schema inspect --format sql` writes
// FOLLOWS; left in the body, the clause is compared with a body the server
// reports without it, and the trigger is planned again on every run. A group
// no clause places keeps no Follows.
func TestRead_TriggerOrderClause(t *testing.T) {
	tests := []struct {
		name        string
		dialect     string
		sql         string
		wantFollows []string
		wantBody    string
	}{
		{
			name: "inspect output", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 2;\n" +
				"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW FOLLOWS `tr_b` SET NEW.n = 3;\n" +
				"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_c SET NEW.n = 1;\n",
			wantFollows: []string{"tr_b <- ", "tr_c <- tr_b", "tr_a <- tr_c"}, wantBody: "SET NEW.n = 1",
		},
		{
			name: "precedes", dialect: "mariadb",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 2;\n" +
				"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW PRECEDES tr_a SET NEW.n = 3;\n",
			wantFollows: []string{"tr_a <- tr_c", "tr_b <- tr_a", "tr_c <- "}, wantBody: "SET NEW.n = 3",
		},
		{
			name: "a second trigger after the same one", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_a SET NEW.n = 2;\n" +
				"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_a SET NEW.n = 3;\n",
			wantFollows: []string{"tr_a <- ", "tr_b <- tr_c", "tr_c <- tr_a"}, wantBody: "SET NEW.n = 3",
		},
		{
			name: "a compound body after the clause", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 2;\n" +
				"CREATE TRIGGER tr_c BEFORE INSERT ON t FOR EACH ROW FOLLOWS tr_b BEGIN SET NEW.n = 3; SET NEW.n = NEW.n + 1; END;\n",
			wantFollows: []string{"tr_b <- ", "tr_c <- tr_b"}, wantBody: "BEGIN SET NEW.n = 3; SET NEW.n = NEW.n + 1; END",
		},
		{
			name: "no clause", dialect: "mysql",
			sql: "CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"CREATE TRIGGER tr_a BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 1;\n" +
				"CREATE TRIGGER tr_b BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 2;\n",
			wantFollows: []string{"tr_a <- ", "tr_b <- "}, wantBody: "SET NEW.n = 2",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			follows := make([]string, 0, len(database.Triggers))
			for _, trigger := range database.Triggers {
				follows = append(follows, trigger.Name+" <- "+trigger.Follows)
			}
			c.Assert(follows, qt.DeepEquals, test.wantFollows)
			c.Assert(database.Triggers[len(database.Triggers)-1].Body, qt.Equals, test.wantBody)
		})
	}
}
