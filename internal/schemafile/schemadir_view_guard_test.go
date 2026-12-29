package schemafile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

// A CREATE VIEW IF NOT EXISTS in a later file of a schema directory, of a view
// an earlier file created, is skipped and is no redeclaration. Measured on
// sqlite3 3.54, the two files run one after the other leave the first view.
func TestLoadPath_GuardedViewInALaterFile_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := writeSchemaDir(c, map[string]string{
		"1_a.sql": "CREATE TABLE users (id INTEGER PRIMARY KEY);\nCREATE VIEW v AS SELECT id FROM users;\n",
		"2_b.sql": "CREATE VIEW IF NOT EXISTS v AS SELECT 1 AS id;\n",
	})

	db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: "sqlite"})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Views, qt.HasLen, 1)
	c.Assert(db.Views[0].Body, qt.Equals, "SELECT id FROM users")
}

// A guarded view in a later file, of a name an earlier view holds in another
// case, is read as a second view on ClickHouse, which keeps names apart by
// case. Measured on ClickHouse 26.11, CREATE VIEW v then CREATE VIEW IF NOT
// EXISTS V leave both views. The directory's ledger compares names without
// case (stokaro/ptah#7173), so it admits the second view only by its guard.
func TestLoadPath_GuardedViewInAnotherCase_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := writeSchemaDir(c, map[string]string{
		"1_a.sql": "CREATE VIEW v AS SELECT 1 AS x;\n",
		"2_b.sql": "CREATE VIEW IF NOT EXISTS V AS SELECT 2 AS y;\n",
	})

	db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: "clickhouse"})

	c.Assert(err, qt.IsNil)
	views := make([]string, 0, len(db.Views))
	for _, view := range db.Views {
		views = append(views, view.Name+": "+view.Body)
	}
	c.Assert(views, qt.DeepEquals, []string{"v: SELECT 1 AS x", "V: SELECT 2 AS y"})
}

func TestLoadPath_TableOwnerInALaterFile(t *testing.T) {
	for _, test := range []struct {
		name, first, second, wantView, wantMaterialized string
	}{
		{"view", "CREATE VIEW v AS SELECT 1 AS x;", "ALTER TABLE v OWNER TO bob;", "bob", ""},
		{"materialized view", "CREATE MATERIALIZED VIEW m AS SELECT 1 AS x;", "ALTER TABLE public.m OWNER TO bob;", "", "bob"},
		{"qualified", "CREATE VIEW app.v AS SELECT 1 AS x;", "ALTER TABLE app.v OWNER TO reporting;", "reporting", ""},
		{"case", `CREATE VIEW "Mixed" AS SELECT 1 AS x;`, `ALTER TABLE "Mixed" OWNER TO "Report Owner";`, "Report Owner", ""},
		{"current and earlier", "CREATE VIEW v AS SELECT 1 AS x;", "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS x; ALTER TABLE mv OWNER TO sue; ALTER TABLE v OWNER TO bob;", "bob", "sue"},
		{"path", "CREATE SCHEMA app; CREATE VIEW app.v AS SELECT 1 AS x;", "SET search_path TO app,public; ALTER TABLE v OWNER TO bob;", "bob", ""},
		{"a table hides a view", "CREATE TABLE app.v(id int); CREATE VIEW public.v AS SELECT 1 AS x;", "SET search_path TO app,public; ALTER TABLE v OWNER TO bob;", "", ""},
		{"table and sequence", "CREATE TABLE t(id int); CREATE SEQUENCE s; CREATE VIEW v AS SELECT 1 AS x;", "ALTER TABLE t OWNER TO CURRENT_USER; ALTER TABLE s OWNER TO bob;", "", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeSchemaDir(c, map[string]string{"01.sql": test.first + "\n", "02.sql": test.second + "\n"})
			db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: "postgres"})
			c.Assert(err, qt.IsNil)
			var view, materialized string
			for _, v := range db.Views {
				view += v.Owner
			}
			for _, v := range db.MaterializedViews {
				materialized += v.Owner
			}
			c.Assert(view, qt.Equals, test.wantView)
			c.Assert(materialized, qt.Equals, test.wantMaterialized)
		})
	}
}
