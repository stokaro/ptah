package viewrename_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/viewrename"
)

// changed is a diff that replaces the view V.
func changed(held, declared string, changes ...string) *difftypes.SchemaDiff {
	view := difftypes.ViewDiff{ViewName: "V", PreviousBody: held, Desired: schemamodel.View{Name: "V", Body: declared}, Changes: map[string]string{"body": held + " -> " + declared}}
	for _, change := range changes {
		view.Changes[change] = "a -> b"
	}
	return &difftypes.SchemaDiff{ViewsModified: []difftypes.ViewDiff{view}}
}

func TestReport_NamesAViewWhoseColumnsAreRenamed(t *testing.T) {
	const advice = "; a schema file that an earlier version of Ptah wrote leaves the names out, so inspect the database again if the change is not meant\n"
	materialized := &difftypes.SchemaDiff{MaterializedViewsModified: []difftypes.MaterializedViewDiff{{ViewName: "M", PreviousBody: "SELECT a AS x FROM t",
		Desired: schemamodel.MaterializedView{Name: "M", Body: "SELECT a FROM t"}, Changes: map[string]string{"body": "..."}}}}
	tests := []struct {
		name, dialect string
		diff          *difftypes.SchemaDiff
		want          string
	}{
		{name: "names left out", dialect: "oracle", diff: changed("SELECT id AS X, b AS Y FROM t", "SELECT id, b\nFROM t"),
			want: "warning: view V changes in nothing but the names of its columns, from (X, Y) to (id, b)" + advice},
		{name: "an expression without a name", dialect: "sqlserver", diff: changed("SELECT COUNT(*) AS n FROM t", "SELECT COUNT(*) FROM t"),
			want: "warning: view V changes in nothing but the names of its columns, from (n) to (COUNT(*))" + advice},
		{name: "a materialized view", dialect: "oracle", diff: materialized,
			want: "warning: materialized view M changes in nothing but the names of its columns, from (x) to (a)" + advice},
		{name: "a query as MySQL stores it", dialect: "mysql", diff: changed("select count(0) AS `c` from `t`", "select count(0) AS `COUNT(*)` from `t`"),
			want: "warning: view V changes in nothing but the names of its columns, from (`c`) to (`COUNT(*)`)" + advice},
		{name: "SQLite", dialect: "sqlite", diff: changed(`SELECT id AS "the id" FROM t`, "SELECT id FROM t"),
			want: `warning: view V changes in nothing but the names of its columns, from ("the id") to (id)` + advice},
		{name: "a WITH clause", dialect: "oracle", diff: changed("WITH w AS (SELECT a FROM t) SELECT a AS n FROM w", "WITH w AS (SELECT a FROM t) SELECT a FROM w"),
			want: "warning: view V changes in nothing but the names of its columns, from (n) to (a)" + advice},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out strings.Builder
			viewrename.Report(&out, test.diff, test.dialect)
			c.Assert(out.String(), qt.Equals, test.want)
		})
	}
}

func TestReport_SaysNothing(t *testing.T) {
	tests := []struct {
		name, dialect string
		diff          *difftypes.SchemaDiff
	}{
		{name: "another query", dialect: "oracle", diff: changed("SELECT id AS x FROM t", "SELECT id FROM t WHERE id > 0")},
		{name: "another expression", dialect: "oracle", diff: changed("SELECT id AS x FROM t", "SELECT b AS y FROM t")},
		{name: "another change beside it", dialect: "oracle", diff: changed("SELECT id AS x FROM t", "SELECT id FROM t", "check_option")},
		{name: "a query it cannot read", dialect: "oracle", diff: changed("SELECT * FROM t", "SELECT id FROM t")},
		{name: "no held query", dialect: "oracle", diff: changed("", "SELECT id FROM t")},
		{name: "MariaDB, which writes the list into the query", dialect: "mariadb", diff: changed("select `t`.`id` AS `x` from `t`", "select `t`.`id` AS `id` from `t`")},
		{name: "a server that keeps the names in the query", dialect: "postgres", diff: changed("SELECT id AS x FROM t", "SELECT id FROM t")},
		{name: "no change", dialect: "oracle", diff: &difftypes.SchemaDiff{}},
		{name: "no diff", dialect: "oracle"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out strings.Builder
			viewrename.Report(&out, test.diff, test.dialect)
			viewrename.Report(nil, test.diff, test.dialect)
			c.Assert(out.String(), qt.Equals, "")
		})
	}
}
