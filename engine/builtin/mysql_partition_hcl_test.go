package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/mysqlpartition"
	"ptah.run/internal/sqlschema"
)

func TestMySQLPartitionHCL(t *testing.T) {
	runtime := must.Must(builtin.New())
	for _, row := range []struct{ name, dialect, sql, hcl string }{
		{"range", "mysql", "RANGE ((id + 1)) (PARTITION p0 VALUES LESS THAN (101) COMMENT 'year''s first', PARTITION pmax VALUES LESS THAN MAXVALUE)", `
 type = RANGE
 by { expr = "(id + 1)" }
 partition "p0" {
  values_less_than = ["101"]
  comment = "year's first"
 }
 partition "pmax" { values_less_than = ["MAXVALUE"] }
`},
		{"list", "mariadb", "LIST COLUMNS (id) (PARTITION p0 VALUES IN (1, 2))", `
 type = LIST
 columns = [column.id]
 partition "p0" { values_in = ["1", "2"] }
`},
		{"hash", "mysql", "LINEAR HASH (id) PARTITIONS 3", `
 type = HASH
 linear = true
 by { expr = "id" }
 partitions = 3
`},
		{"key", "mariadb", "KEY (id) (PARTITION p0 COMMENT 'hot', PARTITION p1)", `
 type = KEY
 columns = [column.id]
 partition "p0" { comment = "hot" }
 partition "p1" {}
`},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			db, _, err := sqlschema.ReadWith(t.Context(), []byte("CREATE TABLE t (id int) PARTITION BY "+row.sql+";"), row.dialect, nil, sqlschema.Options{Owners: runtime.SQL(), Vocabulary: runtime.CoverageVocabulary(), Relations: runtime})
			c.Assert(err, qt.IsNil)
			rendered, err := atlashclrender.Render(&db, atlashclrender.Options{HCL: runtime.HCL(), Dialect: row.dialect})
			c.Assert(err, qt.IsNil)
			c.Assert(rendered.Diagnostics, qt.HasLen, 0)
			c.Assert(string(rendered.Data), qt.Contains, "partition {")
			for _, data := range [][]byte{rendered.Data, []byte("table \"t\" {\n column \"id\" { type = int }\n partition {\n" + row.hcl + "\n }\n}")} {
				parsed, err := atlashcl.ParseWithOptions(t.Context(), data, "schema.hcl", atlashcl.Options{HCL: runtime.HCL(), Dialect: row.dialect})
				c.Assert(err, qt.IsNil, qt.Commentf("%s", data))
				v, found, err := schemaext.FacetAs[*mysqlschema.DesiredPartition](parsed.Tables[0].Facets, mysqlschema.PartitionKind)
				c.Assert(err, qt.IsNil)
				c.Assert(found, qt.IsTrue)
				want := must.Must(mysqlpartition.Parse(row.sql))
				c.Assert(mysqlpartition.Comparable(mysqlschema.Partitioning(*v)), qt.DeepEquals, mysqlpartition.Comparable(want))
			}
		})
	}
}
