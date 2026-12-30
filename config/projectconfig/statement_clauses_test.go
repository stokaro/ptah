package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
)

func TestDiffStatementClauses(t *testing.T) {
	c := qt.New(t)
	atlas, err := projectconfig.ParseAtlas([]byte(`diff {
  add_table { if_not_exists = true }
  add_column { if_not_exists = true }
  add_index { if_not_exists = true }
  drop_table {
    if_exists = true
    cascade = true
  }
  materialized { with_no_data = true }
}
diff "postgres" {
  drop_table { cascade = false }
  materialized { with_no_data = false }
}
env "dev" {}`), "atlas.hcl", "dev")
	c.Assert(err, qt.IsNil)
	native, err := projectconfig.LoadPtahFile(writeOnlineAlterConfig(c, t, `diff:
  add_table:
    if_not_exists: true
  add_column:
    if_not_exists: true
  add_index:
    if_not_exists: true
  drop_table:
    if_exists: true
    cascade: true
  materialized:
    with_no_data: true
`), "")
	c.Assert(err, qt.IsNil)
	want := planext.StatementClauses{AddTableIfNotExists: true, AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true, DropTableCascade: true, MaterializedWithNoData: true}
	c.Assert(atlas.Diff.StatementClauses(), qt.Equals, want)
	c.Assert(native.Diff.StatementClauses(), qt.Equals, want)
	want.DropTableCascade = false
	want.MaterializedWithNoData = false
	c.Assert(atlas.Diff.ForDialect("postgres").StatementClauses(), qt.Equals, want)
}

func TestDiffStatementClausesFailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := projectconfig.ParseAtlas([]byte("diff {\n  add_index { if_not_exists = 7 }\n}"), "atlas.hcl", "")
	c.Assert(err, qt.IsNotNil)
	_, err = projectconfig.LoadPtahFile(writeOnlineAlterConfig(c, t, "diff:\n  drop_table:\n    cascades: true\n"), "")
	c.Assert(err, qt.IsNotNil)
}
