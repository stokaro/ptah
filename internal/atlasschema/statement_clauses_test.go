package atlasschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/atlasschema"
)

func TestDiffStatementClausesByDialect(t *testing.T) {
	c := qt.New(t)
	cfg, err := projectconfig.ParseAtlas([]byte(`diff {
  add_column { if_not_exists = true }
  add_index { if_not_exists = true }
  drop_table { if_exists = true }
}
diff "postgres" {
  drop_table { cascade = true }
  add_table { if_not_exists = true }
  materialized { with_no_data = true }
}
env "dev" {
  diff {
    add_table { if_not_exists = false }
  }
  diff "postgres" {
    add_index { if_not_exists = false }
    materialized { with_no_data = false }
  }
}
`), "atlas.hcl", "dev")
	c.Assert(err, qt.IsNil)
	p := atlasschema.ProjectDiffPolicy(cfg)
	c.Assert(p.ForDialect("postgres").Clauses, qt.Equals, planext.StatementClauses{AddColumnIfNotExists: true, DropTableIfExists: true, DropTableCascade: true})
	c.Assert(p.ForDialect("sqlite").Clauses, qt.Equals, planext.StatementClauses{AddColumnIfNotExists: true, AddIndexIfNotExists: true, DropTableIfExists: true})
	err = p.ReviewOtherDialects(nil, &difftypes.SchemaDiff{}, "sqlite", capability.Capabilities{})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, "diff.add_column.if_not_exists")
}
