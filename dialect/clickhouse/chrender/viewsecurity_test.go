package chrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/renderer"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chrender"
	"ptah.run/dialect/clickhouse/chschema"
)

func TestRenderViewSecurityProbe(t *testing.T) {
	bob := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}
	tests := []struct {
		name  string
		probe chast.ProbeViewSecurity
		want  []string
	}{
		{
			name: "the clause", probe: chast.ProbeViewSecurity{Security: bob},
			want: []string{
				"DROP VIEW IF EXISTS `_ptah_view_security_probe`;",
				"CREATE VIEW `_ptah_view_security_probe` DEFINER = `bob` SQL SECURITY DEFINER AS SELECT 1 AS probe;",
				"DROP VIEW IF EXISTS `_ptah_view_security_probe`;",
			},
		},
		{
			name: "the rights of a refreshable view", probe: chast.ProbeViewSecurity{Database: "my`db", Security: bob, RefreshEngine: "MergeTree"},
			want: []string{
				"DROP VIEW IF EXISTS `my``db`.`_ptah_view_security_probe`;",
				"CREATE MATERIALIZED VIEW `my``db`.`_ptah_view_security_probe` REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() " +
					"EMPTY DEFINER = `bob` SQL SECURITY DEFINER AS SELECT 1 AS probe;",
				"DROP VIEW IF EXISTS `my``db`.`_ptah_view_security_probe`;",
			},
		},
		{
			name: "a refreshable view without a clause", probe: chast.ProbeViewSecurity{RefreshEngine: "MergeTree"},
			want: []string{
				"DROP VIEW IF EXISTS `_ptah_view_security_probe`;",
				"CREATE MATERIALIZED VIEW `_ptah_view_security_probe` REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY AS SELECT 1 AS probe;",
				"DROP VIEW IF EXISTS `_ptah_view_security_probe`;",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := must.Must(chrender.Registry()).Render(renderer.ExtensionContext{Target: "clickhouse"}, ast.StatementExtension, &test.probe)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
