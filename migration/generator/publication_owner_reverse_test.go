package generator_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgpublication"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// statementLines are the lines of script that are not comments, each without
// its semicolon. A publication statement is one line, and the annotated style
// writes a warning and a rollback note above some of them.
func statementLines(script string) []string {
	var lines []string
	for line := range strings.SplitSeq(script, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" && !strings.HasPrefix(trimmed, "--") {
			lines = append(lines, strings.TrimSuffix(trimmed, ";"))
		}
	}
	return lines
}

// TestPlanBidirectionalSchemaDiff_GivesARebuiltPublicationBackBothWays makes
// feed, a list of tables the superuser keeper owns, FOR ALL TABLES, with no
// owner declared, in a database migrator reads. Each direction drops the
// publication, creates it again in the form it leaves and gives it back to
// keeper: the forward plan restores the owner the read reported, and the
// rollback the owner the publication had before the plan (stokaro/ptah#7601).
func TestPlanBidirectionalSchemaDiff_GivesARebuiltPublicationBackBothWays(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, _ := must.Must2(sqlschema.ReadWith(c.Context(), []byte("CREATE PUBLICATION feed FOR ALL TABLES;"), platform.Postgres, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()}))
	feed := pgpublication.ObservedPublication{Tables: []pgpublication.Member{{Schema: "public", Table: "orders"}},
		Publish: pgpublication.PublishOperations(), Owner: "keeper"}
	current := &catalog.Database{
		FeatureObjects:  must.Must(schemaext.NewObjects(must.Must(pgpublication.ObservedObject(pgpublication.Ref("feed"), feed)))),
		FeatureCoverage: must.Must(pgpublication.CompleteCoverage(schemaext.Observed)),
		Roles:           []catalog.Role{{Name: "keeper", Superuser: true}},
		ConnectedRole:   "migrator",
	}
	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), &desired, current, platform.Postgres, runtime))

	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: current, Dialect: platform.Postgres,
	})

	c.Assert(err, qt.IsNil)
	caps := capability.ForDialect(platform.Postgres)
	forward := must.Must(builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Forward.Nodes...))
	reverse := must.Must(builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Reverse.Nodes...))
	c.Assert(statementLines(forward), qt.DeepEquals, []string{
		`DROP PUBLICATION "feed"`, `CREATE PUBLICATION "feed" FOR ALL TABLES`, `ALTER PUBLICATION "feed" OWNER TO "keeper"`,
	}, qt.Commentf("%s", forward))
	c.Assert(statementLines(reverse), qt.DeepEquals, []string{
		`DROP PUBLICATION "feed"`, `CREATE PUBLICATION "feed" FOR TABLE ONLY "public"."orders"`, `ALTER PUBLICATION "feed" OWNER TO "keeper"`,
	}, qt.Commentf("%s", reverse))
}
