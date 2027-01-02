package atlasreport_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/chsource"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/dialect/mysql/mysqlsource"
	"ptah.run/dialect/postgres/pgroutine"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/feature/oratype"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpublication"
	"ptah.run/feature/pgtype"
	"ptah.run/feature/synonym"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/chserversource"
	"ptah.run/internal/mssqlstorage"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/pgsettings"
)

// `schema inspect` has two HCL output modes and both have to carry the
// document's coverage record. Split/write applies the SAME block suppression
// and writes the same objects out of the document, and it drops the three
// `// ptah:not-described` lines that say so unless they are put back, because
// every member is rebuilt from a parsed block and a leading comment belongs to
// no block.
//
// Measured on PostgreSQL 17.10 against a database holding an unreferenced
// `pgcrypto`, a standalone `ticket_seq` and an RLS policy `ticket_read`,
// without those lines:
//
//	inspect --format '{{ hcl . | split "schema" | write "out" }}'   exit 0
//	grep -rn ptah:not-described out                                 no match
//	schema apply --url <same db> --to file://out/public.hcl --auto-approve
//	                                                                exit 0
//	pg_extension pgcrypto        1 -> 0
//	pg_class     ticket_seq      1 -> 0
//	pg_policy    ticket_read     1 -> 0
//
// The objects are destroyed by inspecting a database and applying its own
// output back to it -- the round trip stokaro/ptah#1276 exists to prevent, one
// `--format` away from the path the single-document tests cover.

// TestSplitCarriesTheCoverageRecordIntoEveryMember pins the fix in the
// direction that matters: EVERY member, not the first one. `write` drops the
// members on the filesystem and the next process is handed one of them by path,
// so a record carried by a sibling is a record that is not there.
func TestSplitCarriesTheCoverageRecordIntoEveryMember(t *testing.T) {
	tests := []struct {
		name      string
		format    string
		wantFiles []string
	}{
		{
			name:      "split by schema",
			format:    `{{ hcl . | split "schema" }}`,
			wantFiles: []string{"public.hcl"},
		},
		{
			name:      "split by object, the default",
			format:    `{{ hcl . | split }}`,
			wantFiles: []string{"schemas/public.hcl", "tables/public_ticket.hcl"},
		},
		{
			name:      "split by type",
			format:    `{{ hcl . | split "type" }}`,
			wantFiles: []string{"schemas.hcl", "tables.hcl"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			output, err := atlasreport.RenderSchemaInspect(test.format, coverageSplitReport(c))

			c.Assert(err, qt.IsNil)
			members := txtarMembers(output.Text)
			c.Assert(memberPaths(members), qt.DeepEquals, test.wantFiles)
			for path, data := range members {
				c.Assert(leadingCommentLines(data), qt.DeepEquals, []string{
					"// ptah:not-described extension reason=suppressed provenance=defaulted",
					"// ptah:not-described policy reason=suppressed provenance=defaulted",
					"// ptah:not-described sequence reason=suppressed provenance=defaulted",
				}, qt.Commentf("member %s", path))
			}
		})
	}
}

// TestSplitMembersDecodeBackToTheRecordTheDocumentDeclared closes the loop the
// directives exist for. A member is read by a different process through
// [coverage.DecodeHeader], so carrying the right TEXT is only half of it: the
// text has to decode to the same set the single-document render declares, and
// it has to sit in the leading comment header, which is the only place that
// decoder looks.
func TestSplitMembersDecodeBackToTheRecordTheDocumentDeclared(t *testing.T) {
	c := qt.New(t)

	whole, err := atlasreport.RenderSchemaInspect(`{{ hcl . }}`, coverageSplitReport(c))
	c.Assert(err, qt.IsNil)
	wholeDB, err := atlashcl.ParseWithOptions(t.Context(), []byte(whole.Text), "inspect.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(wholeDB.NotDescribed, qt.DeepEquals, suppressedBlocks(
		coverage.Extension, coverage.Policy, coverage.Sequence,
	))

	split, err := atlasreport.RenderSchemaInspect(`{{ hcl . | split }}`, coverageSplitReport(c))
	c.Assert(err, qt.IsNil)

	for path, data := range txtarMembers(split.Text) {
		t.Run(path, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlashcl.ParseWithOptions(t.Context(), []byte(data), path, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(got.NotDescribed, qt.DeepEquals, wholeDB.NotDescribed)
			c.Assert(got.FeatureCoverage.Equal(wholeDB.FeatureCoverage), qt.IsTrue)
		})
	}
}

// TestSplitWritePlansTheRecordIntoEveryExportedFile measures the deliverable
// rather than the rendered archive text: `write` is the step that makes each
// member an independently consumable desired state, and its planned file
// contents are exactly the bytes `schema apply --to file://out/public.hcl`
// later reads.
func TestSplitWritePlansTheRecordIntoEveryExportedFile(t *testing.T) {
	c := qt.New(t)

	output, err := atlasreport.RenderSchemaInspect(
		`{{ hcl . | split | write "out" }}`, coverageSplitReport(c),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(len(output.Files) >= 2, qt.IsTrue)
	for _, file := range output.Files {
		t.Run(file.Path, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(file.Dir, qt.Equals, "out")
			got, err := atlashcl.ParseWithOptions(t.Context(), []byte(file.Data), file.Path, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil)
			c.Assert(got.NotDescribed, qt.DeepEquals, suppressedBlocks(
				coverage.Extension, coverage.Policy, coverage.Sequence,
			))
		})
	}
}

// Keeping all common objects cannot grant knowledge of an unenrolled feature.
// The only claims a member makes are the ones every HCL document makes by its
// format, see withHCLBlockCoverage.
func TestSplitWithoutCommonLimitsKeepsUnknownFeatureNamespaces(t *testing.T) {
	c := qt.New(t)

	output, err := atlasreport.RenderSchemaInspect(`{{ hcl . | split "type" }}`, sampleSchemaInspectReport(c))

	c.Assert(err, qt.IsNil)
	for path, data := range txtarMembers(output.Text) {
		c.Assert(leadingCommentLines(data), qt.HasLen, 0, qt.Commentf("member %s", path))
		parsed, err := atlashcl.ParseWithOptions(t.Context(), []byte(data), path, atlashcl.Options{HCL: builtintest.Runtime().HCL()})
		c.Assert(err, qt.IsNil)
		want := withHCLBlockCoverage(c, schemaext.Coverage{})
		c.Assert(parsed.FeatureCoverage.KindRecords(), qt.DeepEquals, want.KindRecords())
		c.Assert(parsed.FeatureCoverage.Equal(want), qt.IsTrue)
	}
}

// withHCLBlockCoverage adds the claims every HCL document makes by its
// format: it has a block for each TimescaleDB model, each SQL Server extended
// property, partition function and partition scheme, each synonym and each
// PostgreSQL range type, so a document
// without one describes a database without one, and it describes PostgreSQL
// row-level security. The account a document carries must survive beside them
// unchanged.
func withHCLBlockCoverage(c *qt.C, known schemaext.Coverage) schemaext.Coverage {
	c.Helper()
	combined, err := known.Combine(must.Must(tsschema.CompleteCoverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	properties := must.Must(mssqlproperty.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	combined, err = combined.Combine(properties)
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(oratype.CompleteCoverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	// It describes every index's MySQL block size, which it cannot spell.
	combined, err = combined.Combine(must.Must(mysqlsource.BlockSizeCoverage()))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(mysqlsource.PartitionCoverage()))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(mysqlsecondary.Coverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgobjects.Coverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgsettings.Coverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgpolicy.CompleteCoverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgextension.CompleteCoverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgdefaultprivilege.CompleteCoverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgpublication.CompleteCoverage(schemaext.Desired)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgaggregate.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(chserversource.ProfileCoverage()))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(chserversource.CollectionCoverage()))
	c.Assert(err, qt.IsNil)
	// Every table block can state the SQLite options, strict and
	// without_rowid.
	combined, err = combined.Combine(must.Must(sqlitetable.OptionsCoverage()))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgroutine.PropertiesCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgtable.PersistenceCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgtable.PartitionCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgtable.ExclusionCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(pgtable.DeleteColumnsCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(chsource.RefreshCoverage()))
	c.Assert(err, qt.IsNil)
	combined, err = combined.Combine(must.Must(chsource.RowPolicyCoverage()))
	c.Assert(err, qt.IsNil)
	// Every column block states its ClickHouse codec and TTL.
	combined, err = combined.Combine(must.Must(chschema.ColumnCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
	c.Assert(err, qt.IsNil)
	// It has a block for each SQL Server partition function and scheme.
	combined, err = combined.Combine(must.Must(mssqlstorage.HCLCoverage()))
	c.Assert(err, qt.IsNil)
	// Every user type block is read whole.
	for _, kind := range pgtype.Kinds() {
		combined, err = combined.Combine(must.Must(pgtype.Coverage(kind, schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)))
		c.Assert(err, qt.IsNil)
	}
	return combined
}

// TestSplitCarriesTheRecordWithSQLCommentSyntax pins the comment spelling per
// format. The directive grammar is shared across HCL and SQL on purpose, and a
// member written with the wrong marker is a member whose record no reader sees
// -- the same silent loss, one character wide.
func TestSplitCarriesTheRecordWithSQLCommentSyntax(t *testing.T) {
	c := qt.New(t)
	sqlText := "-- ptah:not-described sequence\n\nCREATE TABLE users (id int);\nCREATE TABLE posts (id int);\n"
	format := fmt.Sprintf(`{{ %q | split "type" }}`, sqlText)

	output, err := atlasreport.RenderSchemaInspect(format, sampleSchemaInspectReport(c))

	c.Assert(err, qt.IsNil)
	members := txtarMembers(output.Text)
	c.Assert(memberPaths(members), qt.DeepEquals, []string{"tables.sql"})
	for path, data := range members {
		got, err := coverage.DecodeHeader(data, coverage.Vocabulary{}, nil)
		c.Assert(err, qt.IsNil)
		c.Assert(got, qt.DeepEquals, coverage.Set{}.WithKind(coverage.Sequence), qt.Commentf("member %s", path))
	}
}

func TestSplitCarriesTheCoverageRecordInAnEmptySQLExport_HappyPath(t *testing.T) {
	for _, mode := range []string{"object", "schema", "type"} {
		t.Run(mode, func(t *testing.T) {
			c := qt.New(t)
			report := newInspectReport(c,
				&schemamodel.Database{NotDescribed: coverage.Set{}.WithKind(coverage.Sequence)},
				&catalog.Database{},
				catalog.ServerInfo{Dialect: platform.Postgres, Schema: "public"},
				nil,
				atlasreport.SchemaInspectReportOptions{},
			)
			stdout, err := atlasreport.RenderSchemaInspect(`{{ sql . }}`, report)
			c.Assert(err, qt.IsNil)
			c.Assert(stdout.Text, qt.Contains, "-- ptah:not-described sequence")

			exported, err := atlasreport.RenderSchemaInspect(
				fmt.Sprintf(`{{ sql . | split %q | write "out" }}`, mode), report,
			)

			c.Assert(err, qt.IsNil)
			c.Assert(exported.Files, qt.DeepEquals, []atlasreport.SchemaInspectFile{
				{Dir: "out", Path: "main.sql", Data: stdout.Text},
			})
		})
	}
}

// TestSplitRefusesAMalformedRecordRatherThanDroppingIt keeps the closed-list
// promise across the split boundary. A directive this build cannot parse must
// not be silently discarded on the way into a member, because a record nothing
// understands reads as no record at all and the absence it protects becomes a
// removal.
func TestSplitRefusesAMalformedRecordRatherThanDroppingIt(t *testing.T) {
	c := qt.New(t)
	format := fmt.Sprintf(`{{ %q | split }}`, "// ptah:not-described wibble\n\nschema \"public\" {}\n")

	output, err := atlasreport.RenderSchemaInspect(format, sampleSchemaInspectReport(c))

	c.Assert(err, qt.ErrorMatches, `template: format:.*unknown coverage kind "wibble".*`)
	c.Assert(output.Text, qt.Equals, "")
}

// coverageSplitReport is an inspected PostgreSQL database carrying one of every
// block type the compatibility surface omits, so the render is in omit mode and
// declares the record the split has to carry.
func coverageSplitReport(c *qt.C) *atlasreport.SchemaInspectReport {
	return newInspectReport(c,
		&schemamodel.Database{
			Schemas: []schemamodel.Schema{{Name: "public"}},
			Tables:  []schemamodel.Table{{StructName: "Ticket", Name: "ticket", Schema: "public"}},
			Fields: []schemamodel.Field{
				{StructName: "Ticket", Name: "id", Type: "INTEGER", Primary: true},
			},
			FeatureObjects:  must.Must(schemaext.NewObjects(must.Must(pgextension.DesiredObject(pgextension.Ref("pgcrypto"), pgextension.DesiredExtension{IfNotExists: true})))),
			FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Desired)),
			Sequences:       []schemamodel.Sequence{{Name: "ticket_seq", Schema: "public"}},
			RLSPolicies: []schemamodel.RLSPolicy{
				{Name: "ticket_read", Table: "ticket", PolicyFor: "SELECT", UsingExpression: "true"},
			},
		},
		&catalog.Database{},
		catalog.ServerInfo{Dialect: platform.Postgres, Schema: "public"},
		nil,
		// The run did not choose its own scope, so the SQL format would leave the
		// schema row out. These cases render HCL and split it, which carries the
		// schema block either way; the value is the connected-schema one the
		// fixture represents.
		atlasreport.SchemaInspectReportOptions{OmitAtlasRefusedBlocks: true},
	)
}

// txtarMembers reads a rendered split archive back into path -> content.
func txtarMembers(archive string) map[string]string {
	members := make(map[string]string)
	var path string
	var body strings.Builder
	flush := func() {
		if path != "" {
			members[path] = body.String()
		}
		body.Reset()
	}
	for line := range strings.SplitSeq(archive, "\n") {
		name, isHeader := txtarMemberName(line)
		if isHeader {
			flush()
			path = name
			continue
		}
		body.WriteString(line + "\n")
	}
	flush()
	return members
}

func txtarMemberName(line string) (string, bool) {
	rest, ok := strings.CutPrefix(line, "-- ")
	if !ok {
		return "", false
	}
	name, ok := strings.CutSuffix(rest, " --")
	return name, ok
}

func memberPaths(members map[string]string) []string {
	paths := make([]string, 0, len(members))
	for path := range members {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	return paths
}

// leadingCommentLines returns EVERY comment line of a document's leading
// header, verbatim, not only the ones that parse as directives.
//
// Every, because the empty-record row asserts the split adds nothing at all: a
// helper that skipped over comments it did not recognize would pass a member
// carrying an unrelated line the split had invented.
func leadingCommentLines(document string) []string {
	var lines []string
	for line := range strings.SplitSeq(document, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if !strings.HasPrefix(trimmed, "//") && !strings.HasPrefix(trimmed, "#") && !strings.HasPrefix(trimmed, "--") {
			break
		}
		lines = append(lines, trimmed)
	}
	return lines
}

// suppressedBlocks is the record the compatibility renderer makes for the block
// types it omits: they are left out by a policy that is on unless something
// turns it off, and the record says so rather than only that they are absent.
// Spelling it out here is what proves the reason survived the boundary this
// test crosses (stokaro/ptah#1346).
func suppressedBlocks(kinds ...coverage.Kind) coverage.Set {
	var set coverage.Set
	for _, kind := range kinds {
		set = set.With(coverage.Object{
			Kind:       kind,
			Reason:     coverage.SuppressedByPolicy,
			Provenance: coverage.Defaulted,
		})
	}
	return set
}
