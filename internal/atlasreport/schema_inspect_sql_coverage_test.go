package atlasreport_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// roleOnAnotherHost is the record the MySQL reader makes for a role on a host
// other than %, which no declaration can name.
var roleOnAnotherHost = coverage.Object{
	Kind: coverage.Role, Name: "r@localhost", Reason: coverage.Unsupported, Provenance: coverage.Observed,
}

// inspectedRoleSchema is a MySQL description holding the role k and a table,
// with what it does not describe.
func inspectedRoleSchema(notDescribed coverage.Set) *schemamodel.Database {
	return &schemamodel.Database{
		Tables:       []schemamodel.Table{{StructName: "t", Name: "t"}},
		Fields:       []schemamodel.Field{{StructName: "t", Name: "id", Type: "INT", Primary: true}},
		NotDescribed: notDescribed,
	}
}

// marshalInspectedSQL renders schema as `schema inspect --format sql` does on
// MySQL.
func marshalInspectedSQL(c *qt.C, schema *schemamodel.Database, indent ...string) (string, error) {
	c.Helper()
	report := newInspectReport(c, schema, &catalog.Database{},
		catalog.ServerInfo{Dialect: platform.MySQL, Capabilities: capability.ForDialect(platform.MySQL)}, nil,
		atlasreport.SchemaInspectReportOptions{})
	return report.MarshalSQL(indent...)
}

// The SQL document carries the description's record of what it does not
// describe, as the HCL document does, ahead of the statements, and the
// indented document keeps it at the start. The SQL schema reader reads the
// record back. Without it, a MySQL role on a host other than % was gone from
// `schema inspect --format sql` with no word (stokaro/ptah#7186).
func TestSchemaInspectSQLCarriesTheCoverageRecord_HappyPath(t *testing.T) {
	c := qt.New(t)
	schema := inspectedRoleSchema(coverage.Set{}.With(roleOnAnotherHost))

	sql, err := marshalInspectedSQL(c, schema)
	indented, indentErr := marshalInspectedSQL(c, schema, "  ")

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "-- ptah:not-described role reason=unsupported provenance=observed \"r@localhost\"\n\n"+
		"CREATE TABLE `t` (\n  `id` INT PRIMARY KEY\n);\n\n")
	c.Assert(indentErr, qt.IsNil)
	c.Assert(indented, qt.Matches, `(?s)-- ptah:not-described role reason=unsupported provenance=observed "r@localhost"\n\nCREATE TABLE .*`)
	read, _, err := sqlschema.ReadWith(c.Context(), []byte(sql), platform.MySQL, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	c.Assert(read.NotDescribed, qt.DeepEquals, coverage.Set{}.With(roleOnAnotherHost))
}

// The control: a description that leaves nothing out writes no header, so
// the document of every complete read keeps its bytes.
func TestSchemaInspectSQLWritesNoHeaderForACompleteRead_HappyPath(t *testing.T) {
	c := qt.New(t)

	sql, err := marshalInspectedSQL(c, inspectedRoleSchema(coverage.Set{}))

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "CREATE TABLE `t` (\n  `id` INT PRIMARY KEY\n);\n\n")
}

// A record of a kind the coverage vocabulary cannot name refuses the
// document, as it refuses the HCL one: left out, the record would be the
// silence it exists to prevent.
func TestSchemaInspectSQLCarriesTheCoverageRecord_FailurePath(t *testing.T) {
	c := qt.New(t)
	schema := inspectedRoleSchema(coverage.Set{Objects: []coverage.Object{{Kind: "no-such-kind", Name: "x"}}})

	sql, err := marshalInspectedSQL(c, schema)

	c.Assert(err, qt.ErrorMatches, `render SQL: the document records no-such-kind as not described, which the coverage vocabulary cannot name: .*`)
	c.Assert(sql, qt.Equals, "")
}
