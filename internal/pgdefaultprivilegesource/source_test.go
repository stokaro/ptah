package pgdefaultprivilegesource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/annotation"
	"ptah.run/core/goschema"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/internal/pgdefaultprivilegesource"
	"ptah.run/internal/tableref"
)

var goOwners = must.Must(annotation.NewSet(pgdefaultprivilegesource.Annotations()))
var yamlOwners = must.Must(yamlext.NewSet(pgdefaultprivilegesource.YAML()))

func goSource(body string) string {
	return "package models\n\n" + body + "\ntype Privileges struct{}\n"
}

const annotationPrefix = `//ptah:schema:defaultprivilege for_role="owner" object_type="TABLES" grantee="reader"`
const yamlPrefix = "default_privileges:\n  reader:\n    for_role: owner\n    object_type: TABLES\n    grantee: reader\n"

func TestSources_PreservePrivilegesScopesAndComments(t *testing.T) {
	c := qt.New(t)
	fromGo, err := goschema.ParseSource(goOwners, "privileges.go", goSource(annotationPrefix+` schema="app" privileges="select,insert" grantable="select" revoked="delete" comment="Read and write" dialects="postgresql,cockroachdb"`))
	c.Assert(err, qt.IsNil)
	fromYAML, err := yamlschema.Parse(t.Context(), yamlOwners, []byte(yamlPrefix+"    schema: app\n    privileges: [select, insert]\n    grantable: select\n    revoked: delete\n    comment: Read and write\n    dialects: [postgresql, cockroachdb]\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(fromGo.FeatureObjects.Equal(fromYAML.FeatureObjects), qt.IsTrue)
	objects := must.Must(fromGo.FeatureObjects.All())
	c.Assert(objects, qt.HasLen, 1)
	c.Assert(objects[0].Targets, qt.DeepEquals, []string{"cockroachdb", "postgres"})
	c.Assert(must.Must(pgdefaultprivilege.IdentityOf(objects[0].Ref)), qt.DeepEquals, pgdefaultprivilege.Identity{Grantor: "owner", Schema: "app", ObjectType: "TABLES", Grantee: "reader"})
	c.Assert(objects[0].Value, qt.DeepEquals, &pgdefaultprivilege.Desired{Privileges: []pgdefaultprivilege.Grant{{Privilege: "INSERT"}, {Privilege: "SELECT", WithOption: true}}, Revoked: []string{"DELETE"}, Comment: "Read and write"})
	c.Assert(fromGo.FeatureCoverage.Lookup(pgdefaultprivilege.DefaultPrivilegeKind, objects[0].Ref).State, qt.Equals, schemaext.Complete)
	c.Assert(fromYAML.FeatureCoverage.Lookup(pgdefaultprivilege.DefaultPrivilegeKind, objects[0].Ref).State, qt.Equals, schemaext.Complete)
}

func TestSources_CombineIndependentDeclarations(t *testing.T) {
	c := qt.New(t)
	fromGo := must.Must(goschema.ParseSource(goOwners, "privileges.go", goSource(annotationPrefix+` privileges="SELECT"`+"\n"+annotationPrefix+` privileges="INSERT"`)))
	fromYAML := must.Must(yamlschema.Parse(t.Context(), yamlOwners, []byte(yamlPrefix+"    privileges: SELECT\n    grantable: SELECT\n  second:\n    for_role: owner\n    object_type: TABLES\n    grantee: reader\n    privileges: UPDATE\n")))
	merged, err := schemamodel.Merge(&fromGo, fromYAML)
	c.Assert(err, qt.IsNil)
	objects := must.Must(merged.FeatureObjects.All())
	c.Assert(objects, qt.HasLen, 1)
	c.Assert(objects[0].Value, qt.DeepEquals, &pgdefaultprivilege.Desired{Privileges: []pgdefaultprivilege.Grant{{Privilege: "INSERT"}, {Privilege: "SELECT", WithOption: true}, {Privilege: "UPDATE"}}})
	c.Assert(must.Must(pgdefaultprivilege.IdentityOf(objects[0].Ref)).Schema, qt.Equals, "")
}

func TestSources_RefuseInvalidDeclarations(t *testing.T) {
	tests := []struct{ name, goAttributes, yamlAttributes, wantErr string }{
		{name: "empty intent", wantErr: "requires privileges or revoked"},
		{name: "ungranted option", wantErr: "grantable privilege.*is not in privileges", goAttributes: ` privileges="SELECT" grantable="INSERT"`, yamlAttributes: "    privileges: SELECT\n    grantable: INSERT\n"},
		{name: "contradictory all", wantErr: "both granted and revoked", goAttributes: ` privileges="ALL" revoked="SELECT"`, yamlAttributes: "    privileges: ALL\n    revoked: SELECT\n"},
		{name: "unknown right", wantErr: "EXECUTE.*not valid on TABLES", goAttributes: ` privileges="EXECUTE"`, yamlAttributes: "    privileges: EXECUTE\n"},
		{name: "empty scope", wantErr: "names no dialect", goAttributes: ` privileges="SELECT" dialects=""`, yamlAttributes: "    privileges: SELECT\n    dialects: []\n"},
		{name: "unknown scope", wantErr: "names no supported dialect", goAttributes: ` privileges="SELECT" dialects="postgress"`, yamlAttributes: "    privileges: SELECT\n    dialects: postgress\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fromGo, err := goschema.ParseSource(goOwners, "privileges.go", goSource(annotationPrefix+test.goAttributes))
			c.Assert(err, qt.ErrorMatches, "(?s).*"+test.wantErr+".*")
			c.Assert(fromGo.FeatureObjects.IsZero(), qt.IsTrue)
			fromYAML, err := yamlschema.Parse(t.Context(), yamlOwners, []byte(yamlPrefix+test.yamlAttributes))
			c.Assert(err, qt.ErrorMatches, "(?s).*"+test.wantErr+".*")
			c.Assert(fromYAML, qt.IsNil)
		})
	}
}

// A schema is text an author typed. The schema keeps its bytes below, and
// "app " is another schema than app, so both readers refuse a bare schema with
// a space around it rather than name app with it.
func TestSources_FailurePathRefusesASpacedBareSchema(t *testing.T) {
	c := qt.New(t)

	fromGo, err := goschema.ParseSource(goOwners, "privileges.go", goSource(annotationPrefix+` schema="app " privileges="SELECT"`))

	c.Assert(err, qt.ErrorIs, tableref.ErrSpacedBareName)
	c.Assert(err, qt.ErrorMatches, `(?s).*schema attribute "app " begins or ends with white space.*`)
	c.Assert(fromGo.FeatureObjects.IsZero(), qt.IsTrue)

	fromYAML, err := yamlschema.Parse(t.Context(), yamlOwners, []byte(yamlPrefix+"    schema: \" app \"\n    privileges: SELECT\n"))

	c.Assert(err, qt.ErrorIs, tableref.ErrSpacedBareName)
	c.Assert(err, qt.ErrorMatches, `(?s).*schema name " app " begins or ends with white space.*`)
	c.Assert(fromYAML, qt.IsNil)
}

// The space around a schema written quoted is removed, and the schema inside
// the quotes keeps its bytes.
func TestSources_ReadAQuotedSchemaWithItsBytes(t *testing.T) {
	c := qt.New(t)
	fromGo := must.Must(goschema.ParseSource(goOwners, "privileges.go", goSource(annotationPrefix+` schema=" \"app \"" privileges="SELECT"`)))
	fromYAML := must.Must(yamlschema.Parse(t.Context(), yamlOwners, []byte(yamlPrefix+"    schema: ' \"app \" '\n    privileges: SELECT\n")))
	for _, db := range []schemamodel.Database{fromGo, *fromYAML} {
		objects := must.Must(db.FeatureObjects.All())
		c.Assert(objects, qt.HasLen, 1)
		c.Assert(must.Must(pgdefaultprivilege.IdentityOf(objects[0].Ref)).Schema, qt.Equals, "app ")
	}
}

func TestYAMLDefaultPrivilegesPublicSpelling(t *testing.T) {
	c := qt.New(t)
	const prefix = "default_privileges:\n  reader:\n    for_role: owner\n    object_type: TABLES\n    privileges: [SELECT]\n    grantee: "
	lower, err := yamlschema.Parse(t.Context(), yamlOwners, []byte(prefix+"public\n"))
	c.Assert(err, qt.IsNil)
	upper, err := yamlschema.Parse(t.Context(), yamlOwners, []byte(prefix+"PUBLIC\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(lower.FeatureObjects.Equal(upper.FeatureObjects), qt.IsTrue)
}
