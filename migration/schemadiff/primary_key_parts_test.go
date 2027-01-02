package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// declaredKeyTable reads one CREATE TABLE of a schema file for dialect.
func declaredKeyTable(c *qt.C, dialect, source string) *schemamodel.Database {
	c.Helper()
	declared, _, err := sqlschema.ReadWith(c.Context(), []byte(source), dialect, nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	return &declared
}

// The direction of a key column and the length of its prefix are compared on
// the engines that report them. A key renamed in place is the key it was.
func TestCompareWithDialect_PrimaryKeyPartsAgree(t *testing.T) {
	tests := []struct {
		name, dialect, held, desired string
		wantAdded                    []string
	}{
		{
			name: "the same direction on SQL Server", dialect: "sqlserver",
			held:    "CREATE TABLE t (a int NOT NULL, b int NOT NULL, CONSTRAINT k PRIMARY KEY (a, b DESC));",
			desired: "CREATE TABLE t (a int NOT NULL, b int NOT NULL, CONSTRAINT k PRIMARY KEY (a ASC, b DESC));",
		},
		{
			name: "another name on SQL Server", dialect: "sqlserver",
			held:      "CREATE TABLE t (a int NOT NULL, b int NOT NULL, CONSTRAINT k PRIMARY KEY (a, b DESC));",
			desired:   "CREATE TABLE t (a int NOT NULL, b int NOT NULL, CONSTRAINT k2 PRIMARY KEY (a, b DESC));",
			wantAdded: []string{"k2"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			live, err := goschematodb.ToDBSchema(c.Context(), declaredKeyTable(c, test.dialect, test.held), test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDialect(c.Context(), declaredKeyTable(c, test.dialect, test.desired), live, test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, test.wantAdded)
		})
	}
}

// No plan replaces a key for its parts, so a difference in them is refused
// with the key the database holds, in the words a schema file takes.
func TestCompareWithDialect_PrimaryKeyParts_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, held, desired, want string
	}{
		{
			name: "a direction on SQL Server", dialect: "sqlserver",
			held:    "CREATE TABLE t (a int NOT NULL, b int NOT NULL, CONSTRAINT k PRIMARY KEY (a, b));",
			desired: "CREATE TABLE t (a int NOT NULL, b int NOT NULL, CONSTRAINT k PRIMARY KEY (a, b DESC));",
			want:    `.*changing the primary key of "t" .*the database holds PRIMARY KEY \(a, b\), .*`,
		},
		{
			name: "a prefix and a direction on MySQL", dialect: "mysql",
			held:    "CREATE TABLE t (a varchar(50), b int, PRIMARY KEY (a(10), b DESC));",
			desired: "CREATE TABLE t (a varchar(50), b int, PRIMARY KEY (a(20), b DESC));",
			want:    `.*changing the primary key of "t" .*the database holds PRIMARY KEY \(a\(10\), b DESC\), .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			live, err := goschematodb.ToDBSchema(c.Context(), declaredKeyTable(c, test.dialect, test.held), test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDialect(c.Context(), declaredKeyTable(c, test.dialect, test.desired), live, test.dialect, builtintest.Runtime())

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(diff, qt.IsNil)
		})
	}
}
