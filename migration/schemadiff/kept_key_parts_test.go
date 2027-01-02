package schemadiff_test

import (
	"bytes"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/rundiag"
	"ptah.run/migration/schemadiff"
)

// keyInYAML declares the columns id and s with the key over id, and the columns
// extra names beside them. YAML has no word for a direction or a prefix length.
func keyInYAML(c *qt.C, key string, extra ...string) *schemamodel.Database {
	c.Helper()
	document := "tables:\n  T:\n    name: t\n" + key + "    columns:\n      id:\n        type: INT\n        nullable: false\n" +
		"      s:\n        type: VARCHAR(50)\n        nullable: false\n"
	for _, column := range extra {
		document += "      " + column + ":\n        type: INT\n"
	}
	declared, err := yamlschema.Parse(c.Context(), builtintest.Runtime().YAML(), []byte(document))
	c.Assert(err, qt.IsNil)
	return declared
}

// A source that cannot state the direction or the prefix length of a key column
// takes the key the database holds over the same columns as it is, and the run
// says so. The rest of the table is compared: the column the schema adds is
// planned.
func TestCompareWithDialect_KeepsKeyPartsTheSourceCannotState(t *testing.T) {
	const twoColumns = "    primary_key: [id, s]\n"
	tests := []struct {
		name, dialect, held, key, warning string
	}{
		{
			name: "a descending key on SQL Server", dialect: "sqlserver", key: twoColumns,
			held:    "CREATE TABLE t (id INT NOT NULL, s VARCHAR(50) NOT NULL, CONSTRAINT k PRIMARY KEY (id DESC, s));",
			warning: "table t: the database holds PRIMARY KEY (id DESC, s), and the schema states no sort direction or prefix length for the key",
		},
		{
			name: "a descending key on MySQL", dialect: "mysql", key: twoColumns,
			held:    "CREATE TABLE t (id INT NOT NULL, s VARCHAR(50) NOT NULL, PRIMARY KEY (id, s DESC));",
			warning: "table t: the database holds PRIMARY KEY (id, s DESC), and the schema states no sort direction or prefix length for the key",
		},
		{
			name: "a prefix on MariaDB", dialect: "mariadb", key: twoColumns,
			held:    "CREATE TABLE t (id INT NOT NULL, s VARCHAR(50) NOT NULL, PRIMARY KEY (id, s(10)));",
			warning: "table t: the database holds PRIMARY KEY (id, s(10)), and the schema states no sort direction or prefix length for the key",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			live, err := goschematodb.ToDBSchema(c.Context(), declaredKeyTable(c, test.dialect, test.held), test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			var stream bytes.Buffer
			report := rundiag.New(rundiag.Options{Stream: &stream, Listing: rundiag.ListedAtDebugLevel})

			diff, err := schemadiff.CompareWithDialect(rundiag.With(c.Context(), report), keyInYAML(c, test.key, "z"), live, test.dialect, builtintest.Runtime())
			report.Flush()

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsAdded, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 0)
			c.Assert(stream.String(), qt.Contains, test.warning)
			c.Assert(strings.Count(stream.String(), "warning:"), qt.Equals, 1)
		})
	}
}

// A key over other columns is another key, and no plan replaces one that has a
// direction, whether the schema can state one or not.
func TestCompareWithDialect_KeyPartsTheSourceCannotStateOverOtherColumns_FailurePath(t *testing.T) {
	c := qt.New(t)
	live, err := goschematodb.ToDBSchema(c.Context(),
		declaredKeyTable(c, "sqlserver", "CREATE TABLE t (id INT NOT NULL, s VARCHAR(50) NOT NULL, CONSTRAINT k PRIMARY KEY (id DESC));"), "sqlserver", builtintest.Runtime())
	c.Assert(err, qt.IsNil)

	diff, err := schemadiff.CompareWithDialect(c.Context(), keyInYAML(c, "    primary_key: [id, s]\n"), live, "sqlserver", builtintest.Runtime())

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*changing the primary key of "t" .*the database holds PRIMARY KEY \(id DESC\), .*`)
	c.Assert(diff, qt.IsNil)
}

// A read states the direction of every key column, and an ascending one is a
// statement too: a desired state read from a database differs from a key that
// descends.
func TestCompareWithDialect_AReadStatesItsKeyDirections_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, ascending, descending string }{
		{name: "a named key on SQL Server", dialect: "sqlserver", ascending: "CONSTRAINT k PRIMARY KEY (id)", descending: "CONSTRAINT k PRIMARY KEY (id DESC)"},
		{name: "a key of one column on MySQL", dialect: "mysql", ascending: "PRIMARY KEY (id)", descending: "PRIMARY KEY (id DESC)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := func(key string) *schemamodel.Database {
				return declaredKeyTable(c, test.dialect, "CREATE TABLE t (id INT NOT NULL, n INT, "+key+");")
			}
			source, err := goschematodb.ToDBSchema(c.Context(), read(test.ascending), test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			desired, err := dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), source, test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			live, err := goschematodb.ToDBSchema(c.Context(), read(test.descending), test.dialect, builtintest.Runtime())
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, live, test.dialect, builtintest.Runtime())

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*the database holds PRIMARY KEY \(id DESC\), .*`)
			c.Assert(diff, qt.IsNil)
		})
	}
}
