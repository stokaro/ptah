package sourcereaders_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlext"
	"ptah.run/internal/sourcereaders"
	"ptah.run/internal/sqlschema"
)

// sqlServerProgramOutput is a program's SQL output declaring a portable name
// SQL Server has no type of.
const sqlServerProgramOutput = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, f boolean NULL, s varchar(20) NULL);\n"

// TestReadSQL_PortableTypeNames_HappyPath reads a program's SQL output in
// portable names, the zero value: boolean is the portable boolean, and the
// declared text is not marked as SQL Server's own.
func TestReadSQL_PortableTypeNames_HappyPath(t *testing.T) {
	c := qt.New(t)
	readers := sourcereaders.New(sourcereaders.Config{SQL: sqlext.None(), HCL: hclext.None()})

	database, err := readers.ReadSQL(c.Context(), []byte(sqlServerProgramOutput), platform.SQLServer)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Fields, qt.HasLen, 3)
	c.Assert(database.Fields[2].Type, qt.Equals, "varchar(20)")
	c.Assert(database.Fields[2].TypeIsDeclaredText, qt.IsFalse)
}

// TestReadSQL_EngineTypeNames_FailurePath reads the same output in SQL
// Server's own types, as ptah-compat reads a data.external_schema program,
// and refuses boolean, which the server has no type of.
func TestReadSQL_EngineTypeNames_FailurePath(t *testing.T) {
	c := qt.New(t)
	readers := sourcereaders.New(sourcereaders.Config{SQL: sqlext.None(), HCL: hclext.None(), TypeNames: sqlschema.EngineTypeNames})

	database, err := readers.ReadSQL(c.Context(), []byte(sqlServerProgramOutput), platform.SQLServer)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*column "f" declares type "boolean", which SQL Server does not have.*`)
	c.Assert(database, qt.IsNil)
}

// TestReadSQL_EngineTypeNames_HappyPath reads a type SQL Server has in its
// own types: varchar(20) is the single-byte varchar, marked so.
func TestReadSQL_EngineTypeNames_HappyPath(t *testing.T) {
	c := qt.New(t)
	readers := sourcereaders.New(sourcereaders.Config{SQL: sqlext.None(), HCL: hclext.None(), TypeNames: sqlschema.EngineTypeNames})

	database, err := readers.ReadSQL(c.Context(),
		[]byte("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, s varchar(20) NULL);\n"), platform.SQLServer)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Fields, qt.HasLen, 2)
	c.Assert(database.Fields[1].TypeIsDeclaredText, qt.IsTrue)
}
