package oracle_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
	"ptah.run/migration/schemadiff"
)

// globalTemporaryCatalog answers a read of the account APP holding the
// ordinary table T1 and the global temporary table GTT, each with a primary
// key, an index and a SELECT granted to the role R. ALL_TABLES lists GTT with
// TEMPORARY 'Y', as Oracle 23.26.4 lists a table CREATE GLOBAL TEMPORARY
// TABLE created.
func globalTemporaryCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	folded := strings.ToLower(query)
	switch {
	case strings.Contains(folded, "from all_tables t"):
		return dbtest.QueryResult{Columns: []string{"TABLE_NAME", "COMMENTS", "TEMPORARY", "KEPT"}, Rows: [][]driver.Value{
			{"GTT", " ", "Y", "N"},
			{"T1", " ", "N", "N"},
		}}, nil
	case strings.Contains(folded, "from all_tab_cols c") && strings.Contains(folded, "c.data_default"):
		return dbtest.QueryResult{
			Columns: []string{
				"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "VECTOR_INFO", "CHAR_LENGTH", "CHAR_USED",
				"DATA_PRECISION", "DATA_SCALE", "NULLABLE", "COLUMN_ID",
				"IDENTITY_COLUMN", "VIRTUAL_COLUMN", "DATA_DEFAULT", "COMMENTS", "GENERATION_TYPE",
				"COLLATION", "DEFAULT_COLLATION", "DATA_TYPE_OWNER", "DATA_TYPE_MOD",
			},
			Rows: [][]driver.Value{
				{"GTT", "ID", "NUMBER", nil, nil, nil, int64(10), int64(0), "N", int64(1), "NO", "NO", nil, nil, nil, nil, nil, nil, nil},
				{"GTT", "A", "NUMBER", nil, nil, nil, int64(10), int64(0), "Y", int64(2), "NO", "NO", nil, nil, nil, nil, nil, nil, nil},
				{"T1", "ID", "NUMBER", nil, nil, nil, int64(10), int64(0), "N", int64(1), "NO", "NO", nil, nil, nil, nil, nil, nil, nil},
				{"T1", "A", "NUMBER", nil, nil, nil, int64(10), int64(0), "Y", int64(2), "NO", "NO", nil, nil, nil, nil, nil, nil, nil},
			},
		}, nil
	case strings.Contains(folded, "nvl(c.r_owner"):
		return dbtest.QueryResult{
			Columns: []string{
				"CONSTRAINT_NAME", "CONSTRAINT_TYPE", "GENERATED", "TABLE_NAME", "SEARCH_CONDITION", "R_OWNER",
				"R_CONSTRAINT_NAME", "DELETE_RULE", "DEFERRABLE", "DEFERRED", "STATUS", "VALIDATED", "COLUMN_NAME", "POSITION",
			},
			Rows: [][]driver.Value{
				{"GTT_PK", "P", "USER NAME", "GTT", " ", " ", " ", " ", "NOT DEFERRABLE", "IMMEDIATE", "ENABLED", "VALIDATED", "ID", int64(1)},
				{"T1_PK", "P", "USER NAME", "T1", " ", " ", " ", " ", "NOT DEFERRABLE", "IMMEDIATE", "ENABLED", "VALIDATED", "ID", int64(1)},
			},
		}, nil
	case strings.Contains(folded, "from all_indexes i"):
		return dbtest.QueryResult{Columns: []string{"INDEX_NAME", "TABLE_NAME", "UNIQUENESS", "INDEX_TYPE"}, Rows: [][]driver.Value{
			{"GTT_A", "GTT", "NONUNIQUE", "NORMAL"},
			{"T1_A", "T1", "NONUNIQUE", "NORMAL"},
		}}, nil
	case strings.Contains(folded, "from all_ind_columns ic"):
		return dbtest.QueryResult{Columns: []string{"INDEX_NAME", "TABLE_NAME", "COLUMN_NAME", "DESCEND", "COLUMN_POSITION", "COLUMN_EXPRESSION"}, Rows: [][]driver.Value{
			{"GTT_A", "GTT", "A", "ASC", int64(1), nil},
			{"T1_A", "T1", "A", "ASC", int64(1), nil},
		}}, nil
	case strings.Contains(folded, "select r.role, r.authentication_type"):
		return dbtest.QueryResult{Columns: []string{"ROLE", "AUTHENTICATION_TYPE"}, Rows: [][]driver.Value{{"R", "NONE"}}}, nil
	case strings.Contains(folded, "from all_tab_privs p"):
		return dbtest.QueryResult{
			Columns: []string{"GRANTEE", "PRIVILEGE", "TABLE_NAME", "GRANTABLE", "TYPE", "GRANTOR", "COLUMN_NAME"},
			Rows: [][]driver.Value{
				{"R", "SELECT", "GTT", "NO", "TABLE", "APP", nil},
				{"R", "SELECT", "T1", "NO", "TABLE", "APP", nil},
			},
		}, nil
	}
	return dbtest.QueryResult{Columns: []string{"unused"}}, nil
}

// readGlobalTemporary reads the account APP from globalTemporaryCatalog.
func readGlobalTemporary(c *qt.C) *catalog.Database {
	c.Helper()
	db := dbtest.Open(c, globalTemporaryCatalog)
	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	return read
}

// TestReader_GlobalTemporaryTable_HappyPath reads a global temporary table as
// a table the read found and does not describe. Its key and its index leave
// with it, and its grant is marked as one on an object the read does not
// describe. Described as a table, `ptah db read` prints it as a plain CREATE
// TABLE, which creates a permanent table, and a declared permanent table of
// its name compares equal to it.
func TestReader_GlobalTemporaryTable_HappyPath(t *testing.T) {
	c := qt.New(t)

	read := readGlobalTemporary(c)

	var tables, constraints, indexes []string
	for _, table := range read.Tables {
		tables = append(tables, table.Name)
	}
	for _, constraint := range read.Constraints {
		constraints = append(constraints, constraint.Name)
	}
	for _, index := range read.Indexes {
		indexes = append(indexes, index.Name)
	}
	unread := make(map[string]string)
	for _, table := range read.UnreadTables {
		unread[table.Identity.String()] = table.Reason
	}
	undescribed := make(map[string]bool)
	for _, grant := range read.Grants {
		undescribed[grant.ObjectName] = grant.UndescribedObject
	}
	c.Assert(tables, qt.DeepEquals, []string{"T1"})
	c.Assert(constraints, qt.Not(qt.Contains), "GTT_PK")
	c.Assert(indexes, qt.DeepEquals, []string{"T1_A"})
	c.Assert(unread, qt.DeepEquals, map[string]string{
		"table APP.GTT": "a global temporary table, whose definition Oracle keeps in the schema and whose rows belong " +
			"to each session; Ptah does not model such a table",
	})
	c.Assert(undescribed, qt.DeepEquals, map[string]bool{"GTT": true, "T1": false})
}

// TestReader_GlobalTemporaryTable_PlanLeavesItAlone plans the read against a
// declaration of T1 alone. The plan names nothing of GTT: a table the read
// does not describe is not one the plan drops.
func TestReader_GlobalTemporaryTable_PlanLeavesItAlone(t *testing.T) {
	c := qt.New(t)
	read := readGlobalTemporary(c)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T1", Name: "T1"}},
		Fields: []schemamodel.Field{
			{StructName: "T1", Name: "ID", Type: "NUMBER(10)", Primary: true},
			{StructName: "T1", Name: "A", Type: "NUMBER(10)", Nullable: true},
		},
		Indexes: []schemamodel.Index{{StructName: "T1", Name: "T1_A", Fields: []string{"A"}}},
	}

	up, down := generatedFromRead(c, read, desired)

	c.Assert(strings.Join(up, "\n"), qt.Not(qt.Contains), "GTT")
	c.Assert(strings.Join(down, "\n"), qt.Not(qt.Contains), "GTT")
}

// TestReader_GlobalTemporaryTable_FailurePath declares a permanent table at
// the name of the global temporary table and compares it with the read under
// the identifier rules an Oracle connection reports, whose default schema is
// the account. The comparison refuses it with the reason the read gave, rather
// than comparing it with a table of another kind.
func TestReader_GlobalTemporaryTable_FailurePath(t *testing.T) {
	c := qt.New(t)
	read := readGlobalTemporary(c)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Gtt", Name: "gtt"}},
		Fields: []schemamodel.Field{{StructName: "Gtt", Name: "id", Type: "NUMBER(10)", Primary: true}},
	}
	semantics := identifier.ForDialect(platform.Oracle)
	semantics.DefaultSchema = "APP"
	info := catalog.ServerInfo{Dialect: platform.Oracle, Schema: "APP", IdentifierSemantics: semantics}

	diff, err := schemadiff.CompareWithDatabaseInfo(context.Background(), desired, read, info, nil, must.Must(builtin.New()))

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*table APP\.GTT: a global temporary table, whose definition Oracle keeps in the schema.*`)
	c.Assert(diff, qt.IsNil)
}
