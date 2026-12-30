package oracle_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
)

// keptTablesCatalog is accountTablesCatalog with MLOG$_T1, the materialized
// view log the server keeps for T1, beside it: a table with an index, a key
// and a grant of its own.
func keptTablesCatalog(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	result, err := accountTablesCatalog(query, args)
	folded := strings.ToLower(query)
	switch {
	case strings.Contains(folded, "from all_tables t"):
		result.Rows = append(result.Rows, []driver.Value{"MLOG$_T1", "snapshot log for master table APP.T1", "N", "Y"})
	case strings.Contains(folded, "nvl(c.r_owner"):
		result.Rows = append(result.Rows, []driver.Value{"MLOG_CK", "C", "USER NAME", "MLOG$_T1", "N > 0", " ", " ", " ",
			"NOT DEFERRABLE", "IMMEDIATE", "ENABLED", "VALIDATED", "N", int64(1)})
	case strings.Contains(folded, "from all_indexes i"):
		result.Rows = append(result.Rows, []driver.Value{"I_MLOG$_T1", "MLOG$_T1", "NONUNIQUE", "NORMAL"})
	case strings.Contains(folded, "select r.role, r.authentication_type"):
		return dbtest.QueryResult{Columns: []string{"ROLE", "AUTHENTICATION_TYPE"}, Rows: [][]driver.Value{{"R", "NONE"}}}, nil
	case strings.Contains(folded, "from all_tab_privs p"):
		return dbtest.QueryResult{
			Columns: []string{"GRANTEE", "PRIVILEGE", "TABLE_NAME", "GRANTABLE", "TYPE", "GRANTOR", "COLUMN_NAME"},
			Rows:    [][]driver.Value{{"R", "SELECT", "MLOG$_T1", "NO", "TABLE", "APP", nil}, {"R", "SELECT", "T1", "NO", "TABLE", "APP", nil}},
		}, nil
	}
	return result, err
}

// TestReader_LeavesOutATableOracleKeeps reads an account that holds a table
// the server keeps for another object. The read names it as one it does not
// describe, so a declaration of it is refused, and nowhere else, and marks a
// grant on it as one the read cannot place, so a plan for the unchanged schema
// neither drops the table and its index nor revokes the grant.
func TestReader_LeavesOutATableOracleKeeps(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, keptTablesCatalog)

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(accountObjectNames(c, read), "\n"), qt.Not(qt.Contains), "MLOG")
	c.Assert(read.UnreadTables, qt.HasLen, 1)
	c.Assert(read.UnreadTables[0].Identity.Path(), qt.Equals, "APP.MLOG$_T1")
	c.Assert(read.UnreadTables[0].Reason, qt.Contains, "a table Oracle keeps for another object")
	undescribed := make(map[string]bool)
	for _, grant := range read.Grants {
		undescribed[grant.ObjectName] = grant.UndescribedObject
	}
	c.Assert(undescribed, qt.DeepEquals, map[string]bool{"MLOG$_T1": true, "T1": false})
}
