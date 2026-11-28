package mysql_test

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
)

// mysqlUserPrivilegeColumns are the privilege columns of mysql.user a read of
// the grants on every database asks for, on a server that has each of them.
var mysqlUserPrivilegeColumns = []string{
	"Select_priv", "Insert_priv", "Update_priv", "Delete_priv", "Create_priv", "Drop_priv",
	"References_priv", "Index_priv", "Alter_priv", "Create_view_priv", "Show_view_priv", "Trigger_priv",
	"Execute_priv", "Alter_routine_priv",
}

// wideGrantsOf answers the reads of wide grants: lc2_r holds SELECT on every
// database, and the read of grants on a database pattern returns patterns, or
// fails with patternErr where it is set. Every other question goes to next.
func wideGrantsOf(patterns [][]driver.Value, patternErr error, next dbtest.QueryHandler) dbtest.QueryHandler {
	return wideGrantsSeeing(mysqlUserPrivilegeColumns, patterns, patternErr, next)
}

// wideGrantsSeeing is [wideGrantsOf] for an account that sees columns of
// mysql.user and no other privilege column.
func wideGrantsSeeing(columns []string, patterns [][]driver.Value, patternErr error, next dbtest.QueryHandler) dbtest.QueryHandler {
	present := make([][]driver.Value, 0, len(columns))
	held := []driver.Value{"lc2_r"}
	for _, column := range columns {
		present = append(present, []driver.Value{column})
		held = append(held, column == "Select_priv")
	}
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "JSON_TABLE(u.User_attributes"):
			return dbtest.QueryResult{Columns: []string{"role_name", "database_name", "name"}}, nil
		case strings.Contains(query, "sp.TABLE_SCHEMA, sp.PRIVILEGE_TYPE"):
			return dbtest.QueryResult{Columns: []string{"role_name", "TABLE_SCHEMA", "PRIVILEGE_TYPE"}, Rows: patterns}, patternErr
		case strings.Contains(query, "SELECT column_name"):
			return dbtest.QueryResult{Columns: []string{"column_name"}, Rows: present}, nil
		case strings.Contains(query, "Insert_priv = 'Y', u.Update_priv = 'Y'"):
			return dbtest.QueryResult{Columns: append([]string{"user"}, columns...), Rows: [][]driver.Value{held}}, nil
		}
		return next(query, args)
	}
}

// TestReader_ReadsGrantsOnADatabasePattern reports a grant on a database name
// pattern that reaches the database as a wide grant on it, beside the grants
// on every database, even where a row the server applies before it shadows
// it, since a revoke under it would come back once that row is gone. The
// database's own row is a grant on the database, not a wide one. EXECUTE and
// ALTER ROUTINE are reported as a table privilege is, since a revoke on one
// routine takes neither. A row the pattern does not reach, and a privilege no
// grant on a table or a routine names, such as CREATE ROUTINE, are left out. A
// read of the pattern grants that the
// server refuses leaves the grants on every database and marks the wide grants
// partial: a revoke under a pattern grant the read could not see is then
// planned, and the server answers for the role.
func TestReader_ReadsGrantsOnADatabasePattern(t *testing.T) {
	everywhere := catalog.WideGrant{Role: "lc2_r", Privilege: "SELECT", Grant: "SELECT ON *.*"}
	tests := []struct {
		name        string
		patterns    [][]driver.Value
		patternErr  error
		want        []catalog.WideGrant
		wantPartial bool
	}{
		{
			name:     "a pattern that reaches the database",
			patterns: [][]driver.Value{{"lc2_r", "R%", "INSERT"}},
			want: []catalog.WideGrant{
				everywhere,
				{Role: "lc2_r", Privilege: "INSERT", Grant: "INSERT ON `R%`.*", Schema: "R_LC"},
			},
		},
		{
			name: "rows the patterns of which reach the database or not",
			patterns: [][]driver.Value{
				{"lc2_r", "other%", "SELECT"},
				{"lc2_r", `R\_LC`, "UPDATE"},
				{"lc2_r", `R\%LC`, "DELETE"},
				{"lc2_r", "R_LC_", "INSERT"},
			},
			want: []catalog.WideGrant{
				everywhere,
				{Role: "lc2_r", Privilege: "UPDATE", Grant: "UPDATE ON `R\\_LC`.*", Schema: "R_LC"},
			},
		},
		{
			name:     "the database's own row beside a pattern it outranks",
			patterns: [][]driver.Value{{"lc2_r", "R_LC", "SELECT"}, {"lc2_r", "R_LC%", "INSERT"}},
			want: []catalog.WideGrant{
				everywhere,
				{Role: "lc2_r", Privilege: "INSERT", Grant: "INSERT ON `R_LC%`.*", Schema: "R_LC"},
			},
		},
		{
			name: "the routine privileges, which a revoke on one routine cannot take",
			patterns: [][]driver.Value{
				{"lc2_r", "R%", "ALTER ROUTINE"}, {"lc2_r", "R%", "CREATE ROUTINE"}, {"lc2_r", "R%", "EXECUTE"},
			},
			want: []catalog.WideGrant{
				everywhere,
				{Role: "lc2_r", Privilege: "ALTER ROUTINE", Grant: "ALTER ROUTINE ON `R%`.*", Schema: "R_LC"},
				{Role: "lc2_r", Privilege: "EXECUTE", Grant: "EXECUTE ON `R%`.*", Schema: "R_LC"},
			},
		},
		{
			name:     "a privilege no grant on a table or a routine names",
			patterns: [][]driver.Value{{"lc2_r", "R%", "EVENT"}, {"lc2_r", "R%", "insert"}},
			want: []catalog.WideGrant{
				everywhere,
				{Role: "lc2_r", Privilege: "INSERT", Grant: "INSERT ON `R%`.*", Schema: "R_LC"},
			},
		},
		{
			name:        "a refused read of the patterns",
			patternErr:  &mysqldriver.MySQLError{Number: 1142, Message: "SELECT command denied to user 'app'@'%' for table 'user'"},
			want:        []catalog.WideGrant{everywhere},
			wantPartial: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session := dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants,
				wideGrantsOf(test.patterns, test.patternErr, foldedPrivileges(visibleCatalog{selected: "R_LC", tables: []string{"items"}}.answer)))
			db := dbtest.Open(t, session)

			got, err := mysql.NewMySQLReaderWithCapabilities(db.SQL, "", capability.MySQL84()).ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(got.WideGrants, qt.DeepEquals, test.want)
			c.Assert(got.WideGrantsPartial, qt.Equals, test.wantPartial)
			c.Assert(got.RoutineWideGrantsUnread, qt.IsFalse)
		})
	}
}

// TestReader_ReadsTheTableGrantsOfAnAccountThatCannotSeeTheRoutineColumns
// keeps the grants on every table, and the pattern grants, where the account
// sees every table privilege column of mysql.user and not EXECUTE and ALTER
// ROUTINE, and reports the routine grants unread: a revoke on a table keeps a
// known cover, and one on a routine does not.
func TestReader_ReadsTheTableGrantsOfAnAccountThatCannotSeeTheRoutineColumns(t *testing.T) {
	c := qt.New(t)
	columns := mysqlUserPrivilegeColumns[:len(mysqlUserPrivilegeColumns)-2]
	session := dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants,
		wideGrantsSeeing(columns, [][]driver.Value{{"lc2_r", "R%", "EXECUTE"}}, nil,
			foldedPrivileges(visibleCatalog{selected: "R_LC", tables: []string{"items"}}.answer)))
	db := dbtest.Open(t, session)

	got, err := mysql.NewMySQLReaderWithCapabilities(db.SQL, "", capability.MySQL84()).ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(got.WideGrants, qt.DeepEquals, []catalog.WideGrant{
		{Role: "lc2_r", Privilege: "SELECT", Grant: "SELECT ON *.*"},
		{Role: "lc2_r", Privilege: "EXECUTE", Grant: "EXECUTE ON `R%`.*", Schema: "R_LC"},
	})
	c.Assert(got.WideGrantsPartial, qt.IsFalse)
	c.Assert(got.RoutineWideGrantsUnread, qt.IsTrue)
}

// TestReader_ReadsGrantsOnADatabasePattern_FailurePath fails the read where
// the read of the pattern grants fails for a reason other than a refusal: the
// wide grants would otherwise read as complete without them.
func TestReader_ReadsGrantsOnADatabasePattern_FailurePath(t *testing.T) {
	c := qt.New(t)
	session := dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants,
		wideGrantsOf(nil, errors.New("connection reset by peer"), foldedPrivileges(visibleCatalog{selected: "R_LC", tables: []string{"items"}}.answer)))
	db := dbtest.Open(t, session)

	got, err := mysql.NewMySQLReaderWithCapabilities(db.SQL, "", capability.MySQL84()).ReadSchemaContext(t.Context())

	c.Assert(err, qt.ErrorMatches, `(?s).*failed to read grants on database patterns: .*connection reset by peer.*`)
	c.Assert(got, qt.IsNil)
}

// refusingWideGrants refuses the read of the grants on every database with
// err where it is set, as a server refuses an account that may not read
// mysql.user, and passes every other question to next.
func refusingWideGrants(err error, next dbtest.QueryHandler) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if err != nil && strings.Contains(query, "Insert_priv = 'Y', u.Update_priv = 'Y'") {
			return dbtest.QueryResult{}, err
		}
		return next(query, args)
	}
}

// TestReader_ReadsTheAccessWideGrantsGive reports, for the security analysis,
// the access to every table that the wide grants give: SELECT reads and
// INSERT, UPDATE and DELETE write, on every database or, for a grant on a
// pattern, on the database it reaches, for the role whose session applies it,
// one read and one write entry per grant, each under the privileges that give
// it. The database's own row is decided the same way and names no source, and
// the read says it states the grants on the database, except under
// partial_revokes, where it reads no row. A pattern that does not reach the
// database gives nothing: an escaped "_" or "%" among them, one in another
// case where the server keeps names apart by case, and any pattern under
// partial_revokes, which reads its wildcards as the characters themselves. A
// privilege that changes no rows gives nothing either. A read that does not
// establish either kind of grant reports no access at all, since a reach
// measured without them would be measured short.
func TestReader_ReadsTheAccessWideGrantsGive(t *testing.T) {
	refused := &mysqldriver.MySQLError{Number: 1142, Message: "SELECT command denied to user 'app'@'%' for table 'user'"}
	everywhere := catalog.WideAccess{Role: "lc2_r", Read: true, Source: "SELECT ON *.*"}
	tests := []struct {
		name       string
		patterns   [][]driver.Value
		settings   map[string]string
		patternErr error
		globalErr  error
		want       []catalog.WideAccess
		// ownRows reports a read that states what the grants on the
		// database give each role in the wide access.
		ownRows bool
	}{
		{
			name: "patterns that reach the database",
			patterns: [][]driver.Value{
				{"lc2_r", "R%", "CREATE"},
				{"lc2_r", "R%", "INSERT"},
				{"lc2_r", "R%", "SELECT"},
				{"lc2_u", "R_L_", "UPDATE"},
				{"lc2_w", `R\_LC`, "DELETE"},
			},
			want: []catalog.WideAccess{
				everywhere,
				{Role: "lc2_r", Subject: "lc2_r", Read: true, Source: "SELECT ON `R%`.*", Schema: "R_LC"},
				{Role: "lc2_r", Subject: "lc2_r", Write: true, Source: "INSERT ON `R%`.*", Schema: "R_LC"},
				{Role: "lc2_u", Subject: "lc2_u", Write: true, Source: "UPDATE ON `R_L_`.*", Schema: "R_LC"},
				{Role: "lc2_w", Subject: "lc2_w", Write: true, Source: "DELETE ON `R\\_LC`.*", Schema: "R_LC"},
			},
			ownRows: true,
		},
		{
			name: "patterns that do not reach the database",
			patterns: [][]driver.Value{
				{"lc2_r", "other%", "SELECT"},
				{"lc2_r", `R\%LC`, "SELECT"},
				{"lc2_r", `R_L\_`, "INSERT"},
				{"lc2_r", "R_LC_", "UPDATE"},
			},
			want:    []catalog.WideAccess{everywhere},
			ownRows: true,
		},
		{
			name:     "the database's own row, which sorts first",
			patterns: [][]driver.Value{{"lc2_r", "R_LC%", "SELECT"}, {"lc2_r", "R_LC", "INSERT"}},
			want: []catalog.WideAccess{
				everywhere,
				{Role: "lc2_r", Subject: "lc2_r", Write: true, Schema: "R_LC"},
			},
			ownRows: true,
		},
		{
			// R_LC holds "_", so its own row is a pattern to the server,
			// and `R%` sorts before it.
			name:     "a pattern that sorts before the database's own row",
			patterns: [][]driver.Value{{"lc2_r", "R%", "SELECT"}, {"lc2_r", "R_LC", "INSERT"}},
			want: []catalog.WideAccess{
				everywhere,
				{Role: "lc2_r", Subject: "lc2_r", Read: true, Source: "SELECT ON `R%`.*", Schema: "R_LC"},
			},
			ownRows: true,
		},
		{
			name:     "a pattern in another case, where the server folds names",
			patterns: [][]driver.Value{{"lc2_r", "r%", "SELECT"}},
			settings: map[string]string{"lower_case_table_names": "1"},
			want:     []catalog.WideAccess{everywhere, {Role: "lc2_r", Subject: "lc2_r", Read: true, Source: "SELECT ON `r%`.*", Schema: "R_LC"}},
			ownRows:  true,
		},
		{
			name:     "a pattern in another case, where the server keeps case",
			patterns: [][]driver.Value{{"lc2_r", "r%", "SELECT"}},
			settings: map[string]string{"lower_case_table_names": "0"},
			want:     []catalog.WideAccess{everywhere},
			ownRows:  true,
		},
		{
			name:     "a pattern under partial_revokes",
			patterns: [][]driver.Value{{"lc2_r", "R%", "SELECT"}},
			settings: map[string]string{"partial_revokes": "ON", "lower_case_table_names": "0"},
			want:     []catalog.WideAccess{everywhere},
			ownRows:  true,
		},
		{
			// Measured on MySQL 8.4.13 and 26.10.0 with partial_revokes ON:
			// a role holding SELECT ON `X_Y`.* reads x_y.
			name:     "a role's row in another case under partial_revokes",
			patterns: [][]driver.Value{{"lc2_r", "r_lc", "SELECT"}},
			settings: map[string]string{"partial_revokes": "ON", "lower_case_table_names": "0"},
			want:     []catalog.WideAccess{everywhere, {Role: "lc2_r", Subject: "lc2_r", Read: true, Source: "SELECT ON `r_lc`.*", Schema: "R_LC"}},
			ownRows:  true,
		},
		{name: "a refused read of the patterns", patternErr: refused},
		{name: "a refused read of the grants on every database", patterns: [][]driver.Value{{"lc2_r", "R%", "SELECT"}}, globalErr: refused},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session := dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants, refusingWideGrants(test.globalErr,
				wideGrantsOf(test.patterns, test.patternErr, foldedPrivileges(visibleCatalog{selected: "R_LC", tables: []string{"items"}}.answer))))
			db := dbtest.Open(t, serverSettings(test.settings, session))

			got, err := mysql.NewMySQLReaderWithCapabilities(db.SQL, "", capability.MySQL84()).ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(got.WideAccess, qt.DeepEquals, test.want)
			c.Assert(got.SchemaGrantsInWideAccess, qt.Equals, test.ownRows)
		})
	}
}
