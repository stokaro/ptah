package mysql

// White-box testing required: readRolesInto is unexported, and the record it
// makes is not reachable through ReadSchema without scripting every other
// catalog query to observe this one.
//
// An account may read its own schema and not mysql.user: those need different
// privileges, and failing the whole read over the second would leave an account
// unable to describe the first (stokaro/ptah#1762). The degradation is safe only
// because the description says the role catalog was not read -- and it now says
// WHY, because "the read was refused" is a privilege to grant while a reasonless
// record is a dead end (stokaro/ptah#1346).

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/mysqlgrants"
)

func TestReadRolesMarksNonAuthenticatingPasswordsAbsent(t *testing.T) {
	tests := []struct {
		name          string
		hasIsRole     int64
		host          string
		wantPredicate string
	}{
		{
			name:          "MariaDB role discriminator",
			hasIsRole:     1,
			wantPredicate: "is_role = 'Y'",
		},
		{
			name:          "MySQL empty authentication data",
			host:          "%",
			wantPredicate: "account_locked = 'Y' AND password_expired = 'Y' AND authentication_string = ''",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var queries []string
			db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				queries = append(queries, query)
				return map[bool]dbtest.QueryResult{
					true: {
						Columns: []string{"count"},
						Rows:    [][]driver.Value{{test.hasIsRole}},
					},
					false: {
						Columns: []string{"user", "host"},
						Rows:    [][]driver.Value{{"app_reader", test.host}},
					},
				}[strings.Contains(query, "SELECT COUNT(*)")], nil
			})
			reader := NewMySQLReader(db.SQL, "app")

			roles, elsewhere, err := reader.readRoles(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(queries, qt.HasLen, 2)
			c.Assert(queries[1], qt.Contains, "SELECT user, host")
			c.Assert(queries[1], qt.Contains, test.wantPredicate)
			c.Assert(elsewhere, qt.IsNil)
			// Inherit is true because a role here always passes on the
			// privileges of the roles granted to it. A declaration defaults
			// to true too, so a read of false would make every declared role
			// differ from itself (stokaro/ptah#3890).
			c.Assert(roles, qt.DeepEquals, []catalog.Role{{
				Name:          "app_reader",
				Inherit:       true,
				PasswordState: catalog.RolePasswordAbsent,
			}})
		})
	}
}

func TestReadRolesInto_RecordsWhyTheRoleCatalogWasNotRead(t *testing.T) {
	tests := []struct {
		name    string
		refused string
		want    []coverage.Object
	}{
		{
			name:    "the role list is refused",
			refused: "mysql.user",
			want:    []coverage.Object{coverage.Refused(coverage.Role)},
		},
		{
			// The grant read does not name mysql.tables_priv: it reads the
			// privilege views instead, and SCHEMA_PRIVILEGES is the table this
			// query is refused on (stokaro/ptah#2204).
			name:    "the grant list is refused",
			refused: "SCHEMA_PRIVILEGES",
			want:    []coverage.Object{coverage.Refused(coverage.Role)},
		},
		{
			// The control. An account that may read everything claims full
			// authority over roles, so no record appears -- without this row a
			// reader that recorded the limit unconditionally would pass both
			// rows above.
			name:    "nothing is refused",
			refused: "no such table",
			want:    nil,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants, refusingMySQLCatalog(test.refused)))
			reader := NewMySQLReader(db.SQL, "app")

			schema := &catalog.Database{}
			account := sessionAccount{grants: mysqlgrants.Parse(dbtest.MySQLAllGrants, mysqlgrants.Options{})}
			c.Assert(reader.readRolesInto(t.Context(), account, schema, []string{"app"}), qt.IsNil)

			c.Assert(schema.NotDescribed.Objects, qt.DeepEquals, test.want)
		})
	}
}

// TestReadRolesInto_RecordsARoleOnAnotherHost reads a MySQL server holding the
// role k on % and the role r on localhost. A declaration names a role by its
// name, which is the role on %, so r is left out of the roles and recorded as a
// role the read does not describe, under the name a grant to it reads as.
// Without the record `schema inspect` drops r with no word
// (stokaro/ptah#7186). On MariaDB a role has no host, so every role is read.
func TestReadRolesInto_RecordsARoleOnAnotherHost(t *testing.T) {
	tests := []struct {
		name      string
		hasIsRole int64
		rows      [][]driver.Value
		wantRoles []string
		want      []coverage.Object
	}{
		{
			name:      "MySQL",
			rows:      [][]driver.Value{{"k", "%"}, {"r", "localhost"}},
			wantRoles: []string{"k"},
			want: []coverage.Object{{
				Kind: coverage.Role, Name: "r@localhost", Reason: coverage.Unsupported, Provenance: coverage.Observed,
			}},
		},
		{
			name:      "MariaDB",
			hasIsRole: 1,
			rows:      [][]driver.Value{{"k", ""}, {"r", ""}},
			wantRoles: []string{"k", "r"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			catalogRows := refusingMySQLCatalog("no such table")
			db := dbtest.Open(t, dbtest.MySQLSession(dbtest.MySQLVersion, dbtest.MySQLAllGrants,
				func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
					return map[int]func() (dbtest.QueryResult, error){
						0: func() (dbtest.QueryResult, error) { return catalogRows(query, args) },
						1: func() (dbtest.QueryResult, error) {
							return dbtest.QueryResult{Columns: []string{"count"}, Rows: [][]driver.Value{{test.hasIsRole}}}, nil
						},
						2: func() (dbtest.QueryResult, error) {
							return dbtest.QueryResult{Columns: []string{"user", "host"}, Rows: test.rows}, nil
						},
					}[roleQueryKind(query)]()
				}))
			reader := NewMySQLReader(db.SQL, "app")
			schema := &catalog.Database{}
			account := sessionAccount{
				grants:  mysqlgrants.Parse(dbtest.MySQLAllGrants, mysqlgrants.Options{}),
				mariaDB: test.hasIsRole == 1,
			}

			c.Assert(reader.readRolesInto(t.Context(), account, schema, []string{"app"}), qt.IsNil)

			c.Assert(roleNames(schema.Roles), qt.DeepEquals, test.wantRoles)
			c.Assert(schema.NotDescribed.Objects, qt.DeepEquals, test.want)
		})
	}
}

// roleQueryKind sorts the catalog queries the role read makes: 1 for the probe
// of the role discriminator, 2 for the role list, 0 for the rest.
func roleQueryKind(query string) int {
	switch {
	case strings.Contains(query, "column_name = 'is_role'"):
		return 1
	case strings.Contains(query, "SELECT user, host"):
		return 2
	default:
		return 0
	}
}

// roleNames are the names of roles, in order.
func roleNames(roles []catalog.Role) []string {
	names := make([]string, 0, len(roles))
	for _, role := range roles {
		names = append(names, role.Name)
	}
	return names
}

// refusingMySQLCatalog answers every catalog query with no rows, except the one
// naming the refused table, which fails the way a MySQL server fails a read the
// account has no privilege for.
//
// The queries wanting a value back are the catalog probes -- which
// discriminator column mysql.user has, and which membership table this server
// keeps -- and they are recognized by being counts. Matching on
// "information_schema" instead answered the grant projection with a one-column
// count, and it then failed on the scan rather than on the refusal this test is
// about (stokaro/ptah#2204).
func refusingMySQLCatalog(refused string) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		return map[bool]dbtest.QueryResult{
			true:  {Columns: []string{"count"}, Rows: [][]driver.Value{{int64(0)}}},
			false: {},
		}[strings.Contains(query, "SELECT COUNT(*)")], accessDeniedFor(query, refused)
	}
}

// accessDeniedFor is the error MySQL returns for a table the account may not
// read, on the one query that names the refused table.
func accessDeniedFor(query, refused string) error {
	return map[bool]error{
		true:  &mysqldriver.MySQLError{Number: errTableAccessDenied, Message: "command denied"},
		false: nil,
	}[strings.Contains(query, refused)]
}
