package postgres_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/objectowner"
)

// ownerTransferServer answers the questions an owner transfer check asks: the
// connected role app, a superuser where superuser says so and a member of
// yb_db_admin where admin does, on a server whose server_version_num is
// version, and the roles rv_b and rv_a, unsorted, as the ones app lacks the
// privilege on, none for an admin. It records the privilege each role read asked
// about, and answers the relation named "public"."v" as owned by rv_a in
// schema public, where rv_a holds CREATE and no other role does, the relation
// "feed" as a table rv_b owns there, and no other relation. It answers the
// publication "feed" as owned by rv_a, and no other publication, and records
// each relation and each publication it is asked about.
type ownerTransferServer struct {
	version   int64
	superuser bool
	admin     bool
	asked     []string
	looked    [][2]string
	published []string
}

func (s *ownerTransferServer) open(c *qt.C, dialect string) *postgres.PostgreSQLWriter {
	c.Helper()
	db := dbtest.Open(c, func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "server_version_num"):
			return dbtest.QueryResult{Columns: []string{"rolname", "rolsuper", "version", "admin"},
				Rows: [][]driver.Value{{"app", s.superuser, s.version, s.admin && args[0].Value.(bool)}}}, nil
		case strings.Contains(query, "pg_has_role") && len(args) > 1 && args[1].Value == true:
			s.asked = append(s.asked, args[0].Value.(string))
			return dbtest.QueryResult{Columns: []string{"rolname"}}, nil
		case strings.Contains(query, "pg_has_role"):
			s.asked = append(s.asked, args[0].Value.(string))
			return dbtest.QueryResult{Columns: []string{"rolname"}, Rows: [][]driver.Value{{"rv_b"}, {"rv_a"}}}, nil
		case strings.Contains(query, "to_regclass"):
			written, role := args[0].Value.(string), args[1].Value.(string)
			s.looked = append(s.looked, [2]string{written, role})
			columns := []string{"owner", "schema", "creates"}
			relations := map[string][]driver.Value{`"public"."v"`: {"rv_a", "public", role == "rv_a"}, `"feed"`: {"rv_b", "public", false}}
			if relation, held := relations[written]; held {
				return dbtest.QueryResult{Columns: columns, Rows: [][]driver.Value{relation}}, nil
			}
			return dbtest.QueryResult{Columns: columns}, nil
		case strings.Contains(query, "pg_publication"):
			written := args[0].Value.(string)
			s.published = append(s.published, written)
			if written == `"feed"` {
				return dbtest.QueryResult{Columns: []string{"owner"}, Rows: [][]driver.Value{{"rv_a"}}}, nil
			}
			return dbtest.QueryResult{Columns: []string{"owner"}}, nil
		}
		return dbtest.QueryResult{}, nil
	})
	return postgres.NewPostgreSQLWriterForRunnerWithCapabilities(db.SQL, "public", dialect, capability.ForDialect(dialect))
}

// TestOwnerTransfers_HappyPath pins the server's answer about the roles a
// connection may give an object to: SET from PostgreSQL 16.0, whose
// server_version_num is 160000, and membership before that; the roles the
// connection lacks it on, sorted; the connected role; and whether it is
// exempt from the schema check, which a PostgreSQL superuser is and a
// CockroachDB admin is not. CockroachDB
// reports a version that calls for SET and rejects SET as a privilege name,
// so it is asked about membership whatever the version says. YugabyteDB answers
// as the PostgreSQL release it is built on, and a member of yb_db_admin may give
// an object to any role there. A writer built without a dialect asks nothing.
func TestOwnerTransfers_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect string
		version       int64
		superuser     bool
		admin         bool
		wantAsked     []string
		want          objectowner.Transfers
	}{
		{name: "PostgreSQL 16.0", dialect: "postgres", version: 160000, wantAsked: []string{"SET"},
			want: objectowner.Transfers{Connected: "app", Privilege: "SET", Refused: []string{"rv_a", "rv_b"}}},
		{name: "PostgreSQL 18", dialect: "postgres", version: 180001, wantAsked: []string{"SET"},
			want: objectowner.Transfers{Connected: "app", Privilege: "SET", Refused: []string{"rv_a", "rv_b"}}},
		{name: "the last PostgreSQL 15 release", dialect: "postgres", version: 150099, wantAsked: []string{"MEMBER"},
			want: objectowner.Transfers{Connected: "app", Privilege: "MEMBER", Refused: []string{"rv_a", "rv_b"}}},
		{name: "CockroachDB", dialect: "cockroachdb", version: 180000, wantAsked: []string{"MEMBER"},
			want: objectowner.Transfers{Connected: "app", Privilege: "MEMBER", Refused: []string{"rv_a", "rv_b"}}},
		{name: "a CockroachDB admin", dialect: "cockroachdb", version: 180000, superuser: true, wantAsked: []string{"MEMBER"},
			want: objectowner.Transfers{Connected: "app", Privilege: "MEMBER", Refused: []string{"rv_a", "rv_b"}}},
		{name: "a superuser", dialect: "postgres", version: 180001, superuser: true, wantAsked: []string{"SET"},
			want: objectowner.Transfers{Connected: "app", SchemaExempt: true, Privilege: "SET", Refused: []string{"rv_a", "rv_b"}}},
		{name: "YugabyteDB", dialect: "yugabytedb", version: 150012, wantAsked: []string{"MEMBER"},
			want: objectowner.Transfers{Connected: "app", Privilege: "MEMBER", Refused: []string{"rv_a", "rv_b"}}},
		{name: "a YugabyteDB superuser", dialect: "yugabytedb", version: 150012, superuser: true, wantAsked: []string{"MEMBER"},
			want: objectowner.Transfers{Connected: "app", SchemaExempt: true, Privilege: "MEMBER", Refused: []string{"rv_a", "rv_b"}}},
		{name: "a member of yb_db_admin", dialect: "yugabytedb", version: 150012, admin: true, wantAsked: []string{"MEMBER"},
			want: objectowner.Transfers{Connected: "app", SchemaExempt: true, Privilege: "MEMBER", Refused: make([]string, 0)}},
		{name: "a role of that name on PostgreSQL", dialect: "postgres", version: 180001, admin: true, wantAsked: []string{"SET"},
			want: objectowner.Transfers{Connected: "app", Privilege: "SET", Refused: []string{"rv_a", "rv_b"}}},
		{name: "no dialect", dialect: "", version: 180001},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := &ownerTransferServer{version: test.version, superuser: test.superuser, admin: test.admin}

			got, err := server.open(c, test.dialect).OwnerTransfers(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(server.asked, qt.DeepEquals, test.wantAsked)
		})
	}
}

// TestRelation_HappyPath pins the lookup of what the server holds of the
// object one statement names: the name goes to the server as the statement
// writes it, and for a view or a materialized view, with the role the
// statement names, the answer is the owner, the schema, and whether that role
// holds CREATE there. A publication is read from pg_publication, never as the
// table of the same name, and answers its owner and no schema. An object of
// any other kind asks nothing, and an object the server does not hold answers
// nothing rather than an error.
func TestRelation_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, kind, written, role string
		want                               objectowner.Relation
		looked                             [][2]string
		published                          []string
	}{
		{name: "a role that may own an object there", dialect: "postgres", kind: "VIEW", written: `"public"."v"`, role: "rv_a",
			want: objectowner.Relation{Owner: "rv_a", Schema: "public", Creates: true}, looked: [][2]string{{`"public"."v"`, "rv_a"}}},
		{name: "a role that may not", dialect: "postgres", kind: "VIEW", written: `"public"."v"`, role: "rv_b",
			want: objectowner.Relation{Owner: "rv_a", Schema: "public"}, looked: [][2]string{{`"public"."v"`, "rv_b"}}},
		{name: "a relation the server does not hold", dialect: "postgres", kind: "VIEW", written: `"public"."new_view"`, role: "rv_a",
			looked: [][2]string{{`"public"."new_view"`, "rv_a"}}},
		{name: "a materialized view", dialect: "postgres", kind: "MATERIALIZED VIEW", written: `"public"."v"`, role: "rv_a",
			want: objectowner.Relation{Owner: "rv_a", Schema: "public", Creates: true}, looked: [][2]string{{`"public"."v"`, "rv_a"}}},
		{name: "a table", dialect: "postgres", kind: "TABLE", written: `"feed"`, role: "rv_a"},
		{name: "a publication beside a table of the same name", dialect: "postgres", kind: "PUBLICATION", written: `"feed"`, role: "rv_b",
			want: objectowner.Relation{Owner: "rv_a"}, published: []string{`"feed"`}},
		{name: "a publication the server does not hold", dialect: "postgres", kind: "PUBLICATION", written: `"news"`, role: "rv_a",
			published: []string{`"news"`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := &ownerTransferServer{}

			got, err := server.open(c, test.dialect).Relation(c.Context(), test.kind, test.written, test.role)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(server.looked, qt.DeepEquals, test.looked)
			c.Assert(server.published, qt.DeepEquals, test.published)
		})
	}
}

// TestHeldRoles_HappyPath pins the question about the roles a role holds the
// privilege on: the role and the privilege go to the server as given, and the
// answer is the roles it reports, sorted.
func TestHeldRoles_HappyPath(t *testing.T) {
	c := qt.New(t)
	server := &ownerTransferServer{}

	got, err := server.open(c, "postgres").HeldRoles(c.Context(), "rv_g", "SET")

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{"rv_a", "rv_b"})
	c.Assert(server.asked, qt.DeepEquals, []string{"rv_g"})
}
