package pgtypeprovider_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
	"ptah.run/feature/pgtype/typeprobe"
	"ptah.run/internal/dbschema/dbtest"
)

// server scripts what a probe sends: which statement the server refuses and
// what pg_type reports for the probe domain.
type server struct {
	refuse      string
	defaultText string
	check       string
	executed    []string
}

func (s *server) query(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if !strings.Contains(query, "FROM pg_type") {
		return dbtest.QueryResult{}, fmt.Errorf("unexpected query: %s", query)
	}
	return dbtest.QueryResult{Columns: []string{"default", "check"}, Rows: [][]driver.Value{{s.defaultText, s.check}}}, nil
}

func (s *server) exec(query string, _ []driver.NamedValue) (driver.Result, error) {
	s.executed = append(s.executed, query)
	if s.refuse != "" && strings.Contains(query, s.refuse) {
		return nil, errors.New(`type "missing" does not exist`)
	}
	return driver.RowsAffected(0), nil
}

// session runs the body in a transaction it always rolls back, the contract a
// connection's probe session keeps. declined answers as a session that could
// not open an isolated transaction.
type session struct {
	db       *sql.DB
	declined bool
}

func (s session) WithRolledBackTransaction(ctx context.Context, _ string, body func(context.Context, *sql.Tx) error) (bool, error) {
	if s.declined {
		return false, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	return true, body(ctx, tx)
}

// domainNamed is the declaration of the domain name, which names no schema.
func domainNamed(name string, domain *pgtype.DesiredDomain) schemaext.Object {
	return must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.DomainKind, "", name), domain))
}

// normalization asks for declared domains on a server that holds the
// domains mail and code in public.
func normalization(probe schemaext.ProbeSession, declarations ...schemaext.Object) schemaext.NormalizationRequest {
	request := comparison(declarations, []schemaext.Object{
		must.Must(pgtype.ObservedObject(pgtype.Ref(pgtype.DomainKind, "public", "mail"), &pgtype.ObservedDomain{BaseType: "text"})),
		must.Must(pgtype.ObservedObject(pgtype.Ref(pgtype.DomainKind, "public", "code"), &pgtype.ObservedDomain{BaseType: "integer"})),
	})
	return schemaext.NormalizationRequest{Target: request.Target, Identifiers: request.Identifiers, Capabilities: request.Capabilities,
		Desired: request.Desired, Current: request.Current, Session: probe}
}

func normalizedDomain(c *qt.C, result schemaext.NormalizationResult, name string) *pgtype.NormalizedDomain {
	c.Helper()
	object, found := must.Must2(result.Desired.Objects.Get(pgtype.Ref(pgtype.DomainKind, "", name)))
	c.Assert(found, qt.IsTrue)
	return object.Value.(*pgtype.DesiredDomain).Normalized
}

// TestNormalizeTypes_AttachesTheServersSpelling pins the probe: a held domain
// that states a CHECK or a default is created in pg_temp over its base type,
// inside a savepoint, with a literal default quoted, and the stored
// expressions are attached. A held domain that states neither, and a
// declaration of a domain the server does not hold, are not probed.
func TestNormalizeTypes_AttachesTheServersSpelling(t *testing.T) {
	c := qt.New(t)
	scripted := &server{defaultText: "'it''s'::text", check: "(VALUE <> ''::text)"}
	db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
	mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Default: "it's", Check: "VALUE <> ''"})
	code := domainNamed("code", &pgtype.DesiredDomain{BaseType: "integer", NotNull: true})
	fresh := domainNamed("fresh", &pgtype.DesiredDomain{BaseType: "text", Check: "VALUE <> ''"})

	result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL}, mail, code, fresh))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(normalizedDomain(c, result, "mail"), qt.DeepEquals, &pgtype.NormalizedDomain{Check: "(VALUE <> ''::text)", Default: "'it''s'::text"})
	c.Assert(normalizedDomain(c, result, "code"), qt.IsNil)
	c.Assert(normalizedDomain(c, result, "fresh"), qt.IsNil)
	c.Assert(scripted.executed, qt.DeepEquals, []string{
		"SAVEPOINT ptah_domain_probe",
		"CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS text\n DEFAULT 'it''s'\n CHECK (VALUE <> ''\n)",
		"ROLLBACK TO SAVEPOINT ptah_domain_probe",
	})
}

// TestNormalizeTypes_AsksForAnExpressionAsWritten pins that a default
// expression is asked as written, and wins over a literal beside it, which is
// what CREATE DOMAIN writes.
func TestNormalizeTypes_AsksForAnExpressionAsWritten(t *testing.T) {
	c := qt.New(t)
	scripted := &server{defaultText: "lower('X'::text)"}
	db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
	mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Default: "x", DefaultExpr: "lower('X')"})

	result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL}, mail))

	c.Assert(err, qt.IsNil)
	c.Assert(normalizedDomain(c, result, "mail"), qt.DeepEquals, &pgtype.NormalizedDomain{Default: "lower('X'::text)"})
	c.Assert(scripted.executed[1], qt.Equals, "CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS text\n DEFAULT lower('X')\n")
}

// TestNormalizeTypes_LeavesWhatItCouldNotAnswer pins the cases that attach
// nothing and fail nothing: a session that could not isolate the probe, a
// declaration the server refused, which rolls back to the savepoint, and an
// answer the model cannot hold.
func TestNormalizeTypes_LeavesWhatItCouldNotAnswer(t *testing.T) {
	tests := []struct {
		name         string
		server       server
		declined     bool
		wantExecuted []string
	}{
		{name: "a declined session", server: server{check: "true"}, declined: true},
		{name: "a refused declaration", server: server{refuse: "CREATE DOMAIN"}, wantExecuted: []string{
			"SAVEPOINT ptah_domain_probe", "CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS missing\n CHECK (VALUE > 0\n)",
			"ROLLBACK TO SAVEPOINT ptah_domain_probe",
		}},
		{name: "an answer the model cannot hold", server: server{check: "VALUE > 0\x00"}, wantExecuted: []string{
			"SAVEPOINT ptah_domain_probe", "CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS missing\n CHECK (VALUE > 0\n)",
			"ROLLBACK TO SAVEPOINT ptah_domain_probe",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scripted := test.server
			db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
			mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "missing", Check: "VALUE > 0"})

			result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL, declined: test.declined}, mail))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(normalizedDomain(c, result, "mail"), qt.IsNil)
			c.Assert(scripted.executed, qt.DeepEquals, test.wantExecuted)
		})
	}
}

// TestNormalizeTypes_TakesTheHeldTextOfAName asks the server how it writes the
// name of a type or a function a declaration names with its schema. A session
// whose search path finds a.mood writes mood, and the declaration then has the
// text of the catalog. A session that writes the schema too says the held mood is
// another type, and one that finds no such object says nothing, so both leave
// the declaration as it is.
func TestNormalizeTypes_TakesTheHeldTextOfAName(t *testing.T) {
	composite := func(attribute string) *pgtype.DesiredComposite {
		return &pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "n", Type: "integer"}, {Name: "r", Type: attribute}}}
	}
	tests := []struct {
		name, declared, held string
		answer               driver.Value
		want                 string
		asked                []string
	}{
		{name: "the session finds the type", declared: "a.mood", held: "mood", answer: "mood", want: "mood", asked: []string{"a.mood"}},
		{name: "an array", declared: "a.mood[]", held: "mood[]", answer: "mood[]", want: "mood[]", asked: []string{"a.mood[]"}},
		{name: "a modifier", declared: "public.vector(3)[]", held: "vector(3)[]", answer: "vector[]", want: "vector(3)[]", asked: []string{"public.vector[]"}},
		{name: "the held type is a namesake", declared: "public.mood", held: "mood", answer: "public.mood", want: "public.mood", asked: []string{"public.mood"}},
		{name: "the session finds no such type", declared: "a.mood", held: "mood", want: "a.mood", asked: []string{"a.mood"}},
		{name: "one text on both sides", declared: "a.mood", held: "a.mood", want: "a.mood"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var asked []string
			db := dbtest.OpenWithExec(t, func(_ string, args []driver.NamedValue) (dbtest.QueryResult, error) {
				asked = append(asked, args[0].Value.(string))
				return dbtest.QueryResult{Columns: []string{"to_regtype"}, Rows: [][]driver.Value{{test.answer}}}, nil
			}, (&server{}).exec)
			ref := pgtype.Ref(pgtype.CompositeKind, "a", "pair")
			held := &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{{Name: "n", Type: "integer"}, {Name: "r", Type: test.held}}}
			request := comparison([]schemaext.Object{must.Must(pgtype.DesiredObject(ref, composite(test.declared)))},
				[]schemaext.Object{must.Must(pgtype.ObservedObject(ref, held))})

			result, err := typeprobe.Service{}.NormalizeObjects(t.Context(), schemaext.NormalizationRequest{Target: request.Target,
				Identifiers: request.Identifiers, Capabilities: request.Capabilities, Desired: request.Desired, Current: request.Current, Session: session{db: db.SQL}})

			c.Assert(err, qt.IsNil)
			object, found := must.Must2(result.Desired.Objects.Get(ref))
			c.Assert(found, qt.IsTrue)
			c.Assert(object.Value, qt.DeepEquals, schemaext.Value(composite(test.want)))
			c.Assert(asked, qt.DeepEquals, test.asked)
		})
	}
}

// TestNormalizeTypes_FailurePath pins the refusals that come before any
// statement. The runtime sends the owner no target it was not registered for,
// so that one is asked of the service directly.
func TestNormalizeTypes_FailurePath(t *testing.T) {
	declared := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Check: "VALUE <> ''"})
	outside := normalization(session{}, declared)
	outside.Target = "mysql"
	tests := []struct {
		name    string
		request schemaext.NormalizationRequest
		is      error
	}{
		{name: "no session", request: normalization(nil, declared), is: schemaext.ErrInvalidValue},
		{name: "a target outside the family", request: outside, is: ptaherr.ErrUnsupportedDialect},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := typeprobe.Service{}.NormalizeObjects(t.Context(), test.request)

			c.Assert(err, qt.ErrorIs, test.is)
			c.Assert(result.Complete, qt.IsFalse)
		})
	}
}
