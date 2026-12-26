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

// server scripts what a probe sends. refuse is the text of a statement the
// server refuses, with refusal, and stored is what the catalog holds for each
// expression a created domain has.
type server struct {
	refuse   string
	refusal  error
	stored   map[string]string
	created  string
	executed []string
}

// refusedWith is a server error with its SQLSTATE.
type refusedWith struct{ state, message string }

func (e refusedWith) Error() string    { return e.message }
func (e refusedWith) SQLState() string { return e.state }

var noSuchFunction = refusedWith{state: "42883", message: "function is_email(text) does not exist"}

func (s *server) query(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	spelled := func(part string) (string, bool) {
		for declared, stored := range s.stored {
			if strings.Contains(part, declared) {
				return stored, true
			}
		}
		return "", false
	}
	parts := strings.Split(s.created, " CHECK (")
	switch {
	case strings.Contains(query, "typdefault"):
		stored, _ := spelled(parts[0])
		return dbtest.QueryResult{Columns: []string{"default"}, Rows: [][]driver.Value{{stored}}}, nil
	case strings.Contains(query, "FROM pg_constraint"):
		var rows [][]driver.Value
		for _, part := range parts[1:] {
			stored, _ := spelled(part)
			rows = append(rows, []driver.Value{stored})
		}
		return dbtest.QueryResult{Columns: []string{"check"}, Rows: rows}, nil
	default:
		return dbtest.QueryResult{}, fmt.Errorf("unexpected query: %s", query)
	}
}

func (s *server) exec(query string, _ []driver.NamedValue) (driver.Result, error) {
	s.executed = append(s.executed, query)
	if s.refuse != "" && strings.Contains(query, s.refuse) {
		return nil, s.refusal
	}
	if strings.HasPrefix(query, "CREATE DOMAIN") {
		s.created = query
	}
	return driver.RowsAffected(0), nil
}

// asked is the rest of each statement the server got that begins with prefix.
func (s *server) asked(prefix string) []string {
	var rest []string
	for _, statement := range s.executed {
		if after, found := strings.CutPrefix(statement, prefix); found {
			rest = append(rest, after)
		}
	}
	return rest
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
	scripted := &server{stored: map[string]string{"'it''s'": "'it''s'::text", "VALUE <> ''": "(VALUE <> ''::text)", "length(VALUE) < 9": "(length(VALUE) < 9)"}}
	db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
	mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Default: "it's",
		Checks: []pgtype.DomainCheck{{Expression: "VALUE <> ''"}, {Name: "short", Expression: "length(VALUE) < 9"}}})
	code := domainNamed("code", &pgtype.DesiredDomain{BaseType: "integer", NotNull: true})
	fresh := domainNamed("fresh", &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{{Expression: "VALUE <> ''"}}})

	result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL}, mail, code, fresh))

	c.Assert(err, qt.IsNil)
	c.Assert(result.Complete, qt.IsTrue)
	c.Assert(normalizedDomain(c, result, "mail"), qt.DeepEquals, &pgtype.NormalizedDomain{
		Checks: []pgtype.NormalizedExpression{{SQL: "(VALUE <> ''::text)"}, {SQL: "(length(VALUE) < 9)"}}, Default: pgtype.NormalizedExpression{SQL: "'it''s'::text"}})
	c.Assert(normalizedDomain(c, result, "code"), qt.IsNil)
	c.Assert(normalizedDomain(c, result, "fresh"), qt.IsNil)
	c.Assert(scripted.executed, qt.DeepEquals, []string{
		"SAVEPOINT ptah_domain_probe",
		"CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS text\n DEFAULT 'it''s'\n" +
			" CONSTRAINT ptah_check_00000 CHECK (VALUE <> ''\n) CONSTRAINT ptah_check_00001 CHECK (length(VALUE) < 9\n)",
		"ROLLBACK TO SAVEPOINT ptah_domain_probe",
	})
}

// TestNormalizeTypes_AsksForAnExpressionAsWritten pins that a default
// expression is asked as written, and wins over a literal beside it, which is
// what CREATE DOMAIN writes.
func TestNormalizeTypes_AsksForAnExpressionAsWritten(t *testing.T) {
	c := qt.New(t)
	scripted := &server{stored: map[string]string{"lower('X')": "lower('X'::text)"}}
	db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
	mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Default: "x", DefaultExpr: "lower('X')"})

	result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL}, mail))

	c.Assert(err, qt.IsNil)
	c.Assert(normalizedDomain(c, result, "mail"), qt.DeepEquals, &pgtype.NormalizedDomain{Default: pgtype.NormalizedExpression{SQL: "lower('X'::text)"}})
	c.Assert(scripted.executed[1], qt.Equals, "CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS text\n DEFAULT lower('X')\n")
}

// TestNormalizeTypes_KeepsTheRefusalOfOneExpression pins that an expression
// the server refuses leaves the others spelled. The declaration is asked as a
// whole first, then without its expressions, which says the refusal is about
// one of them, and then one expression at a time.
func TestNormalizeTypes_KeepsTheRefusalOfOneExpression(t *testing.T) {
	c := qt.New(t)
	scripted := &server{refuse: "is_email", refusal: noSuchFunction, stored: map[string]string{"VALUE <> ''": "(VALUE <> ''::text)", "'x'": "'x'::text"}}
	db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
	mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Default: "x",
		Checks: []pgtype.DomainCheck{{Expression: "is_email(VALUE)"}, {Expression: "VALUE <> ''"}}})

	result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL}, mail))

	c.Assert(err, qt.IsNil)
	c.Assert(normalizedDomain(c, result, "mail"), qt.DeepEquals, &pgtype.NormalizedDomain{
		Checks:  []pgtype.NormalizedExpression{{Refused: "function is_email(text) does not exist"}, {SQL: "(VALUE <> ''::text)"}},
		Default: pgtype.NormalizedExpression{SQL: "'x'::text"},
	})
	c.Assert(scripted.asked("CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS text\n"), qt.DeepEquals, []string{
		" DEFAULT 'x'\n CONSTRAINT ptah_check_00000 CHECK (is_email(VALUE)\n) CONSTRAINT ptah_check_00001 CHECK (VALUE <> ''\n)",
		"",
		" CONSTRAINT ptah_check_00000 CHECK (is_email(VALUE)\n)",
		" CONSTRAINT ptah_check_00000 CHECK (VALUE <> ''\n)",
		" DEFAULT 'x'\n",
	})
}

// TestNormalizeTypes_SaysWhatItCouldNotAnswer pins the refusals that say nothing
// about an expression: one of the domain without its expressions, and one for
// lack of privilege or time. The catalog may hold the very expression, so the
// domain carries the reason and no answer.
func TestNormalizeTypes_SaysWhatItCouldNotAnswer(t *testing.T) {
	tests := []struct {
		name    string
		refuse  string
		refusal error
	}{
		{name: "the domain itself", refuse: "CREATE DOMAIN", refusal: refusedWith{state: "42704", message: "type \"missing\" does not exist"}},
		{name: "a function the role may not use", refuse: "VALUE > 0", refusal: refusedWith{state: "42501", message: "permission denied for schema private"}},
		{name: "a statement that ran too long", refuse: "VALUE > 0", refusal: refusedWith{state: "57014", message: "canceling statement due to statement timeout"}},
		{name: "a refusal without a code", refuse: "VALUE > 0", refusal: errors.New("connection reset")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scripted := &server{refuse: test.refuse, refusal: test.refusal}
			db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
			mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{{Expression: "VALUE > 0"}}})

			result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL}, mail))

			c.Assert(err, qt.IsNil)
			c.Assert(normalizedDomain(c, result, "mail"), qt.DeepEquals, &pgtype.NormalizedDomain{Unanswered: test.refusal.Error()})
		})
	}
}

// TestNormalizeTypes_LeavesWhatItCouldNotAsk pins the cases that attach nothing
// and fail nothing: a session that could not isolate the probe, and an answer
// the model cannot hold.
func TestNormalizeTypes_LeavesWhatItCouldNotAsk(t *testing.T) {
	tests := []struct {
		name         string
		stored       string
		declined     bool
		wantExecuted []string
	}{
		{name: "a declined session", stored: "true", declined: true},
		{name: "an answer the model cannot hold", stored: "VALUE > 0\x00", wantExecuted: []string{
			"SAVEPOINT ptah_domain_probe", "CREATE DOMAIN pg_temp.ptah_domain_probe_0 AS text\n CONSTRAINT ptah_check_00000 CHECK (VALUE > 0\n)",
			"ROLLBACK TO SAVEPOINT ptah_domain_probe",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scripted := &server{stored: map[string]string{"VALUE > 0": test.stored}}
			db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
			mail := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{{Expression: "VALUE > 0"}}})

			result, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL, declined: test.declined}, mail))

			c.Assert(err, qt.IsNil)
			c.Assert(result.Complete, qt.IsTrue)
			c.Assert(normalizedDomain(c, result, "mail"), qt.IsNil)
			c.Assert(scripted.executed, qt.DeepEquals, test.wantExecuted)
		})
	}
}

// TestNormalizeTypes_AsksOverTheTypeTheCatalogNames pins that the probe names
// the base type as the catalog spells it for this connection. A declaration
// that leaves out the schema of a type may name one the search path does not
// find.
func TestNormalizeTypes_AsksOverTheTypeTheCatalogNames(t *testing.T) {
	c := qt.New(t)
	scripted := &server{stored: map[string]string{"VALUE <> 9": "(VALUE <> 9)"}}
	db := dbtest.OpenWithExec(t, scripted.query, scripted.exec)
	code := domainNamed("code", &pgtype.DesiredDomain{BaseType: "INT4", Checks: []pgtype.DomainCheck{{Expression: "VALUE <> 9"}}})

	_, err := newRuntime(c).NormalizeObjects(t.Context(), normalization(session{db: db.SQL}, code))

	c.Assert(err, qt.IsNil)
	c.Assert(scripted.executed[1], qt.Contains, "AS integer\n")
}

// TestNormalizeTypes_FailurePath pins the refusals that come before any
// statement. The runtime sends the owner no target it was not registered for
// and no model it does not normalize, so each is asked of the service
// directly.
func TestNormalizeTypes_FailurePath(t *testing.T) {
	declared := domainNamed("mail", &pgtype.DesiredDomain{BaseType: "text", Checks: []pgtype.DomainCheck{{Expression: "VALUE <> ''"}}})
	outside := normalization(session{}, declared)
	outside.Target = "mysql"
	composite := normalization(session{}, must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.CompositeKind, "", "mail"),
		&pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "n", Type: "int"}}})))
	tests := []struct {
		name    string
		request schemaext.NormalizationRequest
		is      error
	}{
		{name: "no session", request: normalization(nil, declared), is: schemaext.ErrInvalidValue},
		{name: "a target outside the family", request: outside, is: ptaherr.ErrUnsupportedDialect},
		{name: "a composite type", request: composite, is: schemaext.ErrInvalidValue},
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
