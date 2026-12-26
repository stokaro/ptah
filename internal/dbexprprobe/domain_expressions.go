package dbexprprobe

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/internal/probetext"
)

// DomainExpressionProbe is one declared domain whose CHECK and DEFAULT need the
// target server's own spelling before they can be compared with what the
// catalog holds.
type DomainExpressionProbe struct {
	// Key identifies the domain to the caller. It is returned unchanged as the
	// map key and is never sent to the server.
	Key string
	// BaseType is the domain's underlying type. The server needs it to parse
	// the expressions: `VALUE <> ''` normalizes to `VALUE <> ''::text` over
	// text and does not parse at all over integer.
	BaseType string
	// Checks are the declared CHECK expressions, each without the CHECK keyword
	// and without its enclosing parentheses.
	Checks []string
	// Default is the declared DEFAULT expression or literal.
	Default string
	// Object names the domain in a warning, such as `domain public.email`. It
	// is never sent to the server.
	Object string
}

// DomainExpression is what the target server answered about one domain's CHECK
// constraints and its DEFAULT.
//
// The zero value is not "no constraint": it is what a probe returns for a
// declaration it did not put through the server, and a comparison must not read
// an attribute as removed from it. Resolved reports which it is.
type DomainExpression struct {
	// Checks answers for each declared CHECK, in the order the probe gave them.
	Checks []ExpressionAnswer
	// Default answers for the default, zero when the domain declares none.
	Default ExpressionAnswer
	// Unanswered is why the server judged none of the expressions, such as a
	// privilege the role lacks. It is empty where Resolved is true.
	Unanswered string
	// Resolved reports that a server answered for every expression.
	Resolved bool
}

// ExpressionAnswer is one expression in the server's own spelling, or the
// server's refusal of it.
type ExpressionAnswer struct {
	SQL     string
	Refused string
}

// ProbeDomainExpressions asks a PostgreSQL-family session's server to
// normalize each declared domain's CHECK and DEFAULT, so a comparison holds the
// same spelling on both sides.
//
// PostgreSQL stores a parsed CHECK, not its text, and prints it back from the
// parse tree. Every read-back therefore differs from the declaration that
// produced it: parentheses appear, literals gain casts, `IN` becomes
// `= ANY (ARRAY[...])` and `BETWEEN` becomes a pair of comparisons, so a
// comparison of the declaration with the catalog never agrees
// (stokaro/ptah#1717).
//
// The declaration is put through the same rewrite the catalog form already
// went through: a domain over the declared base type is created in the
// session's temporary schema, its stored expressions are read back, and the
// transaction is rolled back. Nothing is created, nothing is dropped, and the
// physical session is discarded afterwards, so no temporary object outlives
// the call.
//
// An expression the server refuses, such as one that calls a function the same
// plan creates, is answered as refused beside the spelling of the others, since
// the catalog cannot hold it. Where the server refuses for a reason that says
// nothing about an expression, such as a role that may not create the probe or a
// base type this connection cannot see, the domain is returned with Resolved
// false and the reason rather than omitted. It returns nil where the session
// could not open its rolled-back transaction.
func ProbeDomainExpressions(
	ctx context.Context,
	session schemaext.ProbeSession,
	dialect string,
	probes []DomainExpressionProbe,
) (map[string]DomainExpression, error) {
	if session == nil {
		return nil, fmt.Errorf("resolve domain expressions: probe session is nil")
	}
	if len(probes) == 0 {
		return nil, nil
	}
	return resolveProbes(ctx, session, dialect, "resolve domain expressions", probes,
		func(probe DomainExpressionProbe) (string, string) { return probe.Key, probe.Object },
		resolveOneDomainExpression)
}

// resolveOneDomainExpression asks about one domain. The declaration is put
// through the server as a whole, and only where the server refuses it is each
// expression asked on its own, so that one refused expression leaves the others
// compared.
func resolveOneDomainExpression(
	ctx context.Context,
	tx *sql.Tx,
	dialect string,
	index int,
	probe DomainExpressionProbe,
) (DomainExpression, error) {
	if probe.BaseType == "" {
		return DomainExpression{}, nil
	}
	if len(probe.Checks) == 0 && probe.Default == "" {
		return DomainExpression{Resolved: true}, nil
	}
	if err := probetext.Fragments(dialect, append([]string{probe.BaseType, probe.Default}, probe.Checks...)...); err != nil {
		return DomainExpression{}, err
	}
	name := fmt.Sprintf("pg_temp.ptah_domain_probe_%d", index)
	whole, refused, err := askDomain(ctx, tx, name, probe)
	switch {
	case err != nil:
		return DomainExpression{}, err
	case refused == nil:
		return whole, nil
	case uncontainedOnly(refused) != nil:
		return DomainExpression{}, refused
	}
	// A domain without the expressions is the control: where the server refuses
	// it too, the refusal says nothing about an expression.
	if _, refused, err := askDomain(ctx, tx, name, DomainExpressionProbe{Key: probe.Key, BaseType: probe.BaseType}); err != nil || refused != nil {
		return unansweredDomain(refused), err
	}
	answer := DomainExpression{Resolved: true}
	for _, check := range probe.Checks {
		one, refused, err := askDomain(ctx, tx, name, DomainExpressionProbe{Key: probe.Key, BaseType: probe.BaseType, Checks: []string{check}})
		switch {
		case err != nil:
			return DomainExpression{}, err
		case refused == nil:
			answer.Checks = append(answer.Checks, one.Checks...)
		case !judgesExpression(refused):
			return unansweredDomain(refused), nil
		default:
			answer.Checks = append(answer.Checks, ExpressionAnswer{Refused: refused.Error()})
		}
	}
	if probe.Default == "" {
		return answer, nil
	}
	one, refused, err := askDomain(ctx, tx, name, DomainExpressionProbe{Key: probe.Key, BaseType: probe.BaseType, Default: probe.Default})
	switch {
	case err != nil:
		return DomainExpression{}, err
	case refused == nil:
		answer.Default = one.Default
	case !judgesExpression(refused):
		return unansweredDomain(refused), nil
	default:
		answer.Default = ExpressionAnswer{Refused: refused.Error()}
	}
	return answer, nil
}

func unansweredDomain(refused error) DomainExpression {
	if refused == nil {
		return DomainExpression{}
	}
	return DomainExpression{Unanswered: refused.Error()}
}

// judgesExpression reports whether a refusal is about the expression sent, by
// the class of its SQLSTATE: a syntax error, a name or a function that is not
// there, a schema that is not there, a value the base type does not take, or a
// construct a CHECK does not allow. A refusal for lack of privilege, a timeout
// and a lost connection are none of these, and the catalog may hold the very
// expression they stopped.
func judgesExpression(refused error) bool {
	var state interface{ SQLState() string }
	if !errors.As(refused, &state) || state.SQLState() == insufficientPrivilege || len(state.SQLState()) < 2 {
		return false
	}
	return slices.Contains([]string{"0A", "22", "3F", "42"}, state.SQLState()[:2])
}

// askDomain creates one probe domain with the expressions of probe and reads
// them back. refused is the server's refusal of the declaration, and err what
// else went wrong.
//
// Each probe runs inside its own savepoint. A declaration the server refuses
// aborts the transaction, and without the savepoint the first refused
// expression would take every later probe with it, reporting a whole schema as
// uncomparable because one domain was.
func askDomain(ctx context.Context, tx *sql.Tx, name string, probe DomainExpressionProbe) (answer DomainExpression, refused, err error) {
	var statement strings.Builder
	fmt.Fprintf(&statement, "CREATE DOMAIN %s AS %s\n", name, probe.BaseType)
	if probe.Default != "" {
		statement.WriteString(" DEFAULT " + probe.Default + "\n")
	}
	for i, check := range probe.Checks {
		fmt.Fprintf(&statement, " CONSTRAINT ptah_check_%05d CHECK (%s\n)", i, check)
	}

	const savepoint = "ptah_domain_probe"
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return DomainExpression{}, nil, fmt.Errorf("resolve domain expressions: savepoint: %w", err)
	}
	if refused := probetext.Exec(ctx, tx, statement.String()); refused != nil {
		if _, rollbackErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); rollbackErr != nil {
			return DomainExpression{}, nil, fmt.Errorf(
				"resolve domain expressions: roll back to savepoint after %q: %w",
				strings.TrimSpace(probe.Key),
				rollbackErr,
			)
		}
		return DomainExpression{}, refused, nil
	}

	expression := DomainExpression{Resolved: true}
	if probe.Default != "" || len(probe.Checks) > 0 {
		if expression, err = readDomain(ctx, tx, name); err != nil {
			return DomainExpression{}, nil, fmt.Errorf("resolve domain expressions: read back %q: %w", strings.TrimSpace(probe.Key), err)
		}
	}
	if len(expression.Checks) != len(probe.Checks) {
		return DomainExpression{}, nil, fmt.Errorf("resolve domain expressions: %q holds %d CHECK constraints after %d were created",
			strings.TrimSpace(probe.Key), len(expression.Checks), len(probe.Checks))
	}
	if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); err != nil {
		return DomainExpression{}, nil, fmt.Errorf("resolve domain expressions: release probe: %w", err)
	}
	return expression, nil, nil
}

// readDomain reads the default and the constraints the server stored for name,
// the constraints in the order of their names, which is the order the probe
// numbered them in.
func readDomain(ctx context.Context, tx *sql.Tx, name string) (_ DomainExpression, resultErr error) {
	expression := DomainExpression{Resolved: true}
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(pg_get_expr(t.typdefaultbin, 0), t.typdefault, '') FROM pg_type t WHERE t.oid = $1::regtype", name).
		Scan(&expression.Default.SQL); err != nil {
		return DomainExpression{}, err
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT pg_get_expr(c.conbin, c.conrelid)
		FROM pg_constraint c
		WHERE c.contypid = $1::regtype AND c.contype = 'c'
		ORDER BY c.conname`, name)
	if err != nil {
		return DomainExpression{}, err
	}
	defer func() { resultErr = errors.Join(resultErr, rows.Close()) }()
	for rows.Next() {
		var check ExpressionAnswer
		if err := rows.Scan(&check.SQL); err != nil {
			return DomainExpression{}, err
		}
		expression.Checks = append(expression.Checks, check)
	}
	return expression, rows.Err()
}
