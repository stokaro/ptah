// Package typeprobe asks a connected PostgreSQL server to spell the CHECK and
// default of declared domains for the owner of package pgtype, so a
// comparison holds the server's spelling on both sides. Every probe runs
// inside a rolled-back transaction of the session it is given, on a domain in
// the session's temporary schema; nothing it creates survives the call.
package typeprobe

import (
	"cmp"
	"context"
	"fmt"
	"strconv"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/dbexprprobe"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/sqlident"
)

// Service attaches the server's spelling of each declared domain the database
// also holds. Its zero value is ready for concurrent use.
//
// PostgreSQL stores a domain's CHECK and default as parse trees and prints
// them back from the tree: parentheses appear, literals gain casts, and `IN`
// becomes `= ANY (ARRAY[...])`. A declaration compared as written never agrees
// with the catalog (stokaro/ptah#1717). The declaration is put through the same
// server: a domain over the declared base type, with the declared CHECK
// constraints and default, is created in pg_temp and its stored expressions are
// read back.
//
// A refusal is not an error. An expression the server refuses, such as a call of
// a function the same plan creates, is attached as refused, and a server that
// answers nothing, such as one whose role may not create the probe, leaves its
// reason; see [pgtype.NormalizedDomain]. Only domains the
// database holds and that state a CHECK or a default are probed; one being
// created carries its declaration into CREATE DOMAIN unchanged.
type Service struct{}

// probe is one declared domain to ask about.
type probe struct {
	object schemaext.Object
	value  *pgtype.DesiredDomain
}

// NormalizeObjects returns every declared domain, with Normalized attached to
// those the server answered for. A session that could not open an isolated
// transaction answers nothing, and the declarations come back unchanged, as
// does a declaration whose answer the model cannot hold.
func (Service) NormalizeObjects(ctx context.Context, request schemaext.NormalizationRequest) (schemaext.NormalizationResult, error) {
	if ctx == nil {
		return schemaext.NormalizationResult{}, fmt.Errorf("%w: normalization requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.NormalizationResult{}, err
	}
	if !platform.IsPostgresFamily(request.Target) {
		return schemaext.NormalizationResult{}, fmt.Errorf("%w: PostgreSQL domain normalization on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if request.Session == nil {
		return schemaext.NormalizationResult{}, fmt.Errorf("%w: normalization requires a probe session", schemaext.ErrInvalidValue)
	}
	probes, asked, err := heldProbes(request)
	if err != nil {
		return schemaext.NormalizationResult{}, err
	}
	result := schemaext.NormalizationResult{Complete: true, Desired: request.Desired}
	if len(probes) == 0 {
		return result, nil
	}
	answers, err := dbexprprobe.ProbeDomainExpressions(ctx, request.Session, request.Target, asked)
	if err != nil {
		return schemaext.NormalizationResult{}, err
	}
	for i, probe := range probes {
		answer, found := answers[asked[i].Key]
		if !found {
			continue
		}
		value := probe.value.Copy()
		value.Normalized = normalized(answer)
		// An answer the model cannot hold is a server this probe does not
		// understand, which is unanswered rather than a failed comparison.
		if pgtype.ValidateDesiredDomain(value) != nil {
			continue
		}
		result.Desired.Objects, err = result.Desired.Objects.Replace(schemaext.Object{Ref: probe.object.Ref, Value: value})
		if err != nil {
			return schemaext.NormalizationResult{}, err
		}
	}
	return result, ctx.Err()
}

// normalized is answer as the model holds it. A declaration that was not put
// through the server is unanswered too, and the probe warned why.
func normalized(answer dbexprprobe.DomainExpression) *pgtype.NormalizedDomain {
	if !answer.Resolved {
		return &pgtype.NormalizedDomain{Unanswered: cmp.Or(answer.Unanswered, "its text was not sent to the server")}
	}
	result := &pgtype.NormalizedDomain{Default: pgtype.NormalizedExpression(answer.Default)}
	for _, check := range answer.Checks {
		result.Checks = append(result.Checks, pgtype.NormalizedExpression(check))
	}
	return result
}

// heldProbes selects the declared domains the database holds, by identity,
// that state a CHECK or a default, beside the question each asks the server.
// The default is asked as SQL: an expression as written, and a literal as a
// quoted string, which the server casts to the base type.
func heldProbes(request schemaext.NormalizationRequest) ([]probe, []dbexprprobe.DomainExpressionProbe, error) {
	current, err := request.Current.Objects.All()
	if err != nil {
		return nil, nil, err
	}
	held := make(map[objectidentity.Key]*pgtype.ObservedDomain)
	for _, object := range current {
		if domain, ok := object.Value.(*pgtype.ObservedDomain); ok {
			held[object.Ref.Key()] = domain
		}
	}
	objects, err := request.Desired.Objects.All()
	if err != nil {
		return nil, nil, err
	}
	var (
		probes []probe
		asked  []dbexprprobe.DomainExpressionProbe
	)
	for _, object := range objects {
		value, ok := object.Value.(*pgtype.DesiredDomain)
		if !ok {
			return nil, nil, fmt.Errorf("%w: unexpected domain declaration %T", schemaext.ErrInvalidValue, object.Value)
		}
		if err := pgtype.ValidateRef(object.Ref); err != nil {
			return nil, nil, err
		}
		defaultSQL := value.DefaultExpr
		if defaultSQL == "" && value.Default != "" {
			defaultSQL = sqlident.StringLiteral(value.Default)
		}
		observed := held[object.Ref.Key()]
		if observed == nil || len(value.Checks) == 0 && defaultSQL == "" {
			continue
		}
		// The catalog's spelling names the base type for this connection, which
		// a declaration that leaves its schema out may not.
		base := value.BaseType
		if pgtypename.Same(base, observed.BaseType, request.Identifiers.DefaultSchema) {
			base = observed.BaseType
		}
		checks := make([]string, 0, len(value.Checks))
		for _, check := range value.Checks {
			checks = append(checks, check.Expression)
		}
		probes = append(probes, probe{object: object, value: value})
		asked = append(asked, dbexprprobe.DomainExpressionProbe{Key: strconv.Itoa(len(asked)), BaseType: base,
			Checks: checks, Default: defaultSQL, Object: "domain " + object.Ref.Path()})
	}
	return probes, asked, nil
}
