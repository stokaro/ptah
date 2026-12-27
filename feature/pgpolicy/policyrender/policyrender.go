// Package policyrender validates and renders the PostgreSQL row-security
// operation payloads of package pgpolicy for the PostgreSQL family, and lowers
// a new table's row-security switches into the statements that follow its
// CREATE TABLE. It reads captured target facts only and never opens a database
// connection.
//
// Capability gating stays with the PostgreSQL-family renderer: each payload
// names the capability it needs and the object a skip line names, and a target
// without the key writes the skip and records the omission, as it does for its
// own capability-gated objects.
package policyrender

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlutil"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlscript"
	"ptah.run/internal/tableref"
)

// Handlers returns independent statement handlers for both payloads, for a
// composition that joins them with other owners' handlers.
func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{
		renderer.TypedHandler(&pgpolicy.PolicyOperation{}, ast.StatementExtension, validatePolicy, renderPolicy),
		renderer.TypedHandler(&pgpolicy.PolicyCommentOperation{}, ast.StatementExtension, validateComment, renderComment),
		renderer.TypedHandler(&pgpolicy.TableStateOperation{}, ast.StatementExtension, validateTableState, renderTableState),
	}
}

// Registry returns the statement handlers for both payloads. Each call returns
// an independent registry.
func Registry() (renderer.Extensions, error) { return renderer.NewExtensions(Handlers()...) }

// ValidateTableFacets checks the row-security switches among a table's
// facets. Other kinds belong to their own owners; the composition that selected
// this one decides whether they are accepted.
func ValidateTableFacets(facets schemaext.Facets) error {
	declared, found, err := schemaext.FacetAs[*pgpolicy.DesiredTableState](facets, pgpolicy.TableStateKind)
	if err != nil || !found {
		return err
	}
	return pgpolicy.ValidateDesiredTableState(declared)
}

// LowerCoverage interprets the row-security claims a whole-schema render
// meets. A table whose declaration leaves its switches to the owner's default
// (see [pgpolicy.DefaultedSwitches]) gets no switch statement: a render writes
// what the schema declares, and a migration that creates the table enables it
// in a step of its own. The claim is answered here and leaves the account;
// every other claim stays.
func LowerCoverage(coverage schemaext.Coverage) (schemaext.Coverage, error) {
	subjects := coverage.SubjectRecords()
	kept := slices.DeleteFunc(slices.Clone(subjects), func(record schemaext.SubjectCoverage) bool {
		return record.Kind == pgpolicy.TableStateKind && record.Knowledge.State == schemaext.Defaulted
	})
	if len(kept) == len(subjects) {
		return coverage, nil
	}
	return schemaext.NewCoverage(coverage.Representation(), coverage.KindRecords(), kept)
}

// LowerTableFacets returns the statements that give a new table its declared
// row-security switches, to run after its CREATE TABLE, and the facets the
// statement itself still carries. table is the name the CREATE TABLE writes,
// qualified with its schema or not. A
// table created by the plan had no rows anyone could read before it, so the
// statements leave access unchanged.
func LowerTableFacets(table string, facets schemaext.Facets) ([]ast.ExtensionPayload, schemaext.Facets, error) {
	declared, found, err := schemaext.FacetAs[*pgpolicy.DesiredTableState](facets, pgpolicy.TableStateKind)
	if err != nil {
		return nil, schemaext.Facets{}, err
	}
	if !found {
		return nil, facets, nil
	}
	if err := pgpolicy.ValidateDesiredTableState(declared); err != nil {
		return nil, schemaext.Facets{}, err
	}
	rest := facets.Without(pgpolicy.TableStateKind)
	if !declared.Enabled && !declared.Forced {
		return nil, rest, nil
	}
	ref, ok := tableref.Parse(table)
	if !ok {
		return nil, schemaext.Facets{}, fmt.Errorf("%w: row-security switches on %q, which is not a table name", schemaext.ErrInvalidValue, table)
	}
	operation := &pgpolicy.TableStateOperation{Schema: ref.Schema, Table: ref.Name, Change: pgpolicy.TableStateChange{
		Before: &pgpolicy.ObservedTableState{}, After: new(*declared),
		Access: pgpolicy.CreatedTableAccess(),
	}}
	return []ast.ExtensionPayload{operation}, rest, nil
}

func validatePolicy(ctx renderer.ExtensionContext, value *pgpolicy.PolicyOperation) error {
	if !platform.IsPostgresFamily(ctx.Target) {
		return renderer.UnsupportedExtension(ctx.Target, pgpolicy.PolicyOperationKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	return nil
}

func validateTableState(ctx renderer.ExtensionContext, value *pgpolicy.TableStateOperation) error {
	if !platform.IsPostgresFamily(ctx.Target) {
		return renderer.UnsupportedExtension(ctx.Target, pgpolicy.TableStateOperationKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	return nil
}

func validateComment(ctx renderer.ExtensionContext, value *pgpolicy.PolicyCommentOperation) error {
	if !platform.IsPostgresFamily(ctx.Target) {
		return renderer.UnsupportedExtension(ctx.Target, pgpolicy.PolicyCommentOperationKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	return nil
}

// renderPolicy changes roles and clauses in place where ALTER POLICY can
// express the transition. Other definition changes use DROP and CREATE in
// the transaction required by the plan.
func renderPolicy(_ renderer.ExtensionContext, value *pgpolicy.PolicyOperation) ([]string, error) {
	name := quotePart(value.Name)
	table := qualifiedIdentifier(value.Schema, value.Table)
	if value.Change.CanAlter() {
		policy := value.Change.After
		// An omitted TO clause means PUBLIC in a declaration, but retaining
		// the existing role list in ALTER POLICY, so write the effective list.
		lines := []string{"ALTER POLICY " + name + " ON " + table + " TO " + roleList(policy.EffectiveRoles())}
		return []string{policyClauses(lines, policy)}, nil
	}
	var statements []string
	if value.Change.Before != nil {
		statements = append(statements, "DROP POLICY "+name+" ON "+table+";")
	}
	if value.Change.After != nil {
		statements = append(statements, CreateStatement(name, table, value.Change.After))
	}
	return statements, nil
}

// CreateStatement writes CREATE POLICY as PostgreSQL documents it, for the
// policy name and the table name given as rendered identifiers. What the
// declaration left out is left out of the statement, so the server applies its
// own default: PERMISSIVE, FOR ALL and TO PUBLIC. It writes the declared roles
// and clauses, never a server's normalized spelling of them, and the TO list in
// canonical order. A probe that asks a server to normalize a declaration sends
// this statement, so the server answers for the statement a plan would run.
func CreateStatement(name, table string, policy *pgpolicy.DesiredPolicy) string {
	head := []string{"CREATE POLICY", name, "ON", table}
	if policy.Composition == pgpolicy.Restrictive {
		head = append(head, "AS RESTRICTIVE")
	}
	if policy.Command != "" {
		head = append(head, "FOR", string(policy.Command))
	}
	if policy.Roles != nil {
		head = append(head, "TO", roleList(policy.Roles))
	}
	return policyClauses([]string{strings.Join(head, " ")}, policy)
}

// policyClauses adds the policy's clauses to lines. An expression may end in a
// line comment, whatever source declares it, so each closing parenthesis is
// written where the comment cannot take it in.
func policyClauses(lines []string, policy *pgpolicy.DesiredPolicy) string {
	if policy.Using != nil {
		lines = append(lines, "    USING ("+sqlscript.Enclosed(*policy.Using)+")")
	}
	if policy.WithCheck != nil {
		lines = append(lines, "    WITH CHECK ("+sqlscript.Enclosed(*policy.WithCheck)+")")
	}
	return strings.Join(lines, "\n") + "\n;"
}

// renderComment writes COMMENT ON POLICY, with NULL for an empty comment.
func renderComment(_ renderer.ExtensionContext, value *pgpolicy.PolicyCommentOperation) ([]string, error) {
	literal := "NULL"
	if value.Comment != "" {
		literal = sqlident.StringLiteral(value.Comment)
	}
	return []string{"COMMENT ON POLICY " + quotePart(value.Name) + " ON " + qualifiedIdentifier(value.Schema, value.Table) + " IS " + literal + ";"}, nil
}

// roleList writes the TO list in canonical order: a keyword bare and a role
// name quoted, its bytes as they are.
func roleList(roles []pgpolicy.RoleSelector) string {
	parts := make([]string, len(roles))
	for i, role := range pgpolicy.CanonicalRoles(roles) {
		if role.Keyword != "" {
			parts[i] = string(role.Keyword)
			continue
		}
		parts[i] = sqlident.Quote(platform.Postgres, role.Name)
	}
	return strings.Join(parts, ", ")
}

// renderTableState writes the ALTER TABLE statements that set each switch the
// change moves. ENABLE comes before FORCE, so a table both enabled and forced
// is never forced while row security is off.
func renderTableState(_ renderer.ExtensionContext, value *pgpolicy.TableStateOperation) ([]string, error) {
	table := qualifiedIdentifier(value.Schema, value.Table)
	before, after := value.Change.Before, value.Change.After
	var statements []string
	if before.Enabled != after.Enabled {
		keyword := "DISABLE"
		if after.Enabled {
			keyword = "ENABLE"
		}
		statements = append(statements, "ALTER TABLE "+table+" "+keyword+" ROW LEVEL SECURITY;")
	}
	if before.Forced != after.Forced {
		keyword := "NO FORCE"
		if after.Forced {
			keyword = "FORCE"
		}
		statements = append(statements, "ALTER TABLE "+table+" "+keyword+" ROW LEVEL SECURITY;")
	}
	if after.Comment != "" {
		statements = append([]string{sqlutil.LineComment(strings.Join(strings.Fields(after.Comment), " "))}, statements...)
	}
	return statements, nil
}

// qualifiedIdentifier quotes each stored name separately, so a dot inside a
// name stays part of that name, and so does a quote character.
func qualifiedIdentifier(schema, name string) string {
	if strings.TrimSpace(schema) == "" {
		return quotePart(name)
	}
	return quotePart(schema) + "." + quotePart(name)
}

func quotePart(part string) string {
	return sqlident.Quote(platform.Postgres, part)
}
