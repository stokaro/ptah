package mssql

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/mysqlroutine"
)

// SQL Server hosts scalar and table-valued functions, and the header it needs
// is close enough to the shared declaration that most of it renders straight
// through. Everything below was measured on SQL Server 2025 (RTM-CU8),
// 17.0.4075.5:
//
//   - `CREATE OR ALTER FUNCTION` is accepted. That is worth more here than on
//     the MySQL family, which has no such form and plans a replacement as a
//     DROP followed by a CREATE -- a pair whose first half destroys the
//     operator's function if the second is refused. On this target a
//     replacement is one statement, so that hazard does not arise.
//   - `CREATE FUNCTION IF NOT EXISTS` is `Incorrect syntax near the keyword
//     'IF'`, the same refusal CREATE SEQUENCE and CREATE SECURITY POLICY draw.
//     A declaration asking for the guard gets `CREATE OR ALTER` instead, which
//     is idempotent in the way the guard was asking for.
//   - `DROP FUNCTION IF EXISTS` is accepted, so the drop needs no catalog test.
//   - `LANGUAGE SQL` is `Incorrect syntax near 'LANGUAGE'`. T-SQL has no
//     LANGUAGE clause at all; the body's language is the engine's own.
//   - `WITH SCHEMABINDING` is accepted, and the catalog reports it back as
//     sys.sql_modules.is_schema_bound.

// renderCreateFunction renders a T-SQL CREATE FUNCTION.
//
// A function whose declared language this target does not run is named and
// skipped rather than refused, which is the answer the MySQL family already
// reached for the same situation and for a reason that applies unchanged here:
// one schema is applied across several dialects, and a declaration cannot yet
// say which dialect it belongs to. Refusing would break a workflow that works
// today. The predicate is [mysqlroutine.RunsLanguage] rather than a comparison
// written here, because the planner has to reach the same answer -- it must not
// plan a drop whose create this branch is about to skip.
//
// Only a declared language lands here. A routine that declares none is in this
// target's own, SQL, and is generated.
func (r *Renderer) renderCreateFunction(node *ast.CreateFunctionNode) error {
	// A procedure is gated on its own key. The two are one catalog object
	// differing in one property, but a target can host one and not the other,
	// and refusing a procedure under the function key would say the wrong
	// thing about which one is missing.
	if node.IsProcedure() {
		if r.refuses(capability.Procedures, "CREATE PROCEDURE", node.Name) {
			return nil
		}
	} else if r.refuses(capability.Functions, "CREATE FUNCTION", node.Name) {
		return nil
	}
	// SQL Server runs T-SQL alone, so no other language is passed.
	if !mysqlroutine.RunsLanguage(node.Language, nil) {
		language := strings.ToLower(strings.TrimSpace(node.Language))
		r.w.WriteLinef(
			"-- SQLSERVER: CREATE FUNCTION %s declares language %s, which this target does not run; skipped.",
			escapeIdentifier(node.Name), language)
		r.w.WriteLinef(
			"--   If this body is T-SQL, declare language=\"sql\" or no language.")
		return nil
	}
	// A parameter default is accepted by the engine and then invisible to
	// everyone. sys.parameters reports has_default_value = 0 for
	// `@b varchar(50) = 'x'` -- SQL Server records defaults for CLR parameters
	// only -- so the reader cannot see it, and a function created with one
	// would be reported as differing from its own declaration on every run.
	// Naming it and creating nothing is the only answer that does not lie.
	if parameterCarriesDefault(node.Parameters) {
		r.w.WriteLinef("-- SQLSERVER: %s %q declares a parameter default, which the catalog does not "+
			"report back, so it would be replanned on every run; it is not created.",
			routineWord(node), node.Name)
		return nil
	}
	clause, err := withClause(node)
	if err != nil {
		return err
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// Volatility is the one declared attribute with no T-SQL clause, and only a
	// value other than the default is worth a sentence. Determinism here is the
	// engine's verdict on the body rather than something a header states, so a
	// declaration asking for IMMUTABLE is asking for something no clause grants.
	// VOLATILE is what an unset declaration canonicalizes to and what a function
	// written here reports back, so naming that would be noise on every run.
	if volatility := strings.ToUpper(strings.TrimSpace(node.Volatility)); volatility != "" && volatility != "VOLATILE" {
		r.w.WriteLinef("-- SQLSERVER: %s %q declares %s, which T-SQL has no clause for; "+
			"determinism is inferred by the engine from the body.", routineWord(node), node.Name, volatility)
	}

	// CREATE OR ALTER is used for both the plain and the replacing form. The
	// engine accepts it on a name that does not exist yet, so it is the create
	// as well as the replace, and it is what a declaration asking for
	// IF NOT EXISTS gets -- that clause does not parse here.
	if node.IsProcedure() {
		// A procedure takes its parameters without parentheses in T-SQL, and
		// `CREATE PROCEDURE p(@a int)` is `Incorrect syntax near '('`. It also
		// has no RETURNS: that clause is what separates the two statements.
		r.w.WriteLinef("CREATE OR ALTER PROCEDURE %s %s", escapeQualifiedIdentifier(node.Name),
			strings.TrimSpace(node.Parameters))
	} else {
		r.w.WriteLinef("CREATE OR ALTER FUNCTION %s(%s)", escapeQualifiedIdentifier(node.Name),
			strings.TrimSpace(node.Parameters))
		r.w.WriteLinef("RETURNS %s", strings.TrimSpace(node.Returns))
	}
	if clause != "" {
		r.w.WriteLinef("%s", clause)
	}
	r.w.WriteLinef("AS")
	r.w.WriteLinef("%s;", strings.TrimSpace(node.Body))
	return nil
}

// withClause returns the WITH list of a routine's header, or the empty string
// for one that states no option and runs as its caller.
//
// SECURITY DEFINER has a T-SQL spelling: `EXECUTE AS OWNER`, which the
// catalog reports back as a principal id on
// sys.sql_modules.execute_as_principal_id. The SQL Server owner's routine
// options facet states the rest: a named principal, written `EXECUTE AS
// N'auditor'`, SCHEMABINDING, RETURNS NULL ON NULL INPUT and RECOMPILE.
// CALLER is the default and needs no clause, which is what INVOKER means, so
// a named principal beside INVOKER contradicts itself and is refused. A
// setting this target has no clause for is refused too, rather than created
// without it.
func withClause(node *ast.CreateFunctionNode) (string, error) {
	for _, kind := range node.Facets.Kinds() {
		if kind != mssqlschema.RoutineOptionsKind {
			return "", fmt.Errorf("%w: %s %q carries %q, which SQL Server has no clause for",
				ptaherr.ErrUnsupportedFeature, routineWord(node), node.Name, kind)
		}
	}
	options, _, err := mssqlschema.RoutineOptionsOf(node.Facets)
	if err != nil {
		return "", err
	}
	clauses := options.Clauses()
	security := strings.ToUpper(strings.TrimSpace(node.Security))
	switch {
	case options.Principal != "" && security == "INVOKER":
		return "", fmt.Errorf("%w: %s %q runs as its caller and as %q at once; a named principal is a definer's rights",
			ptaherr.ErrUnsupportedFeature, routineWord(node), node.Name, options.Principal)
	case options.Principal != "":
		clauses = append(clauses, "EXECUTE AS N'"+strings.ReplaceAll(options.Principal, "'", "''")+"'")
	case security == "DEFINER":
		clauses = append(clauses, "EXECUTE AS OWNER")
	}
	if len(clauses) == 0 {
		return "", nil
	}
	return "WITH " + strings.Join(clauses, ", "), nil
}

// renderDropFunction renders a T-SQL DROP FUNCTION.
//
// The IF EXISTS clause is accepted, unlike its counterpart on CREATE, so the
// guarded form needs no catalog test.
func (r *Renderer) renderDropFunction(node *ast.DropFunctionNode) error {
	if node.IsProcedure() {
		if r.refuses(capability.Procedures, "DROP PROCEDURE", node.Name) {
			return nil
		}
	} else if r.refuses(capability.Functions, "DROP FUNCTION", node.Name) {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	guard := ""
	if node.IfExists {
		guard = "IF EXISTS "
	}
	// DROP PROCEDURE and DROP FUNCTION are different statements: the server
	// answers the wrong one with "Cannot drop the procedure ... because it
	// does not exist", naming an object that is right there.
	statement := "DROP FUNCTION"
	if node.IsProcedure() {
		statement = "DROP PROCEDURE"
	}
	r.w.WriteLinef("%s %s%s;", statement, guard, escapeQualifiedIdentifier(node.Name))
	return nil
}

// parameterCarriesDefault reports whether a declared parameter list assigns a
// default to any argument.
//
// It is a shape test, not a parser: an `=` outside quotes is enough, because
// the parameter list has no other use for one.
func parameterCarriesDefault(parameters string) bool {
	inQuote := false
	for i := 0; i < len(parameters); i++ {
		switch parameters[i] {
		case '\'':
			inQuote = !inQuote
		case '=':
			if !inQuote {
				return true
			}
		}
	}
	return false
}

// routineWord names the object a diagnostic is about, so a message on a
// procedure does not call it a function.
func routineWord(node *ast.CreateFunctionNode) string {
	if node.IsProcedure() {
		return "procedure"
	}
	return "function"
}
