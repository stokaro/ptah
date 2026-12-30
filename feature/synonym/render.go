package synonym

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/sqlident"
)

// Handlers returns the render descriptor of an [Operation], for SQL Server
// and Oracle.
func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{renderer.TypedHandler(&Operation{}, ast.StatementExtension, validate, render)}
}

func validate(ctx renderer.ExtensionContext, value *Operation) error {
	if !supported(ctx.Target) {
		return renderer.UnsupportedExtension(ctx.Target, OperationKind, ast.StatementExtension)
	}
	if err := value.Validate(); err != nil {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
	}
	if value.Action == Create || value.Action == Retarget {
		if err := validateTarget(ctx.Target, value.Synonym.Synonym); err != nil {
			return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
		}
	}
	if value.Action == Compile && platform.NormalizeDialect(ctx.Target) != platform.Oracle {
		return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff,
			Message: "compiling a synonym is Oracle's ALTER SYNONYM ... COMPILE, and " + ctx.Target + " has no such statement"}
	}
	return nil
}

// render writes the statements of one operation.
//
// The target is a name, not a body, so it is quoted part by part like the
// alias: written verbatim, it would break on the first reserved word or space.
// An empty middle part stays empty, which is how SQL Server spells a linked
// server name without a database. Oracle can replace a synonym in one
// statement. SQL Server requires a drop followed by a create.
func render(ctx renderer.ExtensionContext, value *Operation) ([]string, error) {
	synonym := value.Synonym
	quote := quoter(ctx.Target)
	alias := quoteParts(quote, []string{synonym.Schema, synonym.Name})
	parts := TargetPartsFor(ctx.Target, synonym.Target)
	first := 0
	for first < 3 && parts[first] == "" {
		first++
	}
	target := quoteParts(quote, parts[first:])
	drop := "DROP SYNONYM" + dropGuard(ctx) + " " + alias + ";"
	verb := "CREATE"
	var statements []string
	switch value.Action {
	case Compile:
		return []string{compileIfInvalid(synonym.Synonym, alias)}, nil
	case Drop:
		return []string{drop}, nil
	case Retarget:
		if platform.NormalizeDialect(ctx.Target) == platform.Oracle {
			verb = "CREATE OR REPLACE"
		} else {
			statements = append(statements, drop)
		}
	}
	if synonym.Comment != "" {
		statements = append(statements, sqlutil.LineComment(synonym.Comment))
	}
	return append(statements, verb+" SYNONYM "+alias+" FOR "+target+";"), nil
}

// compileIfInvalid is the Oracle block that compiles the synonym written as
// alias when the catalog holds it INVALID, and does nothing otherwise.
//
// The condition is not caution. Measured on 23.26.3, ALTER SYNONYM ... COMPILE
// on a VALID synonym marks every routine that names it INVALID, so a compile
// that ran whatever the status would break the routines the plan has just
// created through the synonym. A routine that names the synonym validates it
// when it compiles, so the synonym the block finds INVALID is one nothing in
// the plan reads.
func compileIfInvalid(synonym Synonym, alias string) string {
	owner := "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
	if synonym.Schema != "" {
		owner = oracleLiteral(sqlident.StoredName(platform.Oracle, synonym.Schema))
	}
	return "BEGIN\n" +
		"  FOR invalid IN (SELECT NULL FROM all_objects WHERE owner = " + owner +
		" AND object_name = " + oracleLiteral(sqlident.StoredName(platform.Oracle, synonym.Name)) + " AND object_type = 'SYNONYM' AND status = 'INVALID') LOOP\n" +
		"    EXECUTE IMMEDIATE " + oracleLiteral("ALTER SYNONYM "+alias+" COMPILE") + ";\n" +
		"  END LOOP;\n" +
		"END;"
}

func oracleLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// dropGuard is the IF EXISTS a drop carries where the target has one: every
// SQL Server release Ptah supports, and an Oracle release whose capabilities
// say so.
func dropGuard(ctx renderer.ExtensionContext) string {
	if platform.NormalizeDialect(ctx.Target) == platform.SQLServer || ctx.Capabilities.Has(capability.ObjectExistenceGuards) {
		return " IF EXISTS"
	}
	return ""
}

func quoter(target string) func(string) string {
	if platform.NormalizeDialect(target) == platform.Oracle {
		return func(name string) string { return sqlident.ModelIdent(platform.Oracle, name) }
	}
	return func(name string) string { return "[" + strings.ReplaceAll(name, "]", "]]") + "]" }
}

// quoteParts quotes each present part and joins them with dots. A leading
// empty part is left out, and an empty part after a present one stays empty.
func quoteParts(quote func(string) string, parts []string) string {
	written := make([]string, 0, len(parts))
	for _, value := range parts {
		switch {
		case value == "" && len(written) == 0:
		case value == "":
			written = append(written, "")
		default:
			written = append(written, quote(value))
		}
	}
	return strings.Join(written, ".")
}
