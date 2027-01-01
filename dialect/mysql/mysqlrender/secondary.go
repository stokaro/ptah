package mysqlrender

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlsecondary"
)

// SecondaryEngineOption returns the value of the SECONDARY_ENGINE option CREATE
// TABLE writes for the secondary engine a table's facets state, or "" for a
// table that states none. An engine on a target without [capability.SecondaryEngine] is refused
// with [ptaherr.ErrUnsupportedFeature].
func SecondaryEngineOption(facets schemaext.Facets, caps capability.Capabilities) (string, error) {
	engine, _, err := mysqlsecondary.Engine(facets)
	if err != nil || engine == "" {
		return "", err
	}
	if err := requireSecondaryEngine(caps, "SECONDARY_ENGINE"); err != nil {
		return "", err
	}
	return mysqlsecondary.EngineSQL(engine), nil
}

// NotSecondaryClause returns the attribute a column definition writes for a
// column kept out of the secondary engine, or "" for any other column, with
// the refusal [SecondaryEngineOption] has.
func NotSecondaryClause(facets schemaext.Facets, caps capability.Capabilities) (string, error) {
	excluded, _, err := mysqlsecondary.Column(facets)
	if err != nil || !excluded {
		return "", err
	}
	if err := requireSecondaryEngine(caps, "NOT SECONDARY"); err != nil {
		return "", err
	}
	return "NOT SECONDARY", nil
}

func requireSecondaryEngine(caps capability.Capabilities, clause string) error {
	if caps.Has(capability.SecondaryEngine) {
		return nil
	}
	return fmt.Errorf("%w: %s needs MySQL 8.0.17 or later, and the target lacks capability %s",
		ptaherr.ErrUnsupportedFeature, clause, capability.SecondaryEngine)
}

func validateSetSecondaryEngine(ctx renderer.ExtensionContext, op *mysqlsecondary.SetEngine) error {
	if platform.NormalizeDialect(ctx.Target) != platform.MySQL {
		return renderer.UnsupportedExtension(ctx.Target, mysqlsecondary.SetEngineKind, ast.AlterExtension)
	}
	if err := requireSecondaryEngine(ctx.Capabilities, "SECONDARY_ENGINE"); err != nil {
		return err
	}
	return op.Validate()
}

// renderSetSecondaryEngine writes the change as a statement of its own:
// measured on MySQL 8.0.18, a statement that clears the engine and changes the
// table too is refused with error 3890. The parent's algorithm and lock are
// left out, since the statement changes the table's metadata alone.
func renderSetSecondaryEngine(ctx renderer.ExtensionContext, op *mysqlsecondary.SetEngine) ([]string, error) {
	if ctx.Parent == nil {
		return nil, fmt.Errorf("%w: MySQL secondary engine change has no ALTER TABLE parent", ptaherr.ErrInvalidSchemaDiff)
	}
	return []string{"ALTER TABLE " + QuoteQualifiedIdentifier(ctx.Parent.Name) + " SECONDARY_ENGINE = " + mysqlsecondary.EngineSQL(op.Engine) + ";"}, nil
}
