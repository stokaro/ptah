package sqlschema

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/triggerdef"
	"ptah.run/internal/viewoptions"
)

// This file converts the schema objects beyond tables, indexes and enums that
// the SQL frontend parses. Before issue #932 every one of these nodes fell off
// the end of ToDatabase's switch, so a CREATE VIEW in a --schema-file parsed
// cleanly and then vanished from the rendered schema.

// toSequence converts a CREATE SEQUENCE without its owner, which
// [appendSequence] reads.
func toSequence(node *ast.CreateSequenceNode, sourcePlatform string) schemamodel.Sequence {
	return schemamodel.Sequence{
		Name:        normalizeSQLIdentifier(sourcePlatform, node.Name),
		Schema:      normalizeSQLIdentifier(sourcePlatform, node.Schema),
		AsType:      normalizeSQLIdentifier(sourcePlatform, node.AsType),
		Start:       node.Start,
		Increment:   node.Increment,
		MinValue:    node.MinValue,
		MaxValue:    node.MaxValue,
		Cache:       node.Cache,
		Cycle:       node.Cycle,
		IfNotExists: node.IfNotExists,
		Comment:     node.Comment,
	}
}

// appendCreateRole checks the full ordered document before Finalize can merge
// duplicate names. PostgreSQL refuses a repeated CREATE ROLE regardless of
// whether an earlier declaration was top-level or inside a selected DO branch.
func appendCreateRole(database *schemamodel.Database, document *Document, node *ast.CreateRoleNode, dialect string) error {
	role := toRole(node, dialect)
	if factsOf(dialect).statements.CreateRoleOnce || dialect == "" {
		sources := []*schemamodel.Database{database, document.base}
		for _, source := range sources {
			if source == nil {
				continue
			}
			for _, declared := range source.Roles {
				if declared.Name == role.Name {
					return fmt.Errorf("%w: CREATE ROLE %q repeats a role already declared in this desired schema", ErrUnmodeledStatement, role.Name)
				}
			}
		}
	}
	database.Roles = append(database.Roles, role)
	return nil
}

func toRole(node *ast.CreateRoleNode, sourcePlatform string) schemamodel.Role {
	return schemamodel.Role{
		Name:            roleName(sourcePlatform, node.Name),
		Group:           node.Group,
		Login:           node.Login,
		Password:        node.Password,
		Superuser:       node.Superuser,
		CreateDB:        node.CreateDB,
		CreateRole:      node.CreateRole,
		Inherit:         node.Inherit,
		Replication:     node.Replication,
		BypassRLS:       node.BypassRLS,
		BypassRLSStated: node.BypassRLSStated,
		ConnectionLimit: node.ConnectionLimit,
		ValidUntil:      node.ValidUntil,

		Comment:      node.Comment,
		DatabaseUser: node.DatabaseUser,
		LoginName:    roleName(sourcePlatform, node.LoginName),
	}
}

func appendView(ctx context.Context, database *schemamodel.Database, document *Document, statement ast.Node, sourcePlatform string) (bool, error) {
	switch node := statement.(type) {
	case *ast.CreateViewNode:
		return true, appendCreateView(ctx, database, document, node, sourcePlatform)
	case *ast.CreateMaterializedViewNode:
		view, err := toMaterializedView(node, sourcePlatform)
		if err != nil {
			return true, err
		}
		database.MaterializedViews = append(database.MaterializedViews, view)
		return true, nil
	default:
		return false, nil
	}
}

// toView is the view node declares. Its WITH options are held as
// [viewoptions.Normalize] spells them, and refused where it refuses them.
//
// The level of its check option is kept: WITH LOCAL CHECK OPTION declares a
// LOCAL view. A target whose check option has no level refuses the view when
// it renders it, so the reading does not decide for every target.
func toView(node *ast.CreateViewNode, sourcePlatform string) (schemamodel.View, error) {
	options, err := viewoptions.Normalize(node.Options)
	if err != nil {
		return schemamodel.View{}, fmt.Errorf("view %s: %w", node.Name, err)
	}
	return schemamodel.View{
		Facets:     node.Facets,
		Name:       normalizeSQLTableReference(sourcePlatform, node.Name),
		Body:       strings.TrimSpace(node.Body),
		WithCheck:  node.WithCheck,
		LocalCheck: node.WithCheck && node.LocalCheck,
		Security:   node.Security,
		Comment:    node.Comment,
		Options:    options,
		Attributes: slices.Clone(node.Attributes),
	}, nil
}

// toMaterializedView is the materialized view node declares, with its storage
// parameters held as [toView] holds a view's options.
func toMaterializedView(node *ast.CreateMaterializedViewNode, sourcePlatform string) (schemamodel.MaterializedView, error) {
	options, err := viewoptions.Normalize(node.Options)
	if err != nil {
		return schemamodel.MaterializedView{}, fmt.Errorf("materialized view %s: %w", node.Name, err)
	}
	return schemamodel.MaterializedView{
		Facets:  node.Facets,
		Name:    normalizeSQLTableReference(sourcePlatform, node.Name),
		Body:    strings.TrimSpace(node.Body),
		Comment: node.Comment,
		Options: options,
	}, nil
}

func toFunction(node *ast.CreateFunctionNode, sourcePlatform string) schemamodel.Function {
	function := schemamodel.Function{
		Name:       normalizeSQLTableReference(sourcePlatform, node.Name),
		Parameters: node.Parameters,
		Returns:    node.Returns,
		Language:   routineLanguage(node, sourcePlatform),
		Security:   node.Security,
		Volatility: node.Volatility,
		Settings:   node.Settings,
		Facets:     node.Facets,
		Body:       routineBody(node),
		Comment:    node.Comment,
	}
	function.Canonicalize()
	return function
}

// routineBody is the body the model keeps for node. The parse reads a
// SQL-standard `RETURN expression` body apart from its keyword, and the model
// keeps the keyword: it holds such a body as a catalog read prints it,
// `RETURN (a + b)`, and [routinebody.Of] tells it from a string by that word.
// Without it the expression is written inside dollar quotes, and PostgreSQL
// refuses `a + b` as a function body.
func routineBody(node *ast.CreateFunctionNode) string {
	body := strings.TrimSpace(node.Body)
	if node.BodyKind == ast.FunctionBodyReturn {
		return "RETURN " + body
	}
	return body
}

// routineLanguage is the language the model keeps for node. PostgreSQL takes
// a routine with a SQL-standard body that names no language as LANGUAGE sql,
// and a catalog read reports it so: measured on 18.6, `CREATE FUNCTION f(a
// int) RETURNS int RETURN a + 3` is recorded with lanname sql. Kept empty,
// the language is PL/pgSQL to the renderer, which writes a RETURN body in
// dollar quotes the server refuses, and a BEGIN ATOMIC body that reads a
// table is not ordered after the table.
func routineLanguage(node *ast.CreateFunctionNode, sourcePlatform string) string {
	sqlStandard := node.BodyKind == ast.FunctionBodyReturn || node.BodyKind == ast.FunctionBodyAtomic
	if node.Language == "" && sqlStandard && factsOf(sourcePlatform).routines == descriptor.RoutineQuotedBody {
		return "sql"
	}
	return node.Language
}

func toTrigger(node *ast.CreateTriggerNode, sourcePlatform string) schemamodel.Trigger {
	trigger := schemamodel.Trigger{
		Name:    normalizeSQLIdentifier(sourcePlatform, node.Name),
		Table:   normalizeSQLTableReference(sourcePlatform, node.Table),
		Timing:  node.Timing,
		Event:   triggerdef.Canonical(node.Event, func(column string) string { return storedTriggerColumn(sourcePlatform, column) }),
		ForEach: node.ForEach,
		Body:    strings.TrimSpace(node.Body),
		Comment: node.Comment,
		When:    strings.TrimSpace(node.When),
		// A transition table is a relation name, folded the way the server
		// folds it, because the catalog reports it folded.
		OldTable: normalizeSQLIdentifier(sourcePlatform, node.OldTable),
		NewTable: normalizeSQLIdentifier(sourcePlatform, node.NewTable),
		// A row alias is a name the body spells, kept as written.
		OldAlias:          node.OldAlias,
		NewAlias:          node.NewAlias,
		Disabled:          node.Disabled,
		FunctionArguments: node.FunctionArguments(),
		SQLMode:           node.SQLMode,
	}
	trigger.Canonicalize()
	if node.ExternalFunction && node.FunctionName != "" {
		trigger.ExecuteFunction = normalizeSQLTableReference(sourcePlatform, node.FunctionName)
	}
	return trigger
}

// storedTriggerColumn is a column of a trigger's UPDATE OF list as the server
// stores the column it names: a name longer than the server keeps is cut the
// way the reader cuts the column's own declaration, and keeps its quotes, so
// the event names the column the table holds. Without it the event keeps the
// whole name, the catalog reports the cut one, and every comparison plans the
// trigger again. A name the server keeps whole stays as written.
func storedTriggerColumn(sourcePlatform, column string) string {
	if !isQuotedSQLIdentifierPart(column) {
		return storedIdentifier(sourcePlatform, column)
	}
	name := unquoteSQLIdentifierPart(column)
	stored := storedIdentifier(sourcePlatform, name)
	if stored == name {
		return column
	}
	return `"` + strings.ReplaceAll(stored, `"`, `""`) + `"`
}

// refuseExistingEnum refuses a new type whose name an enum already holds, on an
// engine whose descriptor says a table's row type and an enum share names.
func refuseExistingEnum(databases []*schemamodel.Database, qualified, sourcePlatform string) error {
	if !factsOf(sourcePlatform).createdTypeNames {
		return nil
	}
	for _, holder := range databases {
		if len(holder.Enums) == 0 {
			continue
		}
		key := storedQualifiedName(sourcePlatform, unqualified(qualified, sourcePlatform))
		for _, enum := range holder.Enums {
			if storedQualifiedName(sourcePlatform, unqualified(enum.QualifiedName(), sourcePlatform)) == key {
				return fmt.Errorf("type %q already exists", qualified)
			}
		}
	}
	return nil
}

func appendEnum(database, base *schemamodel.Database, enum schemamodel.Enum, sourcePlatform string) error {
	qualified := enum.QualifiedName()
	databases := declaringDatabases(database, base)
	// A second CREATE in this script always fails. Definitions supplied by
	// other sources are merged separately, where identical declarations
	// agree and conflicting labels name both sources.
	if err := refuseExistingEnum([]*schemamodel.Database{database}, qualified, sourcePlatform); err != nil {
		return err
	}
	if factsOf(sourcePlatform).createdTypeNames && resolveTable(databases, qualified, sourcePlatform) != nil {
		return fmt.Errorf("type %q already exists", qualified)
	}
	database.Enums = append(database.Enums, enum)
	return nil
}

// appendCreateType routes a CREATE TYPE node to the bucket its type definition
// belongs in. An enum is the one definition the node carries; a type owner
// reads a domain or a composite type.
func appendCreateType(database, base *schemamodel.Database, node *ast.CreateTypeNode, sourcePlatform string) error {
	schema, name := normalizeSQLTableIdentifier(sourcePlatform, node.Name)
	if definition, ok := node.TypeDef.(*ast.EnumTypeDef); ok {
		return appendEnum(database, base, schemamodel.Enum{
			Name:   schemamodel.QualifyTableName(schema, name),
			Values: definition.Values,
		}, sourcePlatform)
	}
	return nil
}

func unquoteSQLStringLiteral(value string) string {
	if len(value) < 2 || value[0] != '\'' || value[len(value)-1] != '\'' {
		return value
	}
	return strings.ReplaceAll(value[1:len(value)-1], "''", "'")
}

// adoptTriggerFunctions folds each Ptah-owned trigger function back into the
// trigger that owns it. Rendering a trigger for PostgreSQL emits a
// CREATE FUNCTION plus a CREATE TRIGGER pair, so reading that SQL back has to
// recombine the two or the next render would emit the function twice.
func adoptTriggerFunctions(database *schemamodel.Database) {
	if len(database.Triggers) == 0 || len(database.Functions) == 0 {
		return
	}
	// A trigger function takes no arguments, and only that overload of the
	// name is the trigger's: another overload is a function of its own.
	bodies := make(map[string]string, len(database.Functions))
	for _, function := range database.Functions {
		if takesNoArguments(function) {
			bodies[function.Name] = function.Body
		}
	}

	owned := make(map[string]bool, len(database.Triggers))
	for index := range database.Triggers {
		trigger := &database.Triggers[index]
		if trigger.ExecuteFunction == "" || trigger.RunsDeclaredFunction(trigger.ExecuteFunction) {
			continue
		}
		body, exists := bodies[trigger.ExecuteFunction]
		if !exists {
			continue
		}
		// A description names the generated function with its schema when the
		// read found it outside the schema it resolves names in, and by the
		// name it has when the read spelled the table another way; the
		// reference stays with the trigger, so the function is recreated as it
		// was.
		owned[trigger.ExecuteFunction] = true
		trigger.Body = trimTriggerFunctionWrapper(body)
		trigger.FunctionReference = trigger.GeneratedFunctionReference(trigger.ExecuteFunction)
		trigger.ExecuteFunction = ""
	}
	if len(owned) == 0 {
		return
	}

	functions := make([]schemamodel.Function, 0, len(database.Functions))
	for _, function := range database.Functions {
		if !owned[function.Name] || !takesNoArguments(function) {
			functions = append(functions, function)
		}
	}
	database.Functions = functions
}

// takesNoArguments reports whether a routine takes no input arguments, which
// is the overload a trigger executes.
func takesNoArguments(function schemamodel.Function) bool {
	return routineargs.InputTypes(function.Parameters) == ""
}

// trimTriggerFunctionWrapper removes the BEGIN / END; envelope the PostgreSQL
// renderer wraps a trigger body in, so the recovered body renders identically.
func trimTriggerFunctionWrapper(body string) string {
	trimmed := strings.TrimSpace(body)
	if !strings.HasPrefix(strings.ToUpper(trimmed), "BEGIN") {
		return trimmed
	}
	inner := strings.TrimSpace(trimmed[len("BEGIN"):])
	if !strings.HasSuffix(strings.ToUpper(inner), "END;") {
		return trimmed
	}
	return strings.TrimSpace(inner[:len(inner)-len("END;")])
}
