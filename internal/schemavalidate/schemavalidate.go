// Package schemavalidate reports structural problems in a desired schema
// without a database.
//
// Common structural checks run before the selected target validator. Index
// references need this common check because a syntactically valid index can
// name a relation or column absent from the declaration (stokaro/ptah#1711).
package schemavalidate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/internal/referencedkey"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
)

// Problem is one structural fault found in a desired schema.
type Problem struct {
	// Dialect is the target the schema was validated against.
	Dialect string
	// Kind names the declaration the fault belongs to, such as "index" or
	// "schema" for a whole-schema fault.
	Kind string
	// Object is the declaration's own name, empty for a whole-schema fault.
	Object string
	// Message states the fault.
	Message string
}

// String renders a problem as one diagnostic line.
func (p Problem) String() string {
	if p.Object == "" {
		return fmt.Sprintf("%s: %s: %s", p.Dialect, p.Kind, p.Message)
	}
	return fmt.Sprintf("%s: %s %q: %s", p.Dialect, p.Kind, p.Object, p.Message)
}

// Collect reports every structural problem it can find in database for one
// dialect, against that dialect's default capability preset.
func Collect(ctx context.Context, service schemavalidation.Runtime, database *schemamodel.Database, dialect string) ([]Problem, error) {
	return CollectWithOptions(ctx, service, database, dialect, Options{})
}

// Options selects what a collection checks.
type Options struct {
	// Capabilities is the target capability set the schema is checked against.
	// The zero value selects the dialect's default preset.
	Capabilities capability.Capabilities
	// NoSkipped adds the render check: every declaration this target would
	// leave out of its DDL becomes a problem. It is opt-in because a schema
	// written for several engines is expected to lose engine-specific
	// declarations on the others, and failing that by default would refuse the
	// authoring style Ptah supports.
	NoSkipped bool
}

// CollectWithCapabilities reports every structural problem it can find against
// a concrete capability set.
func CollectWithCapabilities(
	ctx context.Context,
	service schemavalidation.Runtime,
	database *schemamodel.Database,
	dialect string,
	caps capability.Capabilities,
) ([]Problem, error) {
	return CollectWithOptions(ctx, service, database, dialect, Options{Capabilities: caps})
}

// CollectWithOptions reports every problem the selected checks can find.
//
// Common checks and selected target validation contribute to the same report.
// With [Options.NoSkipped], the provider also diagnoses declarations it would
// omit. A completed validation can report schema refusals. A service failure,
// incomplete reply, or cancellation returns an error and no partial problem list.
func CollectWithOptions(
	ctx context.Context,
	service schemavalidation.Runtime,
	database *schemamodel.Database,
	dialect string,
	opts Options,
) ([]Problem, error) {
	if err := schemaext.RequireRuntime(ctx, service); err != nil {
		return nil, err
	}
	selected, err := service.ResolveTarget(dialect)
	if err != nil {
		return nil, err
	}
	dialect = selected.Name()
	caps := opts.Capabilities
	if caps.Len() == 0 {
		caps = capability.ForDialect(dialect)
	}
	if database == nil {
		return []Problem{{Dialect: dialect, Kind: "schema", Message: "no schema was loaded"}}, nil
	}
	// Target scoping precedes both common structural checks and owner validation.
	scoped, err := schemamodel.ScopeToTarget(database, selected)
	if err != nil {
		return nil, err
	}
	problems := append(CollectColumnReferenceProblems(scoped, dialect), collectParentProblems(scoped, dialect)...)
	if opts.NoSkipped {
		check := func(kind, name, owner string) {
			if owner != "" {
				problems = append(problems, Problem{Dialect: dialect, Kind: kind, Object: name, Message: fmt.Sprintf("the generated statement omits DEFINER %q and creates the object as the applying account", owner)})
			}
		}
		for _, v := range scoped.Views {
			check("view", v.Name, v.SourceDefiner)
		}
		for _, tr := range scoped.Triggers {
			check("trigger", tr.Name, tr.SourceDefiner)
		}
		for _, fn := range scoped.Functions {
			check("routine", fn.Name, fn.SourceDefiner)
		}
	}
	target := selected.Name()
	result, err := schemavalidation.Validate(ctx, service, schemavalidation.Request{
		Target: target, Schema: scoped, Capabilities: caps,
		Identifiers: identifier.ForDialect(dialect), NoSkipped: opts.NoSkipped,
	})
	if err != nil {
		return nil, err
	}
	for _, diagnostic := range result.Diagnostics {
		problems = append(problems, Problem{Dialect: dialect, Kind: diagnostic.Kind, Object: diagnostic.Object, Message: diagnostic.Message})
	}
	return problems, nil
}

// CollectTargetColumnReferenceProblems is [CollectColumnReferenceProblems] over database scoped to
// the target resolver selects for dialect, as a command that compares database
// with a live target reads it. A nil database has no problems.
//
// The commands call it after they place the names database writes without a
// schema, so a problem names its table as the comparison reads it: on a
// realm-scoped PostgreSQL URL, by the connection's current schema. They call
// it ahead of --exclude and --include, so a selection does not hide a fault in
// the document, which `schema validate` reports whatever a run selects.
// `schema apply` converts the whole desired schema before it selects, and that
// conversion refuses an index without an owner as an invalid projection, so a
// check after the selection would reach apply too late to name the fault.
func CollectTargetColumnReferenceProblems(resolver schemaext.TargetResolver, database *schemamodel.Database, dialect string) ([]Problem, error) {
	selected, err := resolver.ResolveTarget(dialect)
	if err != nil {
		return nil, err
	}
	scoped, err := schemamodel.ScopeToTarget(database, selected)
	if err != nil || scoped == nil {
		return nil, err
	}
	return CollectColumnReferenceProblems(scoped, selected.Name()), nil
}

// RefuseColumnReferences returns the first problem
// [CollectTargetColumnReferenceProblems] finds in database, as an error a
// command stops on before it writes a statement. database is the merged schema:
// one source can add a key or an index to a table another source declares, so no
// source can be asked alone.
//
// The common planner and renderer write a primary key of one column on that
// column. A key over a name no column has would leave the table without a key
// and say nothing.
func RefuseColumnReferences(resolver schemaext.TargetResolver, database *schemamodel.Database, dialect string) error {
	problems, err := CollectTargetColumnReferenceProblems(resolver, database, dialect)
	if err != nil {
		return err
	}
	if len(problems) != 0 {
		return errors.New(problems[0].String())
	}
	return nil
}

// CollectTargetForeignKeyReferenceProblems reports, in declaration order, every
// foreign key of database whose referenced columns the target resolver selects
// for dialect does not accept as a key under caps. It applies the rule the
// built-in schema validation applies, through the same predicate
// ([referencedkey.Check]): a declared unique key, the leftmost prefix of an
// index, or any columns, as the policy in caps says. Each problem is the
// validation's own refusal and satisfies errors.Is(err,
// ptaherr.ErrUnsupportedFeature). A nil database has no problems.
//
// Unlike the validation, which stops at its first refusal of any rule, it
// reads every foreign key and nothing else, so a caller can hold a schema to
// this rule alone. `schema diff` does that for each side it reads from a
// document, on the placed names and ahead of --exclude and --include, where
// the server refuses such a key at CREATE TABLE.
func CollectTargetForeignKeyReferenceProblems(
	resolver schemaext.TargetResolver,
	database *schemamodel.Database,
	dialect string,
	caps capability.Capabilities,
) ([]error, error) {
	selected, err := resolver.ResolveTarget(dialect)
	if err != nil {
		return nil, err
	}
	scoped, err := schemamodel.ScopeToTarget(database, selected)
	if err != nil || scoped == nil {
		return nil, err
	}
	return referencedkey.Problems(*scoped, selected.Name(), caps), nil
}

// CollectColumnReferenceProblems checks the local columns of indexes and keys
// against the declared columns of their tables. View columns and tables that
// inherit an uninspected definition are opaque.
func CollectColumnReferenceProblems(database *schemamodel.Database, dialect string) []Problem {
	columnsByTable := indexableColumns(database, dialect)
	problems := collectIndexProblems(database, dialect, columnsByTable)
	return append(problems, collectKeyColumnProblems(database, dialect, columnsByTable)...)
}

func collectIndexProblems(database *schemamodel.Database, dialect string, columnsByTable map[string][]string) []Problem {
	owners := database.IndexOwners()
	var problems []Problem
	for position, index := range database.Indexes {
		owner := owners[position]
		columns, known := columnsByTable[owner]
		if known && columns == nil {
			// A table whose columns no declaration states, such as a partition of
			// a parent the document leaves to the database, has no list to check.
			continue
		}
		if !known {
			if isViewOwner(database, owner, dialect) {
				// A view's columns come from its query, which is opaque here,
				// so only its existence is checkable.
				continue
			}
			problems = append(problems, Problem{
				Dialect: dialect,
				Kind:    "index",
				Object:  indexName(index, position),
				Message: fmt.Sprintf(
					"names table %q, which no declaration defines",
					declaredOwner(index, owner),
				) + sqlident.NamesakeHint(dialect, "table", declaredOwner(index, owner), tableNames(database.Tables)),
			})
			continue
		}
		problems = append(problems, missingIndexColumns(index, position, owner, columns, dialect)...)
	}
	return problems
}

// collectKeyColumnProblems checks both table-level keys and standalone
// constraint declarations. Column-level flags already belong to a field.
func collectKeyColumnProblems(database *schemamodel.Database, dialect string, columnsByTable map[string][]string) []Problem {
	var problems []Problem
	for _, table := range database.Tables {
		names := make([]string, 0, len(table.PrimaryKey)+len(table.PrimaryKeyParts)+len(table.PrimaryKeyInclude))
		if len(table.PrimaryKeyParts) == 0 {
			names = append(names, table.PrimaryKey...)
		}
		for _, part := range table.PrimaryKeyParts {
			names = append(names, part.Name)
		}
		names = append(names, table.PrimaryKeyInclude...)
		owner := table.QualifiedName()
		problems = append(problems, missingKeyColumns(names, columnsByTable[owner], Problem{
			Dialect: dialect, Kind: "primary key", Object: table.PrimaryKeyName,
		}, owner)...)
	}
	resolved := schemamodel.Database{Tables: database.Tables, Constraints: slices.Clone(database.Constraints)}
	schemamodel.NormalizeTableScopedNames(&resolved)
	for _, constraint := range resolved.Constraints {
		kind := strings.ToLower(constraint.Type)
		if kind != "primary key" && kind != "unique" {
			continue
		}
		names := append(slices.Clone(constraint.Columns), constraint.IncludeColumns...)
		problems = append(problems, missingKeyColumns(names, columnsByTable[constraint.Table], Problem{
			Dialect: dialect, Kind: kind, Object: constraint.Name,
		}, constraint.Table)...)
	}
	return problems
}

func missingKeyColumns(names, columns []string, key Problem, owner string) []Problem {
	if columns == nil {
		return nil
	}
	var problems []Problem
	for _, column := range names {
		if hasColumn(columns, column) {
			continue
		}
		problem := key
		problem.Message = fmt.Sprintf("names column %q, which table %q does not declare", column, owner) +
			sqlident.NamesakeHint(key.Dialect, "column", column, columns)
		problems = append(problems, problem)
	}
	return problems
}

func hasColumn(columns []string, name string) bool {
	_, found := sqlident.DeclaredName(columns, name)
	return found
}

// tableNames lists the name of every table, as the model spells it.
func tableNames(tables []schemamodel.Table) []string {
	names := make([]string, 0, len(tables))
	for _, table := range tables {
		names = append(names, table.Name)
	}
	return names
}

// missingIndexColumns reports every column an index names that its table does
// not declare.
func missingIndexColumns(
	index schemamodel.Index,
	position int,
	owner string,
	columns []string,
	dialect string,
) []Problem {
	var problems []Problem
	for _, column := range indexColumnNames(index) {
		if hasColumn(columns, column) {
			continue
		}
		problems = append(problems, Problem{
			Dialect: dialect,
			Kind:    "index",
			Object:  indexName(index, position),
			Message: fmt.Sprintf("names column %q, which table %q does not declare", column, owner) +
				sqlident.NamesakeHint(dialect, "column", column, columns),
		})
	}
	return problems
}

// indexColumnNames collects the column names an index refers to.
//
// Parts wins when it is populated, because the two spellings are not
// alternatives: a declaration that fills Parts fills Fields from the same
// loop, and for an expression key it puts the whole expression in Fields.
// Reading both would report `lower(total)` as a column no table declares --
// which is what a functional index looked like before this preferred Parts.
// An index with no Parts carries plain column names in Fields.
func indexColumnNames(index schemamodel.Index) []string {
	names := make([]string, 0, len(index.Fields)+len(index.Parts)+len(index.IncludeColumns))
	if len(index.Parts) > 0 {
		for _, part := range index.Parts {
			// An expression key names no column at all.
			if strings.TrimSpace(part.Expr) != "" || strings.TrimSpace(part.Name) == "" {
				continue
			}
			names = append(names, part.Name)
		}
	} else {
		names = append(names, index.Fields...)
	}
	names = append(names, index.IncludeColumns...)
	return names
}

// indexableColumns maps each table's qualified name to the columns an index on
// it may name on dialect, embedded fields and a parent's columns included. A nil
// list means the declarations do not state them.
func indexableColumns(database *schemamodel.Database, dialect string) map[string][]string {
	fields := schemamodel.WithParentColumns(database.Tables, schemaprep.FieldsWithEmbeddedMaterializations(database))
	byStruct := make(map[string][]string, len(database.Tables))
	for _, field := range fields {
		byStruct[field.StructName] = append(byStruct[field.StructName], schemaprep.ReadableColumns([]schemamodel.Field{field}, dialect)...)
	}
	columns := make(map[string][]string, len(database.Tables))
	for _, table := range database.Tables {
		columns[table.QualifiedName()] = byStruct[table.StructName]
		if !schemamodel.ColumnsComeFromElsewhere(fields, table) && columns[table.QualifiedName()] == nil {
			columns[table.QualifiedName()] = make([]string, 0)
		}
	}
	return columns
}

// collectParentProblems reports a table whose declared parent no declaration
// defines. PostgreSQL answers its CREATE TABLE ... PARTITION OF with `relation does
// not exist` unless the database already holds the parent, and a schema that leaves
// the parent out also plans its removal.
func collectParentProblems(database *schemamodel.Database, dialect string) []Problem {
	var problems []Problem
	for _, table := range database.Tables {
		parent, found := schemamodel.FacetParentTable(database.Tables, table)
		if !found || slices.ContainsFunc(database.Tables, func(candidate schemamodel.Table) bool { return candidate.QualifiedName() == parent }) {
			continue
		}
		problems = append(problems, Problem{Dialect: dialect, Kind: "table", Object: table.QualifiedName(),
			Message: fmt.Sprintf("names parent table %q, which no declaration defines", parent)})
	}
	return problems
}

// isViewOwner reports whether the resolved owner names a declared
// materialized view, or a plain view dialect's server indexes: one carrying
// the attribute the dialect's descriptor names for it in
// Statements.ViewIndexAttribute, as SQL Server indexes a view
// created WITH SCHEMABINDING. Any other plain view is not an index owner, and
// the index is reported as naming no table: measured on SQL Server 2025
// (17.0.5065.9), an index on a view created without SCHEMABINDING answers Msg
// 1939, and the other servers refuse an index on any view.
func isViewOwner(database *schemamodel.Database, owner, dialect string) bool {
	if slices.ContainsFunc(database.MaterializedViews, func(view schemamodel.MaterializedView) bool {
		return view.Name == owner || view.StructName == owner
	}) {
		return true
	}
	described, found := platform.Lookup(dialect)
	if !found || described.Statements.ViewIndexAttribute == "" {
		return false
	}
	attribute := described.Statements.ViewIndexAttribute
	return slices.ContainsFunc(database.Views, func(view schemamodel.View) bool {
		return (view.Name == owner || view.StructName == owner) &&
			slices.ContainsFunc(view.Attributes, func(held string) bool { return strings.EqualFold(held, attribute) })
	})
}

// indexName names an index for a diagnostic, falling back to its position when
// the declaration carries no name.
func indexName(index schemamodel.Index, position int) string {
	if strings.TrimSpace(index.Name) != "" {
		return index.Name
	}
	return fmt.Sprintf("#%d", position+1)
}

// Dialects normalizes and de-duplicates the dialects a run validates against,
// preserving the order they were given in. A name no built-in dialect has is
// kept as the target served resolves it to, which is how an engine an
// executable provider serves is named; an unknown name fails the entire request.
func Dialects(requested []string, served schemaext.TargetResolver) ([]string, error) {
	out := make([]string, 0, len(requested))
	for _, dialect := range requested {
		name := strings.TrimSpace(dialect)
		normalized := platform.NormalizeDialect(name)
		if normalized == "" && name != "" {
			if selected, err := served.ResolveTarget(name); err == nil {
				normalized = selected.Name()
			}
		}
		if normalized == "" {
			return nil, fmt.Errorf("invalid --dialect value %q: unknown target", dialect)
		}
		if slices.Contains(out, normalized) {
			continue
		}
		out = append(out, normalized)
	}
	return out, nil
}

// declaredOwner names the relation an index meant, for a diagnostic about an
// owner that resolved to nothing.
//
// The resolver returns an empty string when it can match no relation, and
// echoing that back asks the reader to fix a table called "". The declaration
// itself still carries the name, under whichever spelling it used.
func declaredOwner(index schemamodel.Index, resolved string) string {
	for _, candidate := range []string{resolved, index.TableName, index.StructName} {
		if strings.TrimSpace(candidate) != "" {
			return candidate
		}
	}
	return "(unnamed)"
}
