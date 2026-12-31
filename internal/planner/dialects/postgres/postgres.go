package postgres

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/deporder"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/modelast"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgsystemschema"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/planner/columnchange"
	"ptah.run/internal/planner/featurehost"
	"ptah.run/internal/planner/keyrelease"
	"ptah.run/internal/planner/rolemembership"
	"ptah.run/internal/planner/schemaprecondition"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/tableref"
	"ptah.run/internal/viewoptions"
)

const (
	// DialectName is the PostgreSQL dialect identifier
	DialectName = "postgres"
)

// Planner implements PostgreSQL-specific migration planning functionality.
//
// The Planner is responsible for converting schema differences into PostgreSQL-compatible
// AST nodes that can be rendered into executable SQL statements. It handles PostgreSQL-specific
// features like ENUM types, SERIAL columns, and proper dependency ordering.
//
// # Usage Example
//
//	planner := &postgres.Planner{}
//
//	// Schema differences from comparison
//	diff := &differtypes.SchemaDiff{
//		EnumsAdded:  []string{"user_status"},
//		TablesAdded: []string{"users"},
//	}
//
//	// Target schema from Go struct parsing
//	generated := &schemamodel.Database{
//		Enums: []schemamodel.Enum{
//			{Name: "user_status", Values: []string{"active", "inactive"}},
//		},
//		Tables: []schemamodel.Table{
//			{Name: "users", StructName: "User"},
//		},
//		Fields: []schemamodel.Field{
//			{Name: "id", Type: "SERIAL", StructName: "User", Primary: true},
//		},
//	}
//
//	// Generate migration AST nodes
//	nodes, err := planner.GenerateMigrationAST(ctx, runtime, diff)
//	if err != nil {
//		return err
//	}
//
// # Thread Safety
//
// The Planner carries only immutable configuration (a capability set and
// emission policy flags) and is safe for concurrent use across multiple
// goroutines. Each call to GenerateMigrationSQL operates independently
// without shared state.
type Planner struct {
	// caps describes what the concrete target accepts (issue #225/#226); the
	// nil zero value defaults to the current target-dialect preset via the
	// capabilities accessor. Version presets live in the capability package.
	caps capability.Capabilities
	// dialect selects namespace and diff-policy semantics within the shared
	// PostgreSQL-family planner. The zero value defaults to PostgreSQL.
	dialect string
	// concurrentIndexes requests CREATE INDEX CONCURRENTLY for new indexes.
	// It is a POLICY choice (concurrent builds cannot run inside a
	// transaction, so generator callers split such statements into
	// no_transaction migration files), and it only takes effect when the target
	// also has the capability.CreateIndexConcurrently capability — a future
	// postgres-compatible preset without it (CockroachDB, issue #171) keeps
	// plain CREATE INDEX no matter the policy.
	concurrentIndexes bool
	// concurrentIndexRefs requests CREATE INDEX CONCURRENTLY only for the
	// listed newly added indexes. Table-qualified identity lets the generator
	// target one of two same-named indexes in different schemas.
	concurrentIndexRefs map[difftypes.IndexRef]struct{}
	// concurrentIndexDrops requests DROP INDEX CONCURRENTLY for every standalone
	// index removal. Like concurrentIndexes it is a POLICY choice and is gated
	// on capability.DropIndexConcurrently.
	concurrentIndexDrops bool
	// concurrentIndexDropRefs requests DROP INDEX CONCURRENTLY only for the
	// listed removed indexes. It is a SEPARATE set from concurrentIndexRefs on
	// purpose: the two directions are chosen by different callers (a down file
	// reverses a concurrent build; an up file honors an explicit drop policy),
	// and folding them together would make a concurrent build silently rewrite
	// unrelated drops in the same plan.
	concurrentIndexDropRefs map[difftypes.IndexRef]struct{}
	// statements is the statement style the plan is spelled in. The zero
	// value is the annotated style; see statementstyle.go for what the exact
	// style leaves out and why.
	statements                            planext.StatementStyle
	notNullLockSafe, materializedLockSafe bool
}

// New returns a planner configured with the current PostgreSQL line preset
// (capability.Postgres17: PostgreSQL 17+).
func New() *Planner {
	return NewWithCapabilities(capability.Postgres17())
}

// NewWithCapabilities returns a planner for a specific capability set — e.g.
// capability.Postgres12() for a PostgreSQL 12 target, or a set resolved
// from a live server via capability.ForServerVersion. The set is expected to
// be valid (capability.Capabilities.Validate); presets always are. The set is
// cloned, so later mutations by the caller cannot affect the planner. A nil
// set defaults to the capability.Postgres17 preset.
func NewWithCapabilities(caps capability.Capabilities) *Planner {
	return NewForDialect(DialectName, caps)
}

// NewForDialect returns a PostgreSQL-family planner for one concrete dialect.
// The dialect controls object namespace and diff-policy semantics while caps
// control the SQL features available on the selected server version.
func NewForDialect(dialect string, caps capability.Capabilities) *Planner {
	normalized := platform.NormalizeDialect(dialect)
	if normalized == "" {
		normalized = DialectName
	}
	return &Planner{caps: caps, dialect: normalized}
}

// capabilities returns the planner's capability set, defaulting the nil zero
// value to the current PostgreSQL line preset so a bare &Planner{} behaves
// exactly like New(). Restriction must be an explicit choice, never a
// zero-value surprise.
func (p *Planner) capabilities() capability.Capabilities {
	if p.caps.Len() == 0 {
		return capability.ForDialect(p.targetDialect())
	}
	return p.caps
}

func (p *Planner) targetDialect() string {
	if p.dialect == "" {
		return DialectName
	}
	return p.dialect
}

// WithConcurrentIndexes returns a copy of the planner that emits
// CREATE [UNIQUE] INDEX CONCURRENTLY for newly added indexes, provided the
// target capability set includes capability.CreateIndexConcurrently. The
// receiver is not modified. Concurrent index builds cannot run inside a
// transaction block; callers must arrange no_transaction execution for such
// statements.
func (p *Planner) WithConcurrentIndexes() *Planner {
	cp := *p
	cp.concurrentIndexes = true
	return &cp
}

// WithConcurrentIndexRefs returns a copy of the planner that emits
// CREATE [UNIQUE] INDEX CONCURRENTLY only for the listed newly added indexes,
// provided the target capability set includes capability.CreateIndexConcurrently.
func (p *Planner) WithConcurrentIndexRefs(indexRefs ...difftypes.IndexRef) *Planner {
	cp := *p
	cp.concurrentIndexRefs = maps.Clone(p.concurrentIndexRefs)
	if cp.concurrentIndexRefs == nil {
		cp.concurrentIndexRefs = make(map[difftypes.IndexRef]struct{}, len(indexRefs))
	}
	for _, ref := range indexRefs {
		if strings.TrimSpace(ref.Name) != "" && strings.TrimSpace(ref.TableName) != "" {
			cp.concurrentIndexRefs[ref] = struct{}{}
		}
	}
	return &cp
}

// WithConcurrentIndexDrops returns a copy of the planner that emits
// DROP INDEX CONCURRENTLY for every standalone index removal, provided the
// target capability set includes capability.DropIndexConcurrently. The receiver
// is not modified. An index that is dropped and recreated under the same
// identity is a redefinition, not a standalone removal, and keeps the blocking
// drop the planner pairs with the rebuild.
func (p *Planner) WithConcurrentIndexDrops() *Planner {
	cp := *p
	cp.concurrentIndexDrops = true
	return &cp
}

// WithConcurrentIndexDropRefs returns a copy of the planner that emits
// DROP INDEX CONCURRENTLY only for the listed removed indexes, provided the
// target capability set includes capability.DropIndexConcurrently. Concurrent
// drops cannot run inside a transaction block; callers must arrange
// no_transaction execution for such statements.
func (p *Planner) WithConcurrentIndexDropRefs(indexRefs ...difftypes.IndexRef) *Planner {
	cp := *p
	cp.concurrentIndexDropRefs = maps.Clone(p.concurrentIndexDropRefs)
	if cp.concurrentIndexDropRefs == nil {
		cp.concurrentIndexDropRefs = make(map[difftypes.IndexRef]struct{}, len(indexRefs))
	}
	for _, ref := range indexRefs {
		if strings.TrimSpace(ref.Name) != "" && strings.TrimSpace(ref.TableName) != "" {
			cp.concurrentIndexDropRefs[ref] = struct{}{}
		}
	}
	return &cp
}

// WithStatementStyle returns a copy of the planner that spells its statements
// in style. The receiver is not modified.
func (p *Planner) WithStatementStyle(style planext.StatementStyle) *Planner {
	cp := *p
	cp.statements = style
	return &cp
}

func (p *Planner) usesConcurrentIndex(ref difftypes.IndexRef) bool {
	if p.concurrentIndexes {
		return true
	}
	_, ok := p.concurrentIndexRefs[ref]
	return ok
}

// usesConcurrentIndexDrop reports whether this index removal should be emitted
// as DROP INDEX CONCURRENTLY. The drop side has its own policy flag and its own
// ref set, so turning on concurrent index BUILDS never rewrites a drop the
// caller did not ask for.
func (p *Planner) usesConcurrentIndexDrop(ref difftypes.IndexRef) bool {
	if p.concurrentIndexDrops {
		return true
	}
	_, ok := p.concurrentIndexDropRefs[ref]
	return ok
}

func (p *Planner) addNewEnums(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// No lookup: the change carries the enum (stokaro/ptah#2315). Building the
	// node through modelast.FromEnum still keeps the CREATE TYPE identifier
	// and the column type that references it derived from one place
	// (stokaro/ptah#1276).
	for _, enum := range diff.EnumsAdded {
		result = append(result, modelast.FromEnum(enum))
	}
	return result
}

// modifyExistingEnums adds the values an enum gains, each at its place in the
// declared order, and creates again the enum [difftypes.EnumDiff.Rebuilds] names;
// see [withEnumConversions]. A comment names the order it leaves as it is.
func (p *Planner) modifyExistingEnums(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, enumDiff := range diff.EnumsModified {
		if enumDiff.Rebuilds() {
			declared, rebuilt := enumRebuild(diff.DeclaredUserTypes, enumDiff, semantics)
			if !rebuilt {
				result = append(result, ast.NewComment(fmt.Sprintf(
					"WARNING: Cannot remove enum values %v from %s because the target enum definition was not found",
					enumDiff.ValuesRemoved,
					enumDiff.EnumName,
				)))
				continue
			}
			result = rebuildEnum(result, enumDiff.EnumName, declared.Values)
			// The enum the rebuild creates is a new type, and the comment
			// stayed on the old one it dropped.
			if declared.Comment != "" {
				result = append(result, ast.NewObjectComment(ast.CommentedType, enumDiff.EnumName, declared.Comment))
			}
			continue
		}

		if enumDiff.KeepsOrder() {
			result = append(result, ast.NewComment("NOT PLANNED: "+enumrebuild.OrderKept(enumDiff)))
		}
		additions := enumValueAdditions(enumDiff)
		if len(additions) == 0 {
			continue
		}
		astNode := ast.NewAlterType(enumDiff.EnumName)
		for _, addition := range additions {
			addition.IfNotExists = enumDiff.AddedValuesStay
			astNode.AddOperation(addition)
		}
		result = append(result, astNode)
	}
	return result
}

// enumValueAdditions adds the values of enumDiff one after the other, each
// where the declaration has it: ahead of the first value the type holds, after
// the value declared ahead of it, or at the end, which needs no place. A value
// added just before is a value the type holds, so several new values next to
// each other keep their order. The type may hold its values in another order, and
// a value declared last goes to the end then too.
func enumValueAdditions(enumDiff difftypes.EnumDiff) []*ast.AddEnumValueOperation {
	additions := make([]*ast.AddEnumValueOperation, 0, len(enumDiff.ValuesAdded))
	if len(enumDiff.DeclaredValues) == 0 {
		for _, value := range enumDiff.ValuesAdded {
			additions = append(additions, ast.NewAddEnumValueOperation(value))
		}
		return additions
	}
	held := slices.Clone(enumDiff.HeldValues)
	for i, value := range enumDiff.DeclaredValues {
		if slices.Contains(held, value) {
			continue
		}
		addition, at := ast.NewAddEnumValueOperation(value), len(held)
		switch {
		case i == 0 && len(held) > 0:
			addition.SetBefore(held[0])
			at = 0
		case i > 0 && slices.ContainsFunc(enumDiff.DeclaredValues[i+1:], func(later string) bool { return slices.Contains(held, later) }):
			at = slices.Index(held, enumDiff.DeclaredValues[i-1]) + 1
			if at < len(held) {
				addition.SetAfter(enumDiff.DeclaredValues[i-1])
			}
		}
		held = slices.Insert(held, at, value)
		additions = append(additions, addition)
	}
	return additions
}

// enumRebuild answers with the declaration an enum is created again from, for
// an enum that loses a value or changes the order of its values.
//
// It is the one answer to whether an enum is rebuilt. modifyExistingEnums
// writes the rebuild from it, and changeObjectComments reads it to know that
// the enum is a new type and that the rebuild wrote its comment.
//
// The declaration comes from the vocabulary the diff carries rather than from
// the document: it is the same four lists a created column is typed against,
// and the comparison fills it on every run (stokaro/ptah#2315).
func enumRebuild(
	vocabulary difftypes.UserTypeVocabulary,
	enumDiff difftypes.EnumDiff,
	semantics identifier.Semantics,
) (*schemamodel.Enum, bool) {
	if !enumDiff.Rebuilds() {
		return nil, false
	}
	enum := objectlookup.Qualified(vocabulary.Enums, enumDiff.EnumName, semantics)
	return enum, enum != nil
}

func postgresBaseName(name string) string {
	ref, ok := tableref.Parse(name)
	if !ok {
		return name
	}
	return ref.Name
}

func postgresEnumValueList(values []string) string {
	quoted := make([]string, 0, len(values))
	for _, value := range values {
		quoted = append(quoted, quotePostgresLiteral(value))
	}
	return strings.Join(quoted, ", ")
}

func quotePostgresLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func quotePostgresIdentifierPath(name string) string {
	ref, ok := tableref.Parse(name)
	if !ok {
		return quotePostgresIdentifier(name)
	}
	if !ref.Qualified {
		return quotePostgresIdentifier(ref.Name)
	}
	return quotePostgresIdentifier(ref.Schema) + "." + quotePostgresIdentifier(ref.Name)
}

func quotePostgresIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func (p *Planner) addNewTables(result []ast.Node, diff *difftypes.SchemaDiff, routines relationRoutines) []ast.Node {
	// Phase 1: create the tables without their foreign keys, in an order where
	// a table comes after everything it references.
	//
	// Both halves read the diff and nothing else. A creation carries the
	// declaration, this table's columns and the enums they name, and the
	// ordering rules read the same three plus the document's dependency map,
	// which travels too (stokaro/ptah#2315).
	//
	// A routine a column default or a CHECK calls, placed with the relations
	// because it reads one, is created here between the tables; see
	// routines.tableSteps.
	creations := diff.TablesAdded.Qualified(diff.DeclaredUserTypes, DialectName).InDependencyOrder()
	byName := make(map[string]difftypes.TableCreation, len(creations))
	for _, creation := range creations {
		byName[creation.Name] = creation
	}
	for _, step := range routines.tableSteps {
		if step.Routine {
			result = append(result, routines.nodes[step.Name]...)
			continue
		}
		creation := byName[step.Name]
		astNode := modelast.FromTableWithConstraints(creation.Table, creation.Fields, creation.Enums, DialectName, creation.Constraints)
		for _, column := range astNode.Columns {
			column.ForeignKey = nil
		}
		// A column's own UNIQUE over the primary key's column is not built
		// when the CREATE TABLE writes both, so it is added after the table.
		keys := modelast.ColumnKeysAfterTable(astNode, creation.Table, creation.Fields, creation.Constraints, DialectName)
		result = append(result, astNode)
		for _, key := range keys {
			result = append(result, &ast.AlterTableNode{
				Name:       astNode.Name,
				Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: modelast.FromConstraint(key)}},
			})
		}
	}

	return result
}

func (p *Planner) addForeignKeyConstraintsForNewTables(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	return p.addForeignKeyConstraints(
		result,
		diff.TablesAdded.Qualified(diff.DeclaredUserTypes, DialectName).InDependencyOrder(),
		diff.DeclaredTables,
		p.referenceScope(diff.EffectiveIdentifierSemantics(p.targetDialect())),
	)
}

// addSchemaPreconditions creates every schema this migration is about to put an
// object into, before it puts anything into any of them.
//
// It reads the diff rather than the desired state, so a run that changes nothing
// emits nothing and an inspect/apply round trip stays the clean no-op it has to
// be. And it reads EVERY added-object list rather than the tables alone.
// Deriving the preconditions from diff.TablesAdded inside addNewTables emits
// them after the types, sequences and functions phases and covers none of
// those. Measured on PostgreSQL 17.10, applying a `schema inspect` document of
// a multi-schema database to an empty one:
//
//	CREATE SEQUENCE "s_misc"."m_seq" ...
//	ERROR: schema "s_misc" does not exist (SQLSTATE 3F000)
//
// with `CREATE SCHEMA IF NOT EXISTS s_misc` seventeen statements further down.
// The same shape reaches CREATE DOMAIN, CREATE TYPE and CREATE FUNCTION
// (stokaro/ptah#1276).
//
// The schema is taken from the qualified name each comparison already puts on
// the diff -- tables, enums, domains, composites, ranges, sequences, functions,
// views, materialized views and a trigger's target relation are all named that
// way. Extensions keep installation schema on their desired definitions, an
// extension that moves names the schema it moves to, and a default privilege
// keeps the schema its IN SCHEMA clause names, so all three contribute that
// exact identifier directly. Names that carry no schema
// contribute none, which is every name on a single-schema migration, and so
// do names qualified with the schema the connection resolved; see
// [connectedSchema].
func (p *Planner) addSchemaPreconditions(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
) []ast.Node {
	connected := connectedSchema(diff, p.targetDialect())
	names := make([]string, 0, len(diff.TablesAdded))
	names = append(names, diff.TablesAdded.Names()...)
	names = append(names, diff.EnumsAdded.Names()...)
	names = append(names, diff.SequencesAdded.Names()...)
	names = append(names, diff.FunctionsAdded.Names()...)
	names = append(names, diff.ViewsAdded.Names()...)
	names = append(names, diff.MaterializedViewsAdded.Names()...)
	for _, trigger := range diff.TriggersAdded {
		names = append(names, trigger.TableName)
	}
	seen := make(map[string]struct{}, len(names))
	schemas := make([]string, 0, len(names)+len(diff.SchemasAdded))
	add := func(schema string) {
		// A schema the target owns is reached without a precondition: that
		// spares a statement nobody needs.
		if schema == "" || pgsystemschema.IsUncreatableSchema(p.dialect, schema) || schema == connected {
			return
		}
		if _, ok := seen[schema]; ok {
			return
		}
		seen[schema] = struct{}{}
		schemas = append(schemas, schema)
	}
	for _, name := range names {
		if ref, ok := tableref.Parse(name); ok && ref.Qualified {
			add(ref.Schema)
		}
	}
	// A schema the comparison adds is created whether or not an object names it.
	for _, schema := range diff.SchemasAdded {
		add(schema.Name)
	}
	for _, schema := range p.placedSchemas(diff) {
		if schema == "" || pgsystemschema.IsUncreatableSchema(p.dialect, schema) {
			continue
		}
		if _, ok := seen[schema]; !ok {
			seen[schema] = struct{}{}
			schemas = append(schemas, schema)
		}
	}
	slices.Sort(schemas)
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, schema := range schemas {
		if p.exact() && slices.Contains(diff.HeldSchemas, schema) {
			continue
		}
		result = append(result, schemaprecondition.Node(schema, diff.DeclaredSchemas, semantics))
	}
	return result
}

// connectedSchema is the schema the connection the diff was compared over
// resolved its unqualified names to, empty for a comparison without one.
//
// That schema exists: the connector refuses a search_path that resolves to
// nothing rather than fold it back to `public`. A name qualified with it
// reaches the schema an unqualified name reaches, so it needs no more of a
// precondition than an unqualified name does. Without this, every Atlas HCL
// document -- which has to write `schema "public" {}` and `schema =
// schema.public` before a table can name the schema -- planned CREATE SCHEMA
// IF NOT EXISTS "public" against every PostgreSQL database. The statement is
// not a no-op for the role that runs it: the server checks CREATE on the
// database before it looks for the schema. Measured on PostgreSQL 18 with a
// role that holds CREATE on schema public and not on the database, `schema
// apply` of such a document failed with
//
//	ERROR: permission denied for database app (SQLSTATE 42501)
//	SQL: CREATE SCHEMA IF NOT EXISTS "public"
//
// while the same table written without a qualifier applied.
//
// A comparison without a connection carries no identifier semantics, and its
// default schema is the dialect's guess rather than a schema anything
// resolved, so it keeps the precondition. The connected schema keeps its
// bytes: on a connection to " a", a table in a is not in the connected schema.
func connectedSchema(diff *difftypes.SchemaDiff, dialect string) string {
	if diff == nil || diff.IdentifierSemantics == nil {
		return ""
	}
	return diff.EffectiveIdentifierSemantics(dialect).DefaultSchema
}

// dropRemovedSchemas ends the plan with a DROP SCHEMA for each schema a rollback
// removes, after every other statement, the owners' included, because what the
// plan drops first may be in it. It has no CASCADE in either statement style: the
// comparison added the schema because the database did not hold it, so whatever
// it holds by the time this runs was put there by something the plan does not
// know, and the server refusing the drop is the right answer.
func (p *Planner) dropRemovedSchemas(nodes []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	guard := " IF EXISTS"
	if p.exact() {
		guard = ""
	}
	for _, name := range diff.SchemasRemoved {
		nodes = append(nodes, ast.NewRawSQL("DROP SCHEMA"+guard+" "+sqlident.Quote(platform.Postgres, name)))
	}
	return nodes
}

// placedSchemas are the schemas the plan puts owners' objects into, such as
// an extension the owner installs or moves; see [schemaext.SchemaPlacement].
// ALTER EXTENSION ... SET SCHEMA into a schema nothing created answers
// `schema "ext" does not exist`, measured on PostgreSQL 18. A change carries
// its schema resolved under the connection's default, and one that names the
// default, like one that names no schema, needs no precondition.
func (p *Planner) placedSchemas(diff *difftypes.SchemaDiff) []string {
	var schemas []string
	defaultSchema := diff.EffectiveIdentifierSemantics(p.targetDialect()).DefaultSchema
	for _, change := range diff.FeatureChanges {
		if placed, ok := change.Value.(schemaext.SchemaPlacement); ok {
			if schema := placed.PlacementSchema(change.Subject); schema != defaultSchema {
				schemas = append(schemas, schema)
			}
		}
	}
	return schemas
}

// addForeignKeyConstraints adds foreign key constraints via ALTER TABLE
// statements, for the tables this plan creates.
//
// Each creation carries the columns whose references become constraints and the
// self-references the declaration recorded for it. What it cannot carry is the
// table a reference POINTS AT -- usually one this diff does not touch -- so the
// declared table list travels on the diff instead (stokaro/ptah#2315).
func (p *Planner) addForeignKeyConstraints(
	result []ast.Node,
	creations difftypes.TableChanges,
	declaredTables []schemamodel.Table,
	scope tablelookup.Scope,
) []ast.Node {
	for _, creation := range creations {
		result = p.addRegularForeignKeys(result, creation, declaredTables, scope)
		result = p.addSelfReferencingForeignKeys(result, creation, declaredTables, scope)
	}

	return result
}

// addRegularForeignKeys adds regular (non-self-referencing) foreign key constraints
func (p *Planner) addRegularForeignKeys(
	result []ast.Node,
	creation difftypes.TableCreation,
	declaredTables []schemamodel.Table,
	scope tablelookup.Scope,
) []ast.Node {
	table := creation.Table
	for _, field := range creation.Fields {
		if !isRegularForeignKeyField(field, table) {
			continue
		}

		parsed := schemaprep.ParseForeignKeyReference(field.Foreign)
		if parsed == nil {
			continue
		}
		fkRef := astForeignKeyReference(parsed)
		if tablelookup.ResolveReference(declaredTables, table, fkRef.Table, scope) == table.QualifiedName() {
			continue
		}
		qualifyForeignKeyRef(declaredTables, table, fkRef, scope)
		withFieldForeignKeyClauses(fkRef, field)
		result = append(result, p.createForeignKeyAlterStatement(table.QualifiedName(), foreignKeyName(table.Name, field), []string{field.Name}, fkRef))
	}
	return result
}

// referenceScope is how the target reads a foreign key reference, with the
// default schema the comparison's connection reported, or the dialect's
// where none did.
func (p *Planner) referenceScope(semantics identifier.Semantics) tablelookup.Scope {
	return tablelookup.ScopeOf(p.targetDialect(), semantics.DefaultSchema)
}

// qualifyForeignKeyRef sets the reference fkRef writes, as
// [tablelookup.WrittenReference] gives it.
func qualifyForeignKeyRef(
	declaredTables []schemamodel.Table,
	current schemamodel.Table,
	fkRef *ast.ForeignKeyRef,
	scope tablelookup.Scope,
) {
	fkRef.Table = tablelookup.WrittenReference(declaredTables, current, fkRef.Table, scope)
}

// withFieldForeignKeyClauses gives fkRef what the field declares about its
// foreign key beyond the reference: the actions, the deferral, the MATCH type
// and enforcement. A reference built with fewer adds a key that checks what
// the declaration said it does not (stokaro/ptah#3853).
func withFieldForeignKeyClauses(fkRef *ast.ForeignKeyRef, field schemamodel.Field) {
	fkRef.OnDelete = field.OnDelete
	fkRef.OnUpdate = field.OnUpdate
	fkRef.Deferrable = field.Deferrable
	fkRef.Initially = field.Initially
	fkRef.Match = field.ForeignKeyMatch
	fkRef.NotEnforced = field.ForeignKeyNotEnforced
}

func astForeignKeyReference(reference *schemaprep.ForeignKeyReference) *ast.ForeignKeyRef {
	return &ast.ForeignKeyRef{
		Table:   reference.Table,
		Column:  reference.Column,
		Columns: slices.Clone(reference.Columns),
	}
}

// addSelfReferencingForeignKeys adds self-referencing foreign key constraints
func (p *Planner) addSelfReferencingForeignKeys(
	result []ast.Node,
	creation difftypes.TableCreation,
	declaredTables []schemamodel.Table,
	scope tablelookup.Scope,
) []ast.Node {
	table := creation.Table
	for _, selfRefFK := range creation.SelfReferencingForeignKeys {
		parsed := schemaprep.ParseForeignKeyReference(selfRefFK.Foreign)
		if parsed != nil {
			fkRef := astForeignKeyReference(parsed)
			qualifyForeignKeyRef(declaredTables, table, fkRef, scope)
			modelast.WithSelfReferenceClauses(fkRef, selfRefFK)
			result = append(result, p.createForeignKeyAlterStatement(table.QualifiedName(), selfReferencingForeignKeyName(table.Name, selfRefFK), []string{selfRefFK.FieldName}, fkRef))
		}
	}

	return result
}

// selfReferencingForeignKeyName returns the constraint name for a
// self-referencing field-level foreign key, deriving the conventional
// fk_<table>_<field> name when foreign_key_name= was omitted (same rule as the
// regular field path in foreignKeyName).
func selfReferencingForeignKeyName(tableName string, fk schemamodel.SelfReferencingFK) string {
	if fk.ForeignKeyName != "" {
		return fk.ForeignKeyName
	}
	return schemaprep.GenerateForeignKeyName(tableName, fk.FieldName)
}

// isRegularForeignKeyField checks if a field is a regular foreign key field for the given table.
//
// A field-level foreign= annotation is a foreign key regardless of whether the
// author supplied an explicit foreign_key_name=. When the name is omitted the
// planner derives the conventional fk_<table>_<column> name (see
// foreignKeyName) so the constraint is actually created in the database with a
// stable, named identity. Without this an anonymous field-level FK on a newly
// created table was silently dropped from the migration, which made the
// schemadiff comparator (which synthesizes the FK under the conventional name)
// re-report it as missing forever (issue #189 round-trip failure).
func isRegularForeignKeyField(field schemamodel.Field, table schemamodel.Table) bool {
	return field.StructName == table.StructName && field.Foreign != ""
}

// foreignKeyName returns the constraint name to use for a field-level foreign
// key: the explicit foreign_key_name= when set, otherwise the conventional
// fk_<table>_<column> name shared with the schemadiff comparator and the down
// path via schemaprep.GenerateForeignKeyName.
func foreignKeyName(tableName string, field schemamodel.Field) string {
	if field.ForeignKeyName != "" {
		return field.ForeignKeyName
	}
	return schemaprep.GenerateForeignKeyName(tableName, field.Name)
}

// createForeignKeyAlterStatement creates an ALTER TABLE statement for adding a foreign key constraint
func (p *Planner) createForeignKeyAlterStatement(tableName, constraintName string, columns []string, fkRef *ast.ForeignKeyRef) *ast.AlterTableNode {
	fkRef.Name = constraintName
	fkConstraint := ast.NewForeignKeyConstraint(constraintName, columns, fkRef)

	return &ast.AlterTableNode{
		Name:       tableName,
		Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: fkConstraint}},
	}
}

// addNewTableColumns appends an ALTER TABLE for each column tableDiff adds, and
// returns apart from them the statements that set the new columns' comments.
//
// PostgreSQL has no comment clause in a column definition, so a column's comment
// is a COMMENT ON COLUMN of its own, and it can only follow the statement that
// adds the column; see [Planner.addAndModifyTableColumns]. Without them a plan
// adds the column bare, and the next comparison finds the comment missing and
// plans it again: the schema takes two migrations to converge.
func (p *Planner) addNewTableColumns(
	result []ast.Node,
	tableDiff difftypes.TableDiff,
	declared []schemamodel.Table,
	vocabulary difftypes.UserTypeVocabulary,
	semantics identifier.Semantics,
) (_, comments []ast.Node) {
	// The TABLE still has to be declared. The column travels with the change,
	// so a field lookup here cannot fail -- but the guard is load-bearing on
	// its own: a diff naming `app.users` against a schema that declares
	// `reporting.users` must write no DDL, because the statement would apply
	// cleanly to a relation nobody declared. Measured on
	// PostgreSQL 17.10; see TestPlannerWritesNoDDLForARelationTheSchemaDoesNotDeclare.
	table := findGeneratedTableByDiffName(declared, tableDiff.TableName, semantics)
	if table == nil {
		return result, nil
	}

	// The column itself is not looked up. Finding it by the table's Go STRUCT
	// name and a scan of every field in the schema is a parser artifact
	// reaching into the planner (stokaro/ptah#2315).
	for _, column := range deporder.ColumnsForAdd(tableDiff.ColumnsAdded, p.targetDialect(), semantics) {
		columnNode := modelast.FromFieldWithoutForeignKeys(column, vocabulary.Enums, "postgres")
		if column.Primary {
			columnNode.SetNotNullConstraintName(modelast.KeyColumnNotNullName(table.Name, column))
		}
		operations := []ast.AlterOperation{&ast.AddColumnOperation{Column: columnNode}}
		if column.Primary && p.targetDialect() == platform.Postgres {
			// PostgreSQL takes the column and its new key in one ALTER TABLE,
			// but writes the key as its own clause. Keep the NOT NULL name on
			// the column so a moved name is not replaced by a generated one.
			columnNode.Primary = false
			columnNode.SetNotNull()
			operations = append(operations, &ast.AddConstraintOperation{
				Constraint: ast.NewPrimaryKeyConstraint(column.Name),
			})
		}

		// Foreign keys are added after the columns and their own primary keys,
		// so the referenced columns and keys exist before those keys bind.
		result = append(result, &ast.AlterTableNode{
			Name:       tableDiff.TableName,
			Operations: operations,
		})
		if columnNode.Comment != "" {
			comments = append(comments, &ast.AlterTableNode{
				Name:       tableDiff.TableName,
				Operations: []ast.AlterOperation{&ast.SetCommentOperation{Column: columnNode.Name, Comment: columnNode.Comment}},
			})
		}
	}
	return result, comments
}

// addForeignKeyConstraintsForNewColumns adds foreign key constraints for newly added columns.
// This method is called after all columns have been added to ensure that referenced columns exist.
func (p *Planner) addForeignKeyConstraintsForNewColumns(
	result []ast.Node,
	tableDiff difftypes.TableDiff,
	declared []schemamodel.Table,
	semantics identifier.Semantics,
) []ast.Node {
	for _, column := range tableDiff.ColumnsAdded {
		var targetTableName string
		var targetTable *schemamodel.Table

		// The TABLE is still looked up, because qualifying the reference needs
		// the declaration's own schema. The COLUMN is not: it travels with the
		// change (stokaro/ptah#2315).
		if table := findGeneratedTableByDiffName(declared, tableDiff.TableName, semantics); table != nil {
			targetTable = table
			targetTableName = table.Name
		}
		targetField := &column

		// Only process fields that have foreign key constraints
		if targetField.Foreign != "" {
			// Parse the foreign key reference
			parsed := schemaprep.ParseForeignKeyReference(targetField.Foreign)
			if parsed != nil {
				fkRef := astForeignKeyReference(parsed)
				if targetTable != nil {
					qualifyForeignKeyRef(declared, *targetTable, fkRef, p.referenceScope(semantics))
				}
				fkName := foreignKeyName(targetTableName, *targetField)
				fkRef.Name = fkName
				withFieldForeignKeyClauses(fkRef, *targetField)

				// Create foreign key constraint
				fkConstraint := ast.NewForeignKeyConstraint(
					fkName,
					[]string{targetField.Name},
					fkRef,
				)

				// Create ALTER TABLE statement with only the ADD CONSTRAINT operation
				alterNode := &ast.AlterTableNode{
					Name:       tableDiff.TableName,
					Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: fkConstraint}},
				}
				result = append(result, alterNode)
			}
		}
	}
	return result
}

// modifyExistingTableColumns renders each modified column from the operand the
// comparison carried for it.
//
// Resolving the column instead -- struct name for the table, an embedded-field
// fold over the whole declaration, then a linear scan -- fails by emitting
// `ERROR: Could not find field definition ...` as a COMMENT and moving on: a
// column left as it was, in a migration that applies cleanly
// (stokaro/ptah#2315).
//
// The vocabulary is the diff's own, for the same reason a created column's is:
// a column may name an enum this diff does not change, so the type list cannot
// come from the change itself.
//
// seeded counts the columns the plan seeds each sequence from; see
// [seededSequences].
//
// createdAgain names the columns whose type the plan creates again; see
// [convertedColumns]. Such a column keeps its type by name, however the server
// and the declaration spell it: an array the server lists as st[] is declared
// as public.st[].
//
// The columns' comment transitions are returned apart from the statements; see
// [Planner.addAndModifyTableColumns].
func (p *Planner) modifyExistingTableColumns(
	result []ast.Node,
	tableDiff difftypes.TableDiff,
	vocabulary difftypes.UserTypeVocabulary,
	removedSequences []schemamodel.Sequence,
	removedConstraints difftypes.ConstraintRemovals,
	seeded sequenceSeeds,
	createdAgain []string,
) (_, comments []ast.Node) {
	columns := len(result)
	result = appendDroppedGeneratedExpressions(result, tableDiff)
	var narrowed, widened []ast.Node
	for _, colDiff := range tableDiff.ColumnsModified {
		// A comment is not part of ALTER TABLE on PostgreSQL, so it is a
		// statement of its own beside the column's other changes. A column
		// whose ONLY difference is its comment gets no ALTER at all: the
		// statement would be `ALTER COLUMN ... SET NOT NULL` for a column that
		// is already NOT NULL, which is noise the operator has to read past
		// and a write to a table nothing needed to write to (stokaro/ptah#2168).
		// It is taken ahead of the generated column branch: a column whose
		// expression and comment both change keeps the comment, which the
		// expression's statement does not carry.
		comments = appendColumnComment(comments, tableDiff.TableName, colDiff)
		if isGeneratedColumnChange(colDiff) {
			var planned bool
			result, planned = p.planColumnGeneration(result, tableDiff.TableName, colDiff, vocabulary)
			if !planned {
				continue
			}
			// The expression's statement carries none of the other changes.
			colDiff = withoutGeneratedChange(colDiff)
		}

		result = p.appendNotNullConstraintRename(result, tableDiff.TableName, colDiff)
		if len(colDiff.Changes) == 0 {
			continue
		}

		// Only the statements below render the COLUMN. A comment transition and
		// a NOT NULL constraint rename are written from the diff alone, so they
		// are emitted above this and reach a column the diff carries no
		// definition for.
		changed, previousIdentity, previousOptions := columnPropertiesForAlter(colDiff)
		_, uniqueChanged := colDiff.Changes["unique"]
		if (changed.Any() || uniqueChanged) && colDiff.Desired.Name == "" {
			result = append(result, missingColumnDefinition(tableDiff.TableName, colDiff))
			continue
		}

		sequence, widens := ownedSequenceTypeChange(tableDiff.TableName, colDiff)
		if widens {
			widened = append(widened, sequence...)
		} else {
			narrowed = append(narrowed, sequence...)
		}
		if len(sequence) > 0 && len(colDiff.Changes) == 1 {
			continue
		}

		// The comment goes before the statements it describes. Written after
		// them, it would be the last fragment of a plan that ends on a column
		// change, describing nothing below it.
		result = append(result, modifyColumnComment(tableDiff.TableName, colDiff))

		if changed.Any() {
			columnNode, _ := columnNodeFor(colDiff, vocabulary)
			columnNode.EnumType = columnNode.EnumType || domainOverEnum(colDiff.Desired.Type, vocabulary)
			previousType := columnchange.PreviousType(colDiff)
			if slices.Contains(createdAgain, colDiff.ColumnName) {
				previousType = columnNode.Type
			}
			result = append(result, &ast.AlterTableNode{
				Name: tableDiff.TableName,
				Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{
					Column:                  columnNode,
					PreviousType:            previousType,
					TypeNarrows:             colDiff.TypeNarrows,
					TypeNarrowingKnown:      colDiff.PreviousType != "",
					PreviousNullable:        previousColumnNullable(colDiff.Changes["nullable"]),
					HasPreviousNullable:     colDiff.Changes["nullable"] != "",
					PreviousIdentity:        previousIdentity,
					PreviousIdentityOptions: previousOptions,
					SeedsSequence:           serialSequencePath(tableDiff.TableName, colDiff),
					SharesSeededSequence:    seeded.shared(tableDiff.TableName, colDiff),
					DropsSequence:           sequenceGivingWayToIdentity(tableDiff.TableName, colDiff, removedSequences, seeded.semantics.DefaultSchema),
					Changed:                 changed,
					HasChanged:              true,
					NotNullConstraintName:   p.addedNotNullName(colDiff),
					NotNullProof:            p.notNullProof(tableDiff, colDiff, removedConstraints, seeded.semantics),
				}},
			})
		}
		if node := addedColumnUnique(tableDiff, colDiff); node != nil {
			result = append(result, node)
		}
	}
	return slices.Concat(result[:columns], narrowed, result[columns:], widened), comments
}

// An options-only change keeps the generation mode. Pass that mode to
// the renderer so it changes the existing identity instead of adding one.
func columnPropertiesForAlter(colDiff difftypes.ColumnDiff) (changed ast.ColumnProperties, previousIdentity, previousOptions string) {
	changed = columnchange.Properties(colDiff)
	changed.Default = changed.Default || restatesDefault(colDiff)
	previousIdentity = columnchange.PreviousIdentity(colDiff)
	if options, ok := colDiff.Changes["identity_options"]; ok {
		previousOptions, _, _ = strings.Cut(options, " -> ")
		if !changed.Identity {
			previousIdentity = colDiff.Desired.IdentityGeneration
		}
		changed.Identity = true
	}
	// [identitiesLeavingForSequences] already dropped the identity
	// before creating the serial sequence that takes its name.
	changed.Identity = changed.Identity && colDiff.SerialSequence == ""
	return changed, previousIdentity, previousOptions
}

// ownedSequenceTypeChange changes the type of the sequence a serial column owns, which
// ALTER COLUMN TYPE leaves as it was, and is empty where the sequence keeps its type. The
// statement stands behind the comment of the column where nothing else of the column changes,
// as no other statement follows that comment. One that
// widens goes after the column changes of the table and any other ahead of them, so the
// sequence never gives a value the column cannot hold. Neither goes between two of them:
// where a plan joins the changes of a table into one ALTER TABLE, each half would rewrite it.
//
// Measured on PostgreSQL 18, the server takes the two statements in either order, and
// ALTER SEQUENCE ... AS keeps a bound somebody gave the sequence and moves one that is
// the old type's own. It refuses a narrower type where the sequence stands above the
// type's limit (`RESTART value (3000000000) cannot be greater than MAXVALUE
// (2147483647)`) or holds a bound the type cannot (`MAXVALUE (40000) is out of range
// for sequence data type smallint`). Ahead of the column's change, that refusal comes
// before the table is rewritten.
func ownedSequenceTypeChange(table string, colDiff difftypes.ColumnDiff) (change []ast.Node, widens bool) {
	before, after := columnchange.SequenceType(colDiff)
	if after == "" || colDiff.OwnedSequence == "" {
		return nil, false
	}
	node := ast.NewAlterSequence(colDiff.OwnedSequence).SetAs(after)
	if ref, ok := tableref.Parse(table); ok && ref.Schema != "" {
		node.SetSchema(ref.Schema)
	}
	if len(colDiff.Changes) == 1 {
		change = append(change, modifyColumnComment(table, colDiff))
	}
	return append(change, node), pgtypename.IntegerWidens(before, after)
}

// sequenceGivingWayToIdentity names the removed sequence a column owns where the plan
// gives the column an identity, and is empty otherwise. Left until the removals, it
// holds the name the identity's sequence takes, and pg_get_serial_sequence answers
// with it rather than with the one that fills the column.
func sequenceGivingWayToIdentity(table string, colDiff difftypes.ColumnDiff, removed []schemamodel.Sequence, defaultSchema string) string {
	if _, changed := colDiff.Changes["identity"]; !changed || colDiff.Desired.IdentityGeneration == "" {
		return ""
	}
	ref, ok := tableref.Parse(table)
	if !ok {
		return ""
	}
	for _, sequence := range removed {
		owner, ok := tableref.ParseColumn(sequence.OwnedBy)
		// The catalog omits the owner schema when the sequence shares it.
		if ok && owner.Table == ref.Name && owner.Column == colDiff.ColumnName &&
			cmp.Or(owner.Schema, sequence.Schema, defaultSchema) == cmp.Or(ref.Schema, defaultSchema) {
			return sequence.QualifiedName()
		}
	}
	return ""
}

// identitiesLeavingForSequences drops the identity of each column the plan makes serial,
// ahead of the sequences it creates. The identity's own sequence holds the name the new
// one takes, and CREATE SEQUENCE answers that the relation exists.
func identitiesLeavingForSequences(result []ast.Node, diff *difftypes.SchemaDiff, vocabulary difftypes.UserTypeVocabulary) []ast.Node {
	for _, tableDiff := range diff.TablesModified {
		for _, colDiff := range tableDiff.ColumnsModified {
			if _, changed := colDiff.Changes["identity"]; !changed || colDiff.SerialSequence == "" {
				continue
			}
			column, ok := columnNodeFor(colDiff, vocabulary)
			if !ok {
				continue
			}
			result = append(result, &ast.AlterTableNode{
				Name: tableDiff.TableName,
				Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{
					Column: column, Changed: ast.ColumnProperties{Identity: true}, HasChanged: true,
				}},
			})
		}
	}
	return result
}

// serialSequencePath qualifies the sequence a plain column takes with its own
// schema, or its table's where it names none, and is empty for a column that takes
// none.
func serialSequencePath(table string, column difftypes.ColumnDiff) string {
	switch ref, ok := tableref.Parse(table); {
	case column.SerialSequence == "":
		return ""
	case column.SerialSequenceSchema != "":
		return tableref.Canonical(column.SerialSequenceSchema, column.SerialSequence)
	case ok && ref.Schema != "":
		return tableref.Canonical(ref.Schema, column.SerialSequence)
	}
	return column.SerialSequence
}

// sequenceSeeds counts the columns the plan moves each sequence past, by the
// sequence's identity key. A rollback that creates a sequence several columns drew
// from seeds it from each of them.
type sequenceSeeds struct {
	columns   map[string]int
	semantics identifier.Semantics
}

func seededSequences(diff *difftypes.SchemaDiff, semantics identifier.Semantics) sequenceSeeds {
	seeds := sequenceSeeds{columns: make(map[string]int), semantics: semantics}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if path := serialSequencePath(table.TableName, column); path != "" {
				seeds.columns[semantics.QualifiedTableIdentityKey(path)]++
			}
		}
	}
	return seeds
}

// shared reports whether the plan seeds the sequence column takes from another column
// too.
func (s sequenceSeeds) shared(table string, column difftypes.ColumnDiff) bool {
	path := serialSequencePath(table, column)
	return path != "" && s.columns[s.semantics.QualifiedTableIdentityKey(path)] > 1
}

// restatesDefault reports whether a column whose type changes away from a
// type of the schema's own sets its declared default again after the TYPE
// clause.
//
// PostgreSQL converts the stored default to the new type and keeps the old
// one inside it: `'a'::status` becomes `('a'::status)::text`. The comparison
// reads that back as the declared `'a'`, so it reports no change, but the
// default still depends on the old type, and `DROP TYPE status` is refused
// while it does (`default value for column s of table t depends on type
// status`); with CASCADE the server drops the default instead. Setting the
// declared default again leaves the column with no trace of the old type.
//
// The old type counts unless it is one of PostgreSQL's own, which nothing
// drops: an enum, an array of one, a domain over one, a composite or a range
// is restated alike, whether the schema still declares it or removes it here.
func restatesDefault(colDiff difftypes.ColumnDiff) bool {
	previous := previousColumnType(colDiff.Changes["type"])
	if previous == "" || pgtypename.BuiltIn(previous) {
		return false
	}
	return colDiff.Desired.DefaultSet || colDiff.Desired.Default != "" || colDiff.Desired.DefaultExpr != ""
}

// domainOverEnum reports whether spelled names a domain the declaration holds
// whose base type is a declared enum, or an array of either. A column changing
// type into one takes the cast and the default handling an enum target does:
// text casts to the domain through its enum, and nothing else reaches it.
func domainOverEnum(spelled string, vocabulary difftypes.UserTypeVocabulary) bool {
	enums := make(map[string]bool, len(vocabulary.Enums))
	for _, enum := range vocabulary.Enums {
		enums[bareName(enum.Name)] = true
	}
	name := bareName(strings.TrimSuffix(strings.TrimSpace(spelled), "[]"))
	// A domain may be over another domain; each step names a declared type,
	// so the walk ends within as many steps as there are domains.
	for range len(vocabulary.Defined) + 1 {
		base, ok := domainBase(name, vocabulary.Defined)
		if !ok {
			return false
		}
		if enums[base] {
			return true
		}
		name = base
	}
	return false
}

// domainBase is the bare name of the base type of the declared domain name,
// without an array suffix.
func domainBase(name string, defined []schemaext.DefinedType) (string, bool) {
	for _, definition := range defined {
		if definition.ID.Kind != objectidentity.KindDomain || len(definition.References) == 0 ||
			bareName(definition.ID.Name.Source) != name {
			continue
		}
		return bareName(strings.TrimSuffix(strings.TrimSpace(definition.References[0]), "[]")), true
	}
	return "", false
}

// addedColumnUnique is the ADD CONSTRAINT for a column that gains a
// column-level UNIQUE, or nil when it gains none.
//
// No ALTER COLUMN clause carries uniqueness, so the column's own statements
// leave it out, and without this the plan says `unique: false -> true` and
// adds nothing (stokaro/ptah#3649). The constraint takes the name PostgreSQL
// gives the same UNIQUE inside CREATE TABLE, which is also what Atlas CE
// writes: `ALTER TABLE t ADD CONSTRAINT t_c_key UNIQUE (c)`, and
// `t_c_key1` where another relation or constraint of the schema holds t_c_key.
// The comparison derives the name and the diff carries it; see
// [difftypes.TableDiff.ColumnKeyNames]. Written without the number beside an
// object the plan keeps, the statement is refused (stokaro/ptah#3859). A diff
// built by hand carries no name, and the name the server tries first stands in.
//
// The other direction needs nothing here. The live UNIQUE is a constraint the
// desired schema does not have, so the plan drops it by its name as a removed
// constraint. A column declaring unique_expr gets no constraint: uniqueness
// over the raw column is not what it asked for, and no target renders the
// expression.
func addedColumnUnique(tableDiff difftypes.TableDiff, colDiff difftypes.ColumnDiff) ast.Node {
	if _, changed := colDiff.Changes["unique"]; !changed || !colDiff.Desired.Unique ||
		strings.TrimSpace(colDiff.Desired.UniqueExpr) != "" {
		return nil
	}
	name := tableDiff.ColumnKeyNames[colDiff.ColumnName]
	if name == "" {
		table := tableDiff.TableName
		if ref, ok := tableref.Parse(tableDiff.TableName); ok {
			table = ref.Name
		}
		name = pgname.ColumnKey(table, colDiff.ColumnName)
	}
	return &ast.AlterTableNode{
		Name: tableDiff.TableName,
		Operations: []ast.AlterOperation{&ast.AddConstraintOperation{
			Constraint: ast.NewUniqueConstraint(name, colDiff.ColumnName),
		}},
	}
}

// rewritesColumnType reports whether colDiff changes the column through ALTER
// COLUMN ... TYPE: a type change, or a collation change, which PostgreSQL makes
// with the same clause and refuses alike while a view or a generated column
// reads the column.
func rewritesColumnType(colDiff difftypes.ColumnDiff) bool {
	changed := columnchange.Properties(colDiff)
	return changed.Type || changed.Collation
}

// modifyColumnComment describes a column's changes. The changes are listed in
// sorted key order so migration output is deterministic (issue #59).
func modifyColumnComment(tableName string, colDiff difftypes.ColumnDiff) ast.Node {
	changesList := make([]string, 0, len(colDiff.Changes))
	for _, changeType := range slices.Sorted(maps.Keys(colDiff.Changes)) {
		changesList = append(changesList, fmt.Sprintf("%s: %s", changeType, colDiff.Changes[changeType]))
	}
	return ast.NewDescriptiveComment(fmt.Sprintf("Modify column %s.%s: %s", tableName, colDiff.ColumnName, strings.Join(changesList, ", ")))
}

// columnNodeFor renders the column a modification carries, and reports whether
// it carried one.
//
// The vocabulary is the diff's rather than the change's: a column may name an
// enum this diff does not touch, so the type list cannot come from the change.
func columnNodeFor(
	colDiff difftypes.ColumnDiff,
	vocabulary difftypes.UserTypeVocabulary,
) (*ast.ColumnNode, bool) {
	if colDiff.Desired.Name == "" {
		return nil, false
	}
	return modelast.FromField(colDiff.Desired, vocabulary.Enums, "postgres"), true
}

// missingColumnDefinition reports a modification whose operand never arrived.
//
// Reported rather than skipped: a column the plan was asked to change and did
// not is a fact the operator needs, and rendering it anyway spells the column as
// the empty string -- `ALTER COLUMN "" TYPE` against a real table.
func missingColumnDefinition(tableName string, colDiff difftypes.ColumnDiff) ast.Node {
	return ast.NewComment(fmt.Sprintf(
		"ERROR: the diff carries no column definition for %s.%s", tableName, colDiff.ColumnName))
}

// appendNotNullConstraintRename emits the column's NOT NULL constraint name
// transition, if it has one and the target can keep a name at all.
//
// A rename rather than a drop and an add, because for a NOT NULL those are not
// equivalent: PostgreSQL generates a name for an unnamed one, so re-adding
// through `ALTER COLUMN ... SET NOT NULL` lands on the generated name rather
// than the declared one, and the column is momentarily nullable in between.
//
// Like a comment, it sits beside the column's other changes rather than inside
// them, so a column whose only difference is the constraint's name gets no
// ALTER COLUMN at all.
//
// The gate is the capability rather than the dialect name: the comparator can
// only produce this change from a description that named the constraint, and a
// target that does not persist the name has no constraint to rename
// (stokaro/ptah#2161).
func (p *Planner) appendNotNullConstraintRename(
	result []ast.Node,
	table string,
	colDiff difftypes.ColumnDiff,
) []ast.Node {
	if colDiff.NotNullConstraintNameChange == nil {
		return result
	}
	// A target that does not persist the name says so, rather than dropping the
	// declaration on the floor. The renderer refuses this at CREATE TABLE; a
	// column that already exists never reaches that path, so without this the
	// declared name simply vanished from the plan with no diagnostic -- the
	// silent drop this whole path exists to prevent.
	//
	// A comment rather than an error, following the precedent one function
	// down: a capability-gated change the planner cannot make is stated in the
	// plan, naming the key and the release that added it.
	if !p.caps.Has(capability.NamedNotNullConstraints) {
		return append(result, ast.NewComment(fmt.Sprintf(
			"WARNING: Column %s.%s declares NOT NULL constraint name %q, but naming a NOT NULL requires target capability %s, unavailable on this target (PostgreSQL added it in 18); the constraint is applied without the name.",
			table,
			colDiff.ColumnName,
			colDiff.NotNullConstraintNameChange.Desired,
			capability.NamedNotNullConstraints,
		)))
	}
	// Nothing to rename FROM. The catalog reported no name, so the constraint
	// has to be established under the declared one instead, which is the
	// column's own NOT NULL change rather than a rename; see
	// [Planner.addedNotNullName].
	if colDiff.NotNullConstraintNameChange.Current == "" {
		return result
	}
	return append(result, &ast.AlterTableNode{
		Name: table,
		Operations: []ast.AlterOperation{&ast.RenameConstraintOperation{
			From: colDiff.NotNullConstraintNameChange.Current,
			To:   colDiff.NotNullConstraintNameChange.Desired,
		}},
	})
}

// addedNotNullName is the name of the NOT NULL a modification adds to a column
// that holds none, or empty where the server is left to name it.
//
// The comparison asks for a name here only when it is not the one the server would
// give, so an ordinary SET NOT NULL stays as it is.
func (p *Planner) addedNotNullName(colDiff difftypes.ColumnDiff) string {
	change := colDiff.NotNullConstraintNameChange
	if change == nil || change.Current != "" || colDiff.Changes["nullable"] == "" ||
		!p.caps.Has(capability.NamedNotNullConstraints) {
		return ""
	}
	return change.Desired
}

// appendColumnComment emits the column's comment transition, if it has one.
func appendColumnComment(result []ast.Node, table string, colDiff difftypes.ColumnDiff) []ast.Node {
	if colDiff.CommentChange == nil {
		return result
	}
	return append(result, &ast.AlterTableNode{
		Name: table,
		Operations: []ast.AlterOperation{&ast.SetCommentOperation{
			Column:     colDiff.ColumnName,
			Comment:    colDiff.CommentChange.Desired,
			HasCurrent: colDiff.CommentChange.Current != "",
		}},
	})
}

func (p *Planner) planColumnGeneration(
	result []ast.Node, table string, column difftypes.ColumnDiff, vocabulary difftypes.UserTypeVocabulary,
) ([]ast.Node, bool) {
	if dropsGeneratedExpression(column) {
		return result, true
	}
	node, ok := columnNodeFor(column, vocabulary)
	if !ok {
		return append(result, missingColumnDefinition(table, column)), false
	}
	return p.modifyGeneratedColumnExpression(result, table, column, node), true
}

func (p *Planner) modifyGeneratedColumnExpression(
	result []ast.Node,
	tableName string,
	colDiff difftypes.ColumnDiff,
	columnNode *ast.ColumnNode,
) []ast.Node {
	if columnNode == nil || strings.TrimSpace(columnNode.GeneratedExpression) == "" {
		return append(result, ast.NewComment(fmt.Sprintf(
			"WARNING: Generated column %s.%s changed, but the target schema is not a generated column; manual migration required.",
			tableName,
			colDiff.ColumnName,
		)))
	}
	if !p.capabilities().Has(capability.AlterGeneratedColumnExpression) {
		// The refusal is a capability verdict, so it reads as one. A plan for
		// a PostgreSQL-compatible engine, a managed provider that withholds
		// the statement, or a preset composed with .With(..., false) lands
		// here with a version number that explains nothing; the release that
		// added the statement follows the key as its reason.
		return append(result, ast.NewComment(fmt.Sprintf(
			"WARNING: Generated column %s.%s changed, but ALTER COLUMN SET EXPRESSION requires target capability %s, unavailable on this target (PostgreSQL added it in 17); manual migration required.",
			tableName,
			colDiff.ColumnName,
			capability.AlterGeneratedColumnExpression,
		)))
	}

	alterNode := &ast.AlterTableNode{
		Name: tableName,
		Operations: []ast.AlterOperation{
			&ast.AlterGeneratedColumnExpressionOperation{
				ColumnName: colDiff.ColumnName,
				Expression: columnNode.GeneratedExpression,
			},
		},
	}
	// The description heads the statement it describes, as every other one
	// does: written after it, it would read as the heading of the statement
	// that follows, such as the column's comment.
	return append(result,
		ast.NewDescriptiveComment(fmt.Sprintf(
			"Modify generated column %s.%s: %s",
			tableName,
			colDiff.ColumnName,
			colDiff.Changes["generated"],
		)),
		alterNode,
	)
}

// appendDroppedGeneratedExpressions releases expressions before changing
// any of the columns they depend on.
func appendDroppedGeneratedExpressions(result []ast.Node, tableDiff difftypes.TableDiff) []ast.Node {
	for _, column := range tableDiff.ColumnsModified {
		if dropsGeneratedExpression(column) {
			result = append(result, &ast.AlterTableNode{Name: tableDiff.TableName, Operations: []ast.AlterOperation{
				&ast.AlterColumnOperation{ColumnName: column.ColumnName, Action: ast.AlterColumnDropExpression},
			}})
		}
	}
	return result
}

func dropsGeneratedExpression(column difftypes.ColumnDiff) bool {
	return isGeneratedColumnChange(column) && strings.EqualFold(column.PreviousGeneratedKind, "STORED") &&
		strings.TrimSpace(column.Desired.GeneratedExpression) == "" && column.Desired.GeneratedKind == ""
}

func isGeneratedColumnChange(colDiff difftypes.ColumnDiff) bool {
	_, ok := colDiff.Changes["generated"]
	return ok
}

// withoutGeneratedChange is colDiff without its expression change, which
// [Planner.modifyGeneratedColumnExpression] plans. The diff's own map is not
// changed.
func withoutGeneratedChange(colDiff difftypes.ColumnDiff) difftypes.ColumnDiff {
	changes := maps.Clone(colDiff.Changes)
	delete(changes, "generated")
	colDiff.Changes = changes
	return colDiff
}

// findGeneratedTableByDiffName resolves the declared table a TableDiff names.
//
// The two do not always spell the schema the same way. A TableDiff carries the
// name the DESIRED schema spells, while the schema this resolves against is the
// pre-change database converted back to a goschema in the down direction --
// where every name is spelled the way the catalog reported it. Table comparison
// keys through identifier semantics and therefore reports `users` and
// `public.users` as ONE modified table, so an `==` here split what the
// comparator had already joined: the lookup answered nil, no field was found,
// and addNewTableColumns emitted NOTHING. A rollback of a DROP COLUMN then
// omitted the ALTER TABLE ... ADD COLUMN that restores it, exited 0 and reported
// success.
func findGeneratedTableByDiffName(
	declared []schemamodel.Table,
	tableName string,
	semantics identifier.Semantics,
) *schemamodel.Table {
	return objectlookup.Qualified(declared, tableName, semantics)
}

func previousColumnType(change string) string {
	before, _, ok := strings.Cut(change, " -> ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(before)
}

func previousColumnNullable(change string) bool {
	before, _, ok := strings.Cut(change, " -> ")
	return ok && strings.TrimSpace(before) == "true"
}

// removeTableColumnsFromDiff drops the columns of tableDiff the declaration no
// longer holds. A generated column goes first: it may be computed from another
// removed column, which a drop could otherwise take only with CASCADE.
func (p *Planner) removeTableColumnsFromDiff(result []ast.Node, diff *difftypes.SchemaDiff, tableDiff difftypes.TableDiff, earlyColumns map[string]bool, ahead routinesAhead, droppedPolicies map[objectidentity.Key]bool) []ast.Node {
	columns := make([]schemamodel.Field, 0, len(tableDiff.ColumnsRemoved))
	for _, generated := range []bool{true, false} {
		for _, column := range tableDiff.ColumnsRemoved {
			if isGenerated(column) == generated {
				columns = append(columns, column)
			}
		}
	}
	for _, column := range columns {
		if earlyColumns[tableDiff.TableName+"\x00"+column.Name] {
			continue
		}
		result = p.appendRoutineDrops(result, ahead.ofColumn(tableDiff.TableName, column.Name))
		cascade := p.cascades(columnDropRelies(diff, tableDiff, droppedPolicies))
		dropOp := &ast.DropColumnOperation{
			ColumnName: column.Name,
			Cascade:    cascade,
		}
		alterNode := &ast.AlterTableNode{
			Name:       tableDiff.TableName,
			Operations: []ast.AlterOperation{dropOp},
		}
		result = append(result, alterNode)
		warning := fmt.Sprintf("WARNING: Dropping column %s.%s - This will delete data!", tableDiff.TableName, column.Name)
		if cascade {
			warning = fmt.Sprintf("WARNING: Dropping column %s.%s with CASCADE - This will delete data and dependent objects!", tableDiff.TableName, column.Name)
		}
		result = append(result, ast.NewDescriptiveComment(warning))
	}
	return result
}

// appendTableComment emits the table's comment transition, if it has one.
func appendTableComment(result []ast.Node, tableDiff difftypes.TableDiff) []ast.Node {
	if tableDiff.CommentChange == nil {
		return result
	}
	return append(result, &ast.AlterTableNode{
		Name: tableDiff.TableName,
		Operations: []ast.AlterOperation{&ast.SetCommentOperation{
			Comment:    tableDiff.CommentChange.Desired,
			HasCurrent: tableDiff.CommentChange.Current != "",
		}},
	})
}

// columnsLeavingTheirKeyToTheTable is the columns tableDiff adds, without their own
// PRIMARY KEY where the plan adds the table's primary key as a constraint. A key
// declared on the table carries that flag on its column too, and written twice the
// second answers `multiple primary keys for table "parent" are not allowed`, measured
// on PostgreSQL 18.6 and CockroachDB v26.3.5. The rest of the family has not been
// measured.
func (p *Planner) columnsLeavingTheirKeyToTheTable(tableDiff difftypes.TableDiff, diff *difftypes.SchemaDiff, semantics identifier.Semantics) difftypes.ColumnChanges {
	if p.targetDialect() != platform.Postgres && p.targetDialect() != platform.CockroachDB {
		return tableDiff.ColumnsAdded
	}
	table := semantics.QualifiedTableIdentityKey(tableDiff.TableName)
	addsKey := slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return strings.EqualFold(add.Type, "PRIMARY KEY") && semantics.QualifiedTableIdentityKey(add.TableName) == table
	})
	if !addsKey {
		return tableDiff.ColumnsAdded
	}
	columns := slices.Clone(tableDiff.ColumnsAdded)
	for i := range columns {
		if columns[i].Primary {
			columns[i].Primary, columns[i].Nullable = false, false
		}
	}
	return columns
}

func (p *Planner) addAndModifyTableColumns(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	seeds := seededSequences(diff, semantics)
	for _, tableDiff := range diff.TablesModified {
		tableDiff.ColumnsAdded = p.columnsLeavingTheirKeyToTheTable(tableDiff, diff, semantics)
		// The table's own comment
		// are emitted before its columns' changes, so a table whose only
		// difference is its comment still produces a statement: the condition
		// below asks about columns, and the comment belongs to the table
		// (stokaro/ptah#2168).
		result = appendTableComment(result, tableDiff)
		if len(tableDiff.ColumnsAdded) > 0 || len(tableDiff.ColumnsModified) > 0 {
			// Track the initial length to see if any actual operations were added
			initialLength := len(result)

			// Add new columns
			var added, modified []ast.Node
			result, added = p.addNewTableColumns(result, tableDiff, diff.DeclaredTables, diff.DeclaredUserTypes, semantics)

			// Modify existing columns
			result, modified = p.modifyExistingTableColumns(result, tableDiff, diff.DeclaredUserTypes, diff.SequencesRemoved, diff.ConstraintsRemoved, seeds, convertedColumns(diff, tableDiff, semantics))

			// The column comments follow all of the table's column statements,
			// the columns the table holds first, as the community binary writes
			// them. Between two column changes a comment would split the one
			// ALTER TABLE the exact style writes for the table, and ahead of a
			// change to its own column it would hold that change behind it.
			result = slices.Concat(result, modified, added)

			// Only add the comment if actual operations were performed
			if len(result) > initialLength {
				// Insert the comment at the beginning of the operations for this table
				astCommentNode := ast.NewDescriptiveComment(fmt.Sprintf("Add/modify columns for table: %s", tableDiff.TableName))
				// Insert the comment before the operations we just added
				newResult := make([]ast.Node, 0, len(result)+1)
				newResult = append(newResult, result[:initialLength]...)
				newResult = append(newResult, astCommentNode)
				newResult = append(newResult, result[initialLength:]...)
				result = newResult
			}
		}
	}
	return result
}

// addForeignKeyConstraintsForModifiedTables adds foreign key constraints for all newly added columns
// across all modified tables. This ensures that all columns exist before any foreign key constraints
// are created, preventing dependency ordering issues.
func (p *Planner) addForeignKeyConstraintsForModifiedTables(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, tableDiff := range diff.TablesModified {
		if len(tableDiff.ColumnsAdded) > 0 {
			// Track the initial length to see if any actual operations were added
			initialLength := len(result)

			// Add foreign key constraints for new columns
			result = p.addForeignKeyConstraintsForNewColumns(result, tableDiff, diff.DeclaredTables, semantics)

			// Only add the comment if actual operations were performed
			if len(result) > initialLength {
				// Insert the comment at the beginning of the operations for this table
				astCommentNode := ast.NewDescriptiveComment(fmt.Sprintf("Add foreign key constraints for table: %s", tableDiff.TableName))
				// Insert the comment before the operations we just added
				newResult := make([]ast.Node, 0, len(result)+1)
				newResult = append(newResult, result[:initialLength]...)
				newResult = append(newResult, astCommentNode)
				newResult = append(newResult, result[initialLength:]...)
				result = newResult
			}
		}
	}
	return result
}

func (p *Planner) removeTableColumns(result []ast.Node, diff *difftypes.SchemaDiff, earlyColumns map[string]bool, ahead routinesAhead, droppedPolicies map[objectidentity.Key]bool) []ast.Node {
	for _, tableDiff := range diff.TablesModified {
		if len(tableDiff.ColumnsRemoved) > 0 {
			astCommentNode := ast.NewDescriptiveComment(fmt.Sprintf("Remove columns from table: %s", tableDiff.TableName))
			result = append(result, astCommentNode)

			// Remove columns (dangerous!)
			result = p.removeTableColumnsFromDiff(result, diff, tableDiff, earlyColumns, ahead, droppedPolicies)
		}
	}
	return result
}

func (p *Planner) removeEarlyGeneratedColumns(result []ast.Node, diff *difftypes.SchemaDiff, earlyColumns map[string]bool, ahead routinesAhead) []ast.Node {
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsRemoved {
			if !earlyColumns[table.TableName+"\x00"+column.Name] {
				continue
			}
			result = p.appendRoutineDrops(result, ahead.ofColumn(table.TableName, column.Name))
			result = append(result, &ast.AlterTableNode{Name: table.TableName, Operations: []ast.AlterOperation{
				&ast.DropColumnOperation{ColumnName: column.Name},
			}})
		}
	}
	return result
}

func (p *Planner) addNewIndexes(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	include func(difftypes.IndexRef) bool,
) []ast.Node {
	indexRemovals := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(p.targetDialect()),
		diff.IndexRemovals(),
	)
	guardedDrops := p.capabilities().Has(capability.DropIndexIfExists)
	constraintBacked := diff.ConstraintBackedIndexRemovalSet()

	// The declaration travels WITH the addition (stokaro/ptah#2315).
	for _, change := range diff.IndexesAdded {
		ref := difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}
		if !include(ref) {
			continue
		}
		index := change.Index
		for removal := range indexRemovals.Matches(ref) {
			if _, ownedByConstraint := constraintBacked[removal]; ownedByConstraint {
				result = append(result, p.constraintBackedIndexDropNode(removal))
				continue
			}
			dropIndexNode := ast.NewDropIndex(removal.Name).
				SetTable(removal.TableName)
			if guardedDrops {
				dropIndexNode.SetIfExists()
			}
			result = append(result, dropIndexNode)
		}
		// IndexRef is the validated owner identity. Apply it to the local copy
		// before conversion so source metadata cannot reintroduce an
		// unqualified or ambiguous table association.
		index.TableName = ref.TableName
		indexNode := modelast.FromIndex(index)
		// CONCURRENTLY is opt-in policy AND capability-gated: the
		// planner never emits it for a target that rejects it
		// (issue #226; CockroachDB-style presets keep plain
		// CREATE INDEX even when the policy is on).
		//
		// Assigned rather than switched on, because the converter carries the
		// declaration too (stokaro/ptah#3042) and this is the path that owns
		// the answer. A conditional that could only turn it ON would let a
		// declaration past both gates here: the capability check above, and
		// the partitioned-table exclusion concurrentindex.DeclaredRefs makes,
		// where PostgreSQL refuses a concurrent build outright.
		indexNode.Concurrently = p.usesConcurrentIndex(ref) &&
			p.capabilities().Has(capability.CreateIndexConcurrently)
		result = append(result, indexNode)
	}
	return result
}

func (p *Planner) removeIndexes(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	released map[difftypes.IndexRef]struct{},
) []ast.Node {
	rebuiltAsConstraint := diff.IndexRemovalsRebuiltAsUniqueConstraints()
	indexAdditions := indexscope.NewConflictSetWithSemantics(
		diff.EffectiveIdentifierSemantics(p.targetDialect()),
		diff.IndexAdditions(),
	)
	for _, ref := range diff.IndexRemovals() {
		if indexAdditions.Contains(ref) {
			continue
		}
		// A removal a UNIQUE constraint addition rebuilds was already emitted
		// ahead of that addition, which is the only order the server accepts;
		// dropping it again here would land after the add and delete the index
		// the constraint now needs. A released one went ahead of the column
		// changes, for the same reason.
		_, rebuilt := rebuiltAsConstraint[ref]
		_, dropped := released[ref]
		if rebuilt || dropped {
			continue
		}
		result = append(result, p.dropIndexNode(diff, ref))
	}
	return result
}

// dropIndexNode is the statement that removes the index ref.
func (p *Planner) dropIndexNode(diff *difftypes.SchemaDiff, ref difftypes.IndexRef) ast.Node {
	if _, ownedByConstraint := diff.ConstraintBackedIndexRemovalSet()[ref]; ownedByConstraint {
		return p.constraintBackedIndexDropNode(ref)
	}
	dropIndexNode := ast.NewDropIndex(ref.Name).
		SetTable(ref.TableName)
	// IF EXISTS on DROP INDEX is capability-gated intent, mirroring the MySQL
	// planner (issue #226). Every supported PostgreSQL line has the guard, so
	// the default preset keeps today's output; a preset without it (or a
	// composed set) actually changes the plan.
	if p.capabilities().Has(capability.DropIndexIfExists) {
		dropIndexNode.SetIfExists()
	}
	// CONCURRENTLY on a drop is opt-in policy AND capability-gated, exactly
	// like the build side. A redefinition never reaches here (removeIndexes
	// skips it as an addition conflict), and a constraint's backing index left
	// through the branch above, so a concurrent drop is always a standalone
	// index removal — never the drop half of a rebuild and never an index
	// backing a constraint, both of which PostgreSQL refuses to drop
	// concurrently.
	if p.usesConcurrentIndexDrop(ref) && p.capabilities().Has(capability.DropIndexConcurrently) {
		dropIndexNode.SetConcurrently()
	}
	return dropIndexNode
}

// keysDroppedAhead answers the removed keys the plan drops ahead of its column
// changes: each one that holds the name a column's own key takes, and what a
// foreign key or a column change the plan makes cannot run over.
func (p *Planner) keysDroppedAhead(diff *difftypes.SchemaDiff) keyrelease.Releases {
	released := keyrelease.Find(diff, p.targetDialect()).With(keyrelease.NamesIndexesTake(diff, p.targetDialect()))
	// A foreign key the plan adds would bind to a removed key still there, and
	// that key's drop would then stop at it.
	if described, _ := platform.Lookup(p.targetDialect()); described.Comparison.ForeignKeyHoldsItsKey {
		released = released.With(keyrelease.UnderAddedForeignKeys(diff, p.targetDialect()))
	}
	// PostgreSQL refuses a column change that a primary key it replaces or removes
	// still stands in the way of. The rest of the family has not been measured.
	if p.targetDialect() == platform.Postgres {
		released = released.With(keyrelease.PrimaryKeysUnderColumnChanges(diff, p.targetDialect()))
	}
	return released.With(keyrelease.NamesRenamedKeysTake(diff, p.targetDialect()))
}

// releaseKeyNames drops the removed keys released holds, each as its removal
// step would drop it; see [keyrelease.Find].
func (p *Planner) releaseKeyNames(result []ast.Node, diff *difftypes.SchemaDiff, released keyrelease.Releases) []ast.Node {
	state := constraintPlanState{droppedForModify: make(map[constraintHostKey]struct{})}
	for _, info := range released.Constraints {
		result = p.appendScopedDrop(result, info.TableName, info.Name, info.Identity, state)
	}
	for _, ref := range released.Indexes {
		result = append(result, p.dropIndexNode(diff, ref))
	}
	return result
}

// constraintBackedIndexDropNode removes an index a UNIQUE constraint enforces,
// through the constraint.
//
// PostgreSQL does not accept the index spelling for one: `DROP INDEX
// "uq_users_email"` comes back as `cannot drop index uq_users_email because
// constraint uq_users_email on table users requires it (SQLSTATE 2BP01)`,
// measured on 17.10. Dropping the constraint takes its index with it, which is
// what the pinned community binary plans for the same change:
// `ALTER TABLE "users" DROP CONSTRAINT "uq_users_email"`, followed by the
// CREATE INDEX that replaces it when there is one. The comparator marks these
// removals (ConstraintBackedIndexRemovals) because it is the side that read the
// constraint catalog.
//
// IF EXISTS is unconditional, matching removeConstraints: every supported
// PostgreSQL line accepts it on DROP CONSTRAINT, and the DropIndexIfExists
// capability speaks for the DROP INDEX spelling only.
func (p *Planner) constraintBackedIndexDropNode(ref difftypes.IndexRef) ast.Node {
	return &ast.AlterTableNode{
		Name: ref.TableName,
		Operations: []ast.AlterOperation{&ast.DropConstraintOperation{
			ConstraintName: ref.Name,
			IfExists:       true,
		}},
	}
}

// removeTables drops the tables the declaration no longer holds. A table whose
// row-level security policy reads another removed table goes before that
// table when its policy has not already been dropped; see [tableDropRelies].
func (p *Planner) removeTables(result []ast.Node, diff *difftypes.SchemaDiff, ahead routinesAhead, droppedPolicies map[objectidentity.Key]bool) []ast.Node {
	_, later := p.removedTablesAroundTypes(diff, ahead)
	return p.removeTableGroups(result, diff, later, ahead, droppedPolicies)
}

// removeTablesHoldingTypes drops the removed tables a removed type over another
// removed table's row is the column type of, and the routines that take such a type.
// They run ahead of the window the type leaves in; see
// [Planner.removedTablesAroundTypes].
func (p *Planner) removeTablesHoldingTypes(result []ast.Node, diff *difftypes.SchemaDiff, ahead routinesAhead, droppedPolicies map[objectidentity.Key]bool) []ast.Node {
	holding, _ := p.removedTablesAroundTypes(diff, ahead)
	result = p.removeTableGroups(result, diff, holding, ahead, droppedPolicies)
	for _, name := range typesOverRemovedRows(diff) {
		result = p.appendRoutineDrops(result, ahead.of(name))
	}
	return result
}

// removeTableGroups writes one DROP TABLE for each of groups, with the routines
// that leave just ahead of its tables.
func (p *Planner) removeTableGroups(result []ast.Node, diff *difftypes.SchemaDiff, groups [][]string, ahead routinesAhead, droppedPolicies map[objectidentity.Key]bool) []ast.Node {
	dropped := ahead.tablesDropped
	for _, group := range groups {
		for _, tableName := range group {
			result = p.appendRoutineDrops(result, ahead.of(tableName))
		}
		dropTableNode := ast.NewDropTable(group[0]).SetNames(group).
			SetIfExists()
		if p.describes() {
			dropTableNode.SetComment("WARNING: This will delete all data!")
		}
		for _, tableName := range group {
			dropped[tableName] = true
		}
		relied := false
		for _, tableName := range group {
			relied = relied || tableDropRelies(diff, tableName, dropped, droppedPolicies)
		}
		if p.cascades(relied) {
			dropTableNode.SetCascade()
		}

		result = append(result, dropTableNode)
	}
	return result
}

// removedTableGroups is the removed tables in the order they are dropped, each
// group one statement. A table is a group of its own, except in the exact
// style, where tables whose captured objects read each other in a cycle, such
// as two policies that each read the other table, go in one DROP TABLE.
// PostgreSQL drops the tables one statement names together, so their
// dependencies on each other need no CASCADE; one drop at a time, the first
// would rely on it.
func (p *Planner) removedTableGroups(diff *difftypes.SchemaDiff, ahead routinesAhead) [][]string {
	order := removedTableOrder(diff, ahead)
	groups := make([][]string, 0, len(order))
	if !p.exact() {
		for _, name := range order {
			groups = append(groups, []string{name})
		}
		return groups
	}
	readers := make(map[string]schemaext.Objects, len(diff.TablesRemoved))
	for _, removal := range diff.TablesRemoved {
		readers[removal.Name] = removal.Current.OwnedObjects
	}
	grouped := make(map[string]bool, len(order))
	for i, name := range order {
		if grouped[name] {
			continue
		}
		group := []string{name}
		grouped[name] = true
		// A table a later table's object reads joins that table, and so
		// does every table the group's members are read by in turn.
		for changed := true; changed; {
			changed = false
			for _, later := range order[i+1:] {
				if grouped[later] {
					continue
				}
				if slices.ContainsFunc(group, func(member string) bool { return capturedReads(readers[later], member, relationSemantics(diff)) }) {
					group = append(group, later)
					grouped[later] = true
					changed = true
				}
			}
		}
		groups = append(groups, group)
	}
	return groups
}

// removedTableOrder is the order the removed tables are dropped in: children
// before the tables their foreign keys reference, a partition or an inheriting
// table before its parent, and a table whose captured object reads another
// removed table before that table.
func removedTableOrder(diff *difftypes.SchemaDiff, ahead routinesAhead) []string {
	names := deporder.TableDropOrderWithDependencies(diff.TablesRemoved.Names(), diff.DeclaredTables, diff.DeclaredTableDependencies)
	readers := make(map[string][]string)
	for _, removal := range diff.TablesRemoved {
		readers[removal.Name] = slices.Clone(ahead.tablesAfter[removal.Name])
		for _, name := range names {
			if name != removal.Name && (capturedReads(removal.Current.OwnedObjects, name, relationSemantics(diff)) ||
				slices.Contains(removal.Current.Table.Parents, name)) {
				readers[removal.Name] = append(readers[removal.Name], name)
			}
		}
	}
	return deporder.StableReverseDependencySort(names, readers)
}

func (p *Planner) removeEnums(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, enum := range diff.EnumsRemoved {
		// Every column, routine and type that can use the enum is changed or
		// removed by an earlier step, so the drop never relies on CASCADE.
		dropTypeNode := ast.NewDropType(enum.QualifiedName()).
			SetIfExists()
		if p.cascades(false) {
			dropTypeNode.SetCascade()
		}
		if p.describes() {
			dropTypeNode.SetComment("WARNING: Make sure no tables use this enum!")
		}

		result = append(result, dropTypeNode)
	}
	return result
}

// GenerateMigrationAST generates PostgreSQL-specific migration AST statements from schema differences.
//
// This method transforms the schema differences captured in the SchemaDiff into executable
// PostgreSQL AST statements that can be applied to bring the database schema in line with the target
// schema. The generated AST follows PostgreSQL-specific syntax and best practices.
//
// # Migration Order
//
// The SQL statements are generated in a specific order to avoid dependency conflicts:
//  1. Create new enum types (required before tables that use them)
//  2. Modify existing enum types (add new values)
//  3. Create new tables
//  4. Modify existing tables (add/modify/remove columns)
//  5. Add new indexes
//  6. Remove indexes (safe operations)
//  7. Remove tables (dangerous - commented out by default)
//  8. Remove enum types (dangerous - commented out by default)
//
// # PostgreSQL-Specific Features
//
//   - Native ENUM types with CREATE TYPE and ALTER TYPE statements
//   - SERIAL columns for auto-increment functionality
//   - Proper handling of enum value limitations (cannot remove values easily)
//   - PostgreSQL-specific syntax for ALTER statements
//
// # Parameters
//
//   - diff: The schema differences to be applied
//   - generated: The target schema parsed from Go struct annotations
//
// # Examples
//
// Basic enum and table creation:
//
//	diff := &differtypes.SchemaDiff{
//		EnumsAdded:  []string{"user_status"},
//		TablesAdded: []string{"users"},
//	}
//
//	generated := &schemamodel.Database{
//		Enums: []schemamodel.Enum{
//			{Name: "user_status", Values: []string{"active", "inactive"}},
//		},
//		Tables: []schemamodel.Table{
//			{Name: "users", StructName: "User"},
//		},
//		Fields: []schemamodel.Field{
//			{Name: "id", Type: "SERIAL", StructName: "User", Primary: true},
//			{Name: "status", Type: "user_status", StructName: "User"},
//		},
//	}
//
//	nodes, err := planner.GenerateMigrationAST(ctx, runtime, diff)
//	if err != nil {
//		return err
//	}
//	// Results in:
//	// 1. CREATE TYPE user_status AS ENUM ('active', 'inactive');
//	// 2. CREATE TABLE users (id SERIAL PRIMARY KEY, status user_status);
//
// Table modification with column changes:
//
//	diff := &differtypes.SchemaDiff{
//		TablesModified: []differtypes.TableDiff{
//			{
//				TableName:    "users",
//				ColumnsAdded: []string{"email"},
//				ColumnsModified: []differtypes.ColumnDiff{
//					{ColumnName: "name", Changes: map[string]string{"type": "VARCHAR(255)"}},
//				},
//			},
//		},
//	}
//	// Results in ALTER TABLE statements for adding and modifying columns
//
// # Return Value
//
// Returns a slice of AST nodes representing SQL statements or an error when
// the diff cannot be planned safely. Each node can be rendered to SQL using a
// PostgreSQL-specific visitor.
//
// # Object kinds the target cannot host
//
// No phase below asks whether the target hosts the object kind it emits. The
// planner emits the node and the renderer answers, because the renderer is the
// one component both this path and the offline `schema render` converter pass
// through. Keeping that answer in one place prevents the plan path from
// silently dropping an unsupported object while `schema render` reports it
// differently (stokaro/ptah#929).
func (p *Planner) GenerateMigrationAST(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff) (plannedNodes []ast.Node, planErr error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	defer func() {
		if err := ctx.Err(); err != nil {
			plannedNodes, planErr = nil, err
		}
	}()

	var windows featurehost.Windows
	nodes, err := p.generateMigrationAST(ctx, runtime, diff, &windows)
	if err != nil {
		return nil, err
	}
	nodes, err = p.scheduleFeatures(ctx, runtime, diff, nodes, windows)
	if err != nil {
		return nil, err
	}
	nodes = p.dropRemovedSchemas(nodes, diff)
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	nodes = releasePartitionBounds(nodes, diff, semantics)
	requirePartitionForeignKeyValidation(nodes, diff, semantics)
	nodes, err = releaseNamespaceNames(nodes, diff, p.targetDialect(), semantics)
	if err != nil {
		return nil, err
	}
	// Over the scheduled plan: another statement earlier would shift the
	// places the owners' operations join it at.
	if p.materializedLockSafe {
		nodes, err = planMaterializedSwaps(nodes, diff, semantics)
		if err != nil {
			return nil, err
		}
	}
	nodes = laterStepsAsOwner(diff, nodes, semantics)
	if p.exact() {
		// Over the scheduled plan, owner operations included, because what a
		// guard is for depends on every statement before it.
		p.settleGuards(nodes, diff)
	}
	return nodes, nil
}

// refuseUnplannedChanges validates the diff before any statements are planned.
func (p *Planner) refuseUnplannedChanges(diff *difftypes.SchemaDiff) error {
	if err := schemaprecondition.RefuseDatabaseChanges(DialectName, diff); err != nil {
		return err
	}
	// No owner on this family plans a setting attached to a view or a
	// materialized view, and scheduleFeatures dispatches only standalone and table changes.
	if err := schemaprecondition.RefuseViewFeatureChanges(p.targetDialect(), diff); err != nil {
		return err
	}
	if err := p.refuseIndexChangesInPlace(diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseSerialSequenceChanges(p.targetDialect(), diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseDenies(p.targetDialect(), diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseConstraintDisables(p.targetDialect(), p.capabilities(), diff); err != nil {
		return err
	}
	if err := schemaprecondition.RefuseRoleMemberships(p.targetDialect(), p.capabilities(), diff); err != nil {
		return err
	}
	// The identity check alone. Nothing is resolved: an addition carries its
	// own declaration (stokaro/ptah#2315).
	if err := indexscope.ValidateDiffWithSemantics(
		p.targetDialect(),
		diff.EffectiveIdentifierSemantics(p.targetDialect()),
		diff,
	); err != nil {
		return err
	}
	// CREATE OR REPLACE activates a disabled trigger. Do not change its
	// firing behavior as a side effect of changing the declared events.
	if err := p.refuseForeignDialectChanges(diff); err != nil {
		return err
	}
	for _, trigger := range diff.TriggersModified {
		if _, changesStatus := trigger.Changes[difftypes.TriggerStatusChange]; changesStatus && !trigger.StatusOnly() {
			return fmt.Errorf("cannot replace trigger %q on %s: the change would alter its disabled status", trigger.TriggerName, trigger.TableName)
		}
	}
	// Row-level security belongs to its feature owner on this family, which
	// plans it through the runtime. A shared row-security entry reaches this
	// planner only in a diff built by hand, and planning nothing for it
	// would report an access-control change applied.
	if err := schemaprecondition.RefuseSharedRowSecurity(p.targetDialect(), diff); err != nil {
		return err
	}
	return refuseUsedTypeRebuilds(diff)
}

func (p *Planner) generateMigrationAST(ctx context.Context, runtime featureplan.Runtime, diff *difftypes.SchemaDiff, windows *featurehost.Windows) ([]ast.Node, error) {
	if err := p.refuseUnplannedChanges(diff); err != nil {
		return nil, err
	}
	var result []ast.Node
	var err error
	// One set of identifier rules for the whole plan. Every question of the form
	// "do these two spellings name the same object" is answered with it, so the
	// resolvers below and the statements that accompany what they resolve cannot
	// disagree about which table a reference belongs to.
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())

	// The columns of an enum that is created again change their type as any
	// other column does, so every step below sees them; see
	// [withEnumConversions].
	if diff, err = withEnumConversions(diff, enumrebuild.Target{Semantics: semantics, Capabilities: p.capabilities()}); err != nil {
		return nil, err
	}

	// The generated columns a type change of a column they read takes out of
	// their table and puts back; see [generatedRebuild]. Their own column
	// changes leave the diff: the rebuild adds each one as declared.
	generatedRebuilds, err := planGeneratedRebuilds(diff, semantics, p.targetDialect())
	if err != nil {
		return nil, err
	}
	diff = withoutRebuiltColumnChanges(diff, generatedRebuilds, semantics)
	// A rebuilt generated column is added back as declared, kind included, so
	// only a column the plan keeps can ask for a kind it cannot be given.
	if err := schemaprecondition.RefuseGeneratedKindChanges(p.targetDialect(), p.capabilities(), diff); err != nil {
		return nil, err
	}

	// The views, materialized views and routines a column type change, a
	// materialized view change or a view change the server cannot make in
	// place drops and creates again. Every step below that would plan one of
	// them leaves it to the rebuild. The diff arrives with the skip policy
	// already applied (see [ptah.run/core/planext.Options.SkipChangeKinds]),
	// so a change the policy left out is not here: only the drops the plan
	// makes can take a policy with them.
	rebuild := planViewRebuild(diff)
	if err := p.refuseRebuildChanges(diff, rebuild, semantics); err != nil {
		return nil, err
	}
	// Hand-built diffs may lack identities. Resolve them before either the
	// early dependency releases or the later replacement pairing uses them.
	constraintscope.Normalize(diff, semantics)
	enumReaders := planEnumReleases(diff, generatedRebuilds, semantics)
	earlyConstraints, lateConstraints := p.constraintsAroundColumnRemoval(diff, semantics)
	earlyForeignKeys := diff
	if lateConstraints != nil {
		withoutTableChanges := *diff
		withoutTableChanges.TablesModified = nil
		withoutTableChanges.TablesAdded = nil
		earlyForeignKeys = &withoutTableChanges
	}

	// A row that holds a value an enum loses stops the plan ahead of every
	// change.
	for _, guard := range removedValueGuards(diff, semantics) {
		result = append(result, ast.NewRawSQL(guard))
	}

	// 0. Create the schemas this migration adds objects to, before anything is
	// created in them. Every phase below can name a schema, so this cannot sit
	// inside one of them.
	result = p.addSchemaPreconditions(result, diff)

	// Feature operations of the prerequisite phase that create or change an
	// object join the plan here: after the schemas they read and before every
	// object that may use what they supply. Their drops join it at the end.
	prerequisites := &featurehost.PrerequisiteWindows{Creation: len(result)}

	// 1. Add new roles (roles may be referenced by RLS policies and functions)
	result = p.addNewRoles(result, diff)

	// 1b. Add new sequences before the routines and the tables. A column may
	// draw its DEFAULT from a sequence, and a LANGUAGE sql body that names one,
	// `nextval('s')`, is resolved when the routine is created: created after
	// it, the sequence is missing and the server refuses the routine with
	// `relation "s" does not exist`. A sequence names no routine, type or
	// table, so nothing has to precede it but the roles. OWNED BY is applied
	// later, after the tables exist.
	result = identitiesLeavingForSequences(result, diff, diff.DeclaredUserTypes)
	result = p.addNewSequences(result, diff)

	// 2. Add the routines whose definitions name nothing this plan creates.
	// They go first because a domain CHECK, a column DEFAULT, a policy or a
	// trigger may call them. A routine that names a type or a relation this plan
	// creates waits for it, at step 4 or among the view-likes at step 6.6; see
	// deporder.PlaceRoutines.
	placements, err := p.routinePlacements(diff, rebuild)
	if err != nil {
		return nil, err
	}
	relationPlaced := p.relationRoutines(diff, placements)
	result = p.addNewFunctions(result, diff, placements, deporder.RoutineBeforeTypes)

	// 2b. Modify existing function definitions (body, volatility, security, language).
	// PostgreSQL CREATE OR REPLACE FUNCTION updates the live definition in place
	// without affecting policies or triggers that reference the function. A
	// change the server refuses to replace is a drop and a create instead; see
	// replacementIsRefused.
	result = p.modifyExistingFunctions(result, diff, placements, deporder.RoutineBeforeTypes)

	// 3. Add new enums (PostgreSQL requires enum types to exist before tables use them)
	result = p.addNewEnums(result, diff)

	// 3b. Change the enums both sides hold, ahead of whatever the plan builds on
	// them: a table, a column, a type or a routine created before an enum is
	// created again would name the old type.
	result = p.modifyExistingEnums(result, diff)
	enumsChanged := len(result)

	// 3c. Feature operations of the type phase that create a type, change one
	// in place or rebuild one join the plan here: after the enums and the
	// routines that name no type the plan creates, which a type may name, and
	// before the routines whose signatures name a type and the tables whose
	// columns may. Their pure drops join it at step 15.
	types := &featurehost.TypeWindows{Creation: featurehost.Span{Start: len(result), End: len(result)}}

	// 4. The routines whose signatures name a type created above, before the
	// tables whose defaults may call them.
	result = p.addNewFunctions(result, diff, placements, deporder.RoutineAfterTypes)
	result = p.modifyExistingFunctions(result, diff, placements, deporder.RoutineAfterTypes)

	// 5. Add new tables
	result = p.addNewTables(result, diff, relationPlaced)

	// 5b. Drop a removed key that holds the name a column's own UNIQUE takes,
	// before the column changes below add that key. ADD CONSTRAINT c_x_key
	// otherwise answers that the name exists, and ADD COLUMN x int UNIQUE names
	// the key c_x_key1. Steps 11 and 12.5 skip what this drops.
	released := p.keysDroppedAhead(diff).With(enumReaders.removed)
	// Removed foreign keys must release referenced keys before any column or
	// constraint replacement. The same identity set suppresses later re-drops,
	// including the drop half of a foreign-key replacement.
	result, foreignKeysReleased := p.releaseRemovedForeignKeys(result, diff)
	result = p.releaseKeyNames(result, diff, released)
	result = releaseEnumReaders(result, enumReaders)
	// Whatever went ahead is not dropped again where a replacement is added.
	droppedAhead := maps.Clone(foreignKeysReleased)
	maps.Copy(droppedAhead, released.ConstraintSet())

	// Feature operations of the tables are planned here and join the plan
	// below; the drops of the policies a view rebuild depends on go first.
	features, err := p.planTableFeatures(ctx, runtime, diff)
	if err != nil {
		return nil, err
	}
	var aheadOfRebuild []ast.Node
	features.afterColumns, aheadOfRebuild = policiesAheadOfRebuild(features.afterColumns, diff, rebuild)
	result = append(result, aheadOfRebuild...)

	// 5c. Views that read a column whose type changes leave first: PostgreSQL
	// refuses ALTER COLUMN TYPE under a view. A materialized view that changes,
	// and a view the server cannot replace in place, leaves with everything
	// that depends on it. Step 6.6 puts them back.
	result = p.dropRebuiltViewLikes(result, diff, rebuild, policiesDroppedBeforeRelations(aheadOfRebuild, diff))

	// 5d. A removed sequence leaves its owner before the column changes that
	// take its default away; see [Planner.releaseRemovedSequenceOwners].
	result = p.releaseRemovedSequenceOwners(result, diff)
	result = p.releaseKeptSequenceOwners(result, diff)

	// Feature operations that stand in the way of a column change join the plan
	// here.
	result = append(result, features.aheadOfColumns...)
	windows.Lifecycle = &featurehost.Span{Start: len(result), End: len(result)}

	// 5e. A generated column that reads a column whose type changes leaves
	// its table, behind a guard that refuses what the rebuild cannot restate.
	result = dropRebuiltGeneratedColumns(result, generatedRebuilds)
	triggerColumns, err := p.planTriggerColumnChanges(diff, semantics)
	if err != nil {
		return nil, err
	}
	result = append(result, triggerColumns.drops...)

	// 6. Add and modify table columns (must be done before creating RLS policies that depend on columns)
	result = p.addAndModifyTableColumns(result, diff)

	// 6.1. The generated columns 5e dropped come back, with the indexes,
	// CHECK constraints and comments the drop took.
	result = restoreRebuiltGeneratedColumns(result, generatedRebuilds, diff.DeclaredUserTypes)
	result = restoreEnumReaders(result, enumReaders)
	result = p.restoreKeptSequenceOwners(result, diff)

	// 6.7. Associate added sequences with their owning table.column and apply
	// option changes to existing sequences, now that tables exist.
	result = p.addSequenceOwnership(result, diff)
	result = p.modifyExistingSequences(result, diff)

	// Feature operations that create or change objects join the plan here:
	// after the tables and columns they may read exist, and before the views
	// and materialized views that may read them. A TimescaleDB continuous
	// aggregate reads a hypertable or another aggregate, and a view can read
	// an aggregate.
	windows.Creation = len(result)

	// 6.6. Add and modify views, materialized views, and triggers after their
	// tables/functions exist. The routines that name a relation this plan
	// creates are ordered with the views, since either may read the other.
	result = p.addNewViewLikeObjects(result, diff, relationPlaced, rebuild)
	result = p.modifyExistingViews(result, diff, rebuild)
	result = append(result, triggerColumns.restores...)
	lateViewRebuild := rebuildReadsRemovedColumn(diff, rebuild)
	schedule := viewRebuildSchedule{late: lateViewRebuild}
	lateIndex := p.lateViewIndexFilter(diff, rebuild, lateViewRebuild)
	result = schedule.createEarlyRebuiltViewLikes(p, result, diff, rebuild, relationPlaced)

	// 7. Modify existing roles (must be done before RLS policies that reference them)
	result = p.modifyExistingRoles(result, diff)

	// 7.1. Plan the memberships of roles in roles, after every role they name
	// exists and after an ALTER ROLE has changed the INHERIT attribute that is
	// the default of a membership's inherit option.
	result = p.planRoleMemberships(result, diff)

	// 7.5. Revoke removed grants before adding replacement grants.
	result = p.removeGrants(result, diff, rebuild)
	result = p.revokeGrantOptions(result, diff, rebuild)

	// Feature operations of the dependent phase join the plan here: after the
	// views, role changes, row-security switches and policies they may name,
	// and before every removal step. Their owner orders its creations and
	// drops among themselves.
	windows.Dependent = len(result)

	// 9.1. Comments on objects that already existed, after every step that
	// creates, replaces or recreates one of them. The policies are the last
	// of those.
	result = schedule.changeEarlyObjectComments(p, result, diff)

	// 9.5. Add role privilege grants after roles and target objects exist.
	result = schedule.addEarlyGrants(p, result, diff, rebuild)

	// 10. Add new indexes
	result = p.addNewIndexes(result, diff, func(ref difftypes.IndexRef) bool { return !lateIndex(ref) })

	// 10.1. Comments on the indexes the plan keeps. An index the plan
	// creates writes its own comment above, and one it drops takes its
	// comment with it.
	result = schedule.changeEarlyIndexComments(result, diff)

	// 10.5. Add new constraints (must be done after tables and columns exist)
	result, err = p.addNewConstraints(result, earlyConstraints, droppedAhead)
	if err != nil {
		return nil, err
	}

	// 10.6. Add field-level foreign keys after referenced
	// unique indexes and constraints have been created.
	result = p.addForeignKeyConstraintsForModifiedTables(result, earlyForeignKeys)
	result = p.addForeignKeyConstraintsForNewTables(result, earlyForeignKeys)

	// 10.7. Comments on the constraints both sides already hold. A constraint
	// added above takes its comment from the statement that adds it.
	result = changeConstraintComments(result, diff)

	// 10.8. Validate the constraints the database holds NOT VALID and the
	// declaration holds validated.
	result = validateConstraints(result, diff)

	// 10.9. An index the declaration shows or hides from the optimizer.
	// CockroachDB takes the change in place; on the other engines of this
	// family the renderer refuses it by the capability rather than leave the
	// change unplanned.
	result = changeIndexVisibility(result, diff)

	// 11. Remove indexes (safe operations)
	result = p.removeIndexes(result, diff, released.IndexSet())

	// 11.8. Owned table settings, CockroachDB row-level TTL among them, after
	// the columns a policy may refer to exist and before anything is dropped
	// -- INCLUDING a column. Both halves
	// are load-bearing: a policy retargeted to a column the same plan adds
	// cannot run before that column is there, and the column it currently
	// names cannot be dropped while the policy still points at it. A plan that
	// moved an expression off a column and dropped it once emitted `DROP
	// COLUMN … CASCADE` first (stokaro/ptah#1027, stokaro/ptah#2236).
	result = append(result, features.afterColumns...)
	droppedPolicies := policiesDroppedBeforeRelations(slices.Concat(aheadOfRebuild, features.aheadOfColumns, features.afterColumns), diff)
	earlyColumns := p.columnsLeavingEarly(diff)
	ahead, err := p.routinesAheadOf(diff, rebuild, earlyColumns, droppedPolicies)
	if err != nil {
		return nil, err
	}
	// A removed CHECK on a table we keep may call a routine this plan removes.
	// Release it before moving that routine ahead of a removed relation. The
	// constraint's body is absent from the diff, so waiting until step 12.5
	// would make the relation drop rely on CASCADE for an unknown reader.
	releasedConstraints := released.ConstraintSet()
	maps.Copy(releasedConstraints, foreignKeysReleased)
	if p.exact() {
		result = p.removeConstraints(result, diff, releasedConstraints, constraintsBeforeRelations)
	}

	// 11.9. Remove triggers and view-like objects before the columns, the
	// constraints and the tables they depend on. A trigger may fire on UPDATE
	// OF a column, and a view reads columns and, through GROUP BY, a primary
	// key; dropped first, neither leaves a column drop relying on CASCADE.
	remainingTriggers := *diff
	remainingTriggers.TriggersRemoved = slices.DeleteFunc(slices.Clone(diff.TriggersRemoved), func(trigger difftypes.TriggerRef) bool {
		return triggerColumns.removed[triggerHostOf(trigger.TableName, trigger.TriggerName, semantics)]
	})
	result = p.removeTriggers(result, &remainingTriggers)
	result = p.removeEarlyGeneratedColumns(result, diff, earlyColumns, ahead)
	result = p.removeViewLikes(result, diff, rebuild, ahead, droppedPolicies)

	// 12. Remove table columns (must be done after removing RLS policies that depend on columns)
	result = p.removeTableColumns(result, diff, earlyColumns, ahead, droppedPolicies)
	result = schedule.createLateRebuiltViewLikes(p, result, diff, rebuild, relationPlaced, lateIndex)

	// 12.5. Remove constraints (must be done before removing tables)
	result = p.removeConstraints(result, diff, releasedConstraints, constraintsAfterColumns)
	result, err = p.addConstraintsAfterColumnRemoval(result, diff, lateConstraints, droppedAhead)
	if err != nil {
		return nil, err
	}

	result = p.removeTablesHoldingTypes(result, diff, ahead, droppedPolicies)

	// Feature operations that drop objects join the plan here: after the views
	// and materialized views that may read them are dropped, and before the
	// tables they may read.
	windows.Removal = len(result)

	// 13. Remove tables (dangerous!)
	result = p.removeTables(result, diff, ahead, droppedPolicies)

	// 13.5. Remove standalone sequences after tables that may default from them.
	result = p.removeSequences(result, diff)

	// 13. Remove functions (must be done after removing policies that might use them)
	result = p.removeFunctions(result, diff, rebuild, ahead, routinesBeforeTypes)

	// 14. Ordinarily roles leave after routines and before types. If a removed
	// domain still holds a routine, keep roles until after that routine leaves.
	postTypeRoutines := slices.ContainsFunc(diff.FunctionsRemoved, func(routine difftypes.RoutineChange) bool {
		return removedDomainCallsRoutine(diff, routine)
	}) || slices.ContainsFunc(diff.ProceduresRemoved, func(routine difftypes.RoutineChange) bool {
		return removedDomainCallsRoutine(diff, routine)
	})
	if !postTypeRoutines {
		result = p.removeRoles(result, diff)
	}

	// 15. The type phase's drops run after tables and routines that may use a
	// type. A removed domain whose CHECK or DEFAULT calls a removed routine
	// leaves here, before that routine: PostgreSQL records the dependency.
	types.Removal = featurehost.Span{Start: len(result), End: len(result)}
	result = p.removeFunctions(result, diff, rebuild, ahead, routinesAfterTypes)
	if postTypeRoutines {
		result = p.removeRoles(result, diff)
	}

	// 16. Remove enums after domains that may use them, and the old type of an
	// enum created again at step 3b.
	result = p.removeEnums(result, diff)
	addressHeldRoutines(result[enumsChanged:], diff, semantics)
	result = dropReplacedEnums(result, diff, semantics)
	result = restoreEnumAccess(result, diff, semantics)

	prerequisites.Removal = len(result)
	windows.Prerequisites = prerequisites
	windows.Types = types
	return result, nil
}

func (p *Planner) addNewRoles(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// The attributes travel WITH the change, so this renders what it was
	// handed rather than scanning the desired schema for a role of that name
	// (stokaro/ptah#2315).
	for _, role := range diff.RolesAdded {
		result = append(result, modelast.FromRole(role))
	}
	return result
}

// planRoleMemberships adds the declared memberships, changes the options of the
// ones both sides hold and removes the ones the declaration dropped, grants
// first, as [rolemembership.Plan] orders them. PostgreSQL 16 and later change an option in place with GRANT, and earlier
// lines withdraw the admin option with REVOKE ADMIN OPTION FOR.
func (p *Planner) planRoleMemberships(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if !p.capabilities().Has(capability.RoleMembership) {
		return result
	}
	return append(result, rolemembership.Plan(diff, p.capabilities(), rolemembership.RevokeOptionFor)...)
}

func (p *Planner) modifyExistingRoles(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// The role travels WITH the change (stokaro/ptah#2315). It supplies the one
	// value the change map cannot: the password a `password_update_required`
	// entry asks to be set.
	for _, roleDiff := range diff.RolesModified {
		if roleDiff.Desired.Name == "" {
			continue // The pre-change database held no role of this name.
		}
		targetRole := &roleDiff.Desired

		alterRoleNode := p.buildAlterRoleNode(roleDiff, targetRole)
		if len(alterRoleNode.Operations) > 0 {
			if p.describes() {
				alterRoleNode.SetComment(fmt.Sprintf("Modify role %s attributes", roleDiff.RoleName))
			}
			result = append(result, alterRoleNode)
		}
	}
	return result
}

// buildAlterRoleNode creates an ALTER ROLE node with operations based on role changes
func (p *Planner) buildAlterRoleNode(roleDiff difftypes.RoleDiff, targetRole *schemamodel.Role) *ast.AlterRoleNode {
	alterRoleNode := ast.NewAlterRole(roleDiff.RoleName)

	// Sorted key order keeps the ALTER ROLE operation order deterministic
	// across runs (issue #59).
	for _, changeType := range slices.Sorted(maps.Keys(roleDiff.Changes)) {
		p.addRoleOperation(alterRoleNode, changeType, roleDiff.Changes[changeType], targetRole)
	}

	return alterRoleNode
}

// addRoleOperation adds the appropriate operation to the ALTER ROLE node based on change type and value
func (p *Planner) addRoleOperation(alterRoleNode *ast.AlterRoleNode, changeType, changeValue string, targetRole *schemamodel.Role) {
	switch changeType {
	case "login":
		p.addLoginOperation(alterRoleNode, changeValue)
	case "password":
		p.addPasswordOperation(alterRoleNode, changeValue, targetRole)
	case "superuser":
		p.addSuperuserOperation(alterRoleNode, changeValue)
	case "createdb", "create_db":
		p.addCreateDBOperation(alterRoleNode, changeValue)
	case "createrole", "create_role":
		p.addCreateRoleOperation(alterRoleNode, changeValue)
	case "inherit":
		p.addInheritOperation(alterRoleNode, changeValue)
	case "bypass_rls":
		alterRoleNode.AddOperation(&ast.SetRoleAccessOperation{BypassRLS: &targetRole.BypassRLS})
	case "conn_limit":
		alterRoleNode.AddOperation(&ast.SetRoleAccessOperation{ConnectionLimit: targetRole.ConnectionLimit})
	case "valid_until":
		alterRoleNode.AddOperation(&ast.SetRoleAccessOperation{ValidUntil: targetRole.ValidUntil})
	case "replication":
		p.addReplicationOperation(alterRoleNode, changeValue)
	}
}

// addLoginOperation adds a login operation to the ALTER ROLE node
func (p *Planner) addLoginOperation(alterRoleNode *ast.AlterRoleNode, changeValue string) {
	if strings.Contains(changeValue, "-> true") {
		alterRoleNode.AddOperation(ast.NewSetLoginOperation(true))
	} else if strings.Contains(changeValue, "-> false") {
		alterRoleNode.AddOperation(ast.NewSetLoginOperation(false))
	}
}

// addSuperuserOperation adds a superuser operation to the ALTER ROLE node
func (p *Planner) addSuperuserOperation(alterRoleNode *ast.AlterRoleNode, changeValue string) {
	if strings.Contains(changeValue, "-> true") {
		alterRoleNode.AddOperation(ast.NewSetSuperuserOperation(true))
	} else if strings.Contains(changeValue, "-> false") {
		alterRoleNode.AddOperation(ast.NewSetSuperuserOperation(false))
	}
}

// addCreateDBOperation adds a createdb operation to the ALTER ROLE node
func (p *Planner) addCreateDBOperation(alterRoleNode *ast.AlterRoleNode, changeValue string) {
	if strings.Contains(changeValue, "-> true") {
		alterRoleNode.AddOperation(ast.NewSetCreateDBOperation(true))
	} else if strings.Contains(changeValue, "-> false") {
		alterRoleNode.AddOperation(ast.NewSetCreateDBOperation(false))
	}
}

// addCreateRoleOperation adds a createrole operation to the ALTER ROLE node
func (p *Planner) addCreateRoleOperation(alterRoleNode *ast.AlterRoleNode, changeValue string) {
	if strings.Contains(changeValue, "-> true") {
		alterRoleNode.AddOperation(ast.NewSetCreateRoleOperation(true))
	} else if strings.Contains(changeValue, "-> false") {
		alterRoleNode.AddOperation(ast.NewSetCreateRoleOperation(false))
	}
}

// addInheritOperation adds an inherit operation to the ALTER ROLE node
func (p *Planner) addInheritOperation(alterRoleNode *ast.AlterRoleNode, changeValue string) {
	if strings.Contains(changeValue, "-> true") {
		alterRoleNode.AddOperation(ast.NewSetInheritOperation(true))
	} else if strings.Contains(changeValue, "-> false") {
		alterRoleNode.AddOperation(ast.NewSetInheritOperation(false))
	}
}

// addReplicationOperation adds a replication operation to the ALTER ROLE node
func (p *Planner) addReplicationOperation(alterRoleNode *ast.AlterRoleNode, changeValue string) {
	if strings.Contains(changeValue, "-> true") {
		alterRoleNode.AddOperation(ast.NewSetReplicationOperation(true))
	} else if strings.Contains(changeValue, "-> false") {
		alterRoleNode.AddOperation(ast.NewSetReplicationOperation(false))
	}
}

// addPasswordOperation adds a password operation to the ALTER ROLE node
func (p *Planner) addPasswordOperation(alterRoleNode *ast.AlterRoleNode, changeValue string, targetRole *schemamodel.Role) {
	if changeValue == "password_update_required" {
		// Use the target role to get the new password
		if targetRole != nil && targetRole.Password != "" {
			alterRoleNode.AddOperation(ast.NewSetPasswordOperation(targetRole.Password))
		}
	}
}

func (p *Planner) removeRoles(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, role := range diff.RolesRemoved {
		dropRoleNode := ast.NewDropRole(role.Name).
			SetIfExists()
		if p.describes() {
			dropRoleNode.SetComment("WARNING: Ensure no other objects depend on this role")
		}
		result = append(result, dropRoleNode)
	}
	return result
}

// grantColumns is the column list of the statement for grant: its column, or
// none for a privilege on the whole object.
func grantColumns(grant difftypes.GrantRef) []string {
	if grant.Column == "" {
		return nil
	}
	return []string{grant.Column}
}

// addNewGrants grants the privileges the plan adds. A privilege on an object
// the view rebuild drops for good is left out, as it is by the revoking steps:
// the object is gone by then.
func (p *Planner) addNewGrants(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, grant := range diff.GrantsAdded {
		if rebuild.dropsForGood(grant, semantics) || modifiedRoutineDropsGrant(diff, grant, semantics) {
			continue
		}
		node := ast.NewGrantPrivilege(grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}).
			SetArguments(grant.Arguments).
			SetColumns(grantColumns(grant)).
			SetWithOption(grant.WithOption)
		result = append(result, node)
	}
	for _, grant := range diff.GrantOptionsAdded {
		if rebuild.dropsForGood(grant, semantics) || modifiedRoutineDropsGrant(diff, grant, semantics) {
			continue
		}
		node := ast.NewGrantPrivilege(grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}).
			SetArguments(grant.Arguments).
			SetColumns(grantColumns(grant)).
			SetWithOption(true)
		result = append(result, node)
	}
	return result
}

// removeGrants revokes the privileges the plan removes, other than the ones on
// an object the view rebuild drops for good, which took its privileges with
// it before this step.
func (p *Planner) removeGrants(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, grant := range diff.GrantsRemoved {
		if rebuild.dropsForGood(grant, semantics) || modifiedRoutineDropsGrant(diff, grant, semantics) ||
			rebuildReadsRemovedColumn(diff, rebuild) && rebuild.recreatesRelationGrant(grant, semantics) {
			continue
		}
		node := ast.NewRevokePrivilege(grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}).
			SetArguments(grant.Arguments).
			SetColumns(grantColumns(grant))
		result = append(result, node)
		result = restoreColumnGrants(result, diff, grant, semantics)
	}
	return result
}

func (p *Planner) revokeGrantOptions(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, grant := range diff.GrantOptionsRevoked {
		if rebuild.dropsForGood(grant, semantics) || modifiedRoutineDropsGrant(diff, grant, semantics) ||
			rebuildReadsRemovedColumn(diff, rebuild) && rebuild.recreatesRelationGrant(grant, semantics) {
			continue
		}
		node := ast.NewRevokePrivilege(grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}).
			SetArguments(grant.Arguments).
			SetColumns(grantColumns(grant)).
			SetGrantOptionFor(true)
		result = append(result, node)
	}
	return result
}

func (p *Planner) revokeLateViewGrantOptions(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, grant := range diff.GrantOptionsRevoked {
		if !rebuild.recreatesRelationGrant(grant, semantics) {
			continue
		}
		result = append(result, ast.NewRevokePrivilege(grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}).
			SetArguments(grant.Arguments).
			SetColumns(grantColumns(grant)).
			SetGrantOptionFor(true))
	}
	return result
}

func (p *Planner) refuseRebuildChanges(diff *difftypes.SchemaDiff, rebuild viewRebuild, semantics identifier.Semantics) error {
	if err := p.refuseForeignGrantRevokes(diff, rebuild); err != nil {
		return err
	}
	return p.refuseViewChanges(diff, rebuild, semantics)
}

// A PostgreSQL REVOKE can report success after removing none of another
// grantor's privileges. A plan cannot assume a role or prove which membership
// path the server will use, so it refuses that grant before any SQL is emitted.
func (p *Planner) refuseForeignGrantRevokes(diff *difftypes.SchemaDiff, rebuild viewRebuild) error {
	if p.targetDialect() != DialectName {
		return nil
	}
	for _, grant := range slices.Concat(diff.GrantsRemoved, diff.GrantOptionsRevoked) {
		semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
		if rebuild.dropsForGood(grant, semantics) || modifiedRoutineDropsGrant(diff, grant, semantics) {
			continue
		}
		if grant.GrantedBy == "" || diff.ConnectedRole == "" || grant.GrantedBy == diff.ConnectedRole {
			continue
		}
		if diff.ConnectedRoleSuperuser && grant.ObjectOwner != "" && grant.GrantedBy == grant.ObjectOwner {
			continue
		}
		return fmt.Errorf("%w: cannot revoke %s on %s %s from %s: grantor %q differs from connected role %q; connect as the grantor before planning",
			ptaherr.ErrUnsupportedFeature, grant.Privilege, grant.ObjectType, grant.ObjectName, grant.Role,
			grant.GrantedBy, diff.ConnectedRole)
	}
	return nil
}

// modifiedFunctionNodes is the statements that replace one routine: CREATE OR
// REPLACE, or a drop and a create where the server refuses the replacement.
func (p *Planner) modifiedFunctionNodes(fnDiff difftypes.FunctionDiff, diff *difftypes.SchemaDiff) []ast.Node {
	target := fnDiff.Desired
	var result []ast.Node
	if replacementIsRefused(fnDiff) {
		// Not IF EXISTS: the routine was just read from the database, so a
		// drop that matches nothing means the signature is wrong, and
		// saying so here is clearer than the 42P13 the create would answer.
		// Not CASCADE either: a view, policy or trigger that uses the
		// routine makes the server refuse the drop, which stops the plan
		// rather than removing an object nobody asked to remove.
		drop := ast.NewDropFunction(target.Name).
			SetKind(target.Kind)
		if p.describes() {
			drop.SetComment(fmt.Sprintf("Drop function %s to recreate it: its %s changed",
				target.Name, refusedReplacementChanges(fnDiff)))
		}
		// An empty list is still a list: the routine that takes no
		// arguments is dropped as `f()`, and only a change that recorded
		// no identity at all leaves the statement naming the routine.
		if fnDiff.CurrentSignature != nil {
			drop.SetParameters(*fnDiff.CurrentSignature)
		}
		result = append(result, drop)
	}

	// The note is a statement of its own: the create node's comment is the
	// routine's, which the renderer writes with COMMENT ON.
	result = append(result, ast.NewDescriptiveComment(fmt.Sprintf("Modify function %s: %s",
		target.Name, summarizeFunctionChanges(fnDiff))))
	// A replacement even after the drop above: the plan still rewrites a
	// routine that exists, and the drop took its grants with it. Only an added
	// routine is a plain CREATE.
	created := modelast.FromFunctionFor(target, p.targetDialect()).SetReplace()
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	if !replacementIsRefused(fnDiff) || fnDiff.CurrentSignature == nil {
		return append(result, created)
	}
	// The drop took the routine's owner with it, and the owner decides whose
	// rights the body runs with.
	nodes, restored := createdRoutine(diff, created, *fnDiff.CurrentSignature, semantics)
	nodes = append(nodes, changedRoutineGrants(fnDiff, diff, semantics)...)
	return append(result, ownerLast(diff, nodes, restored, semantics)...)
}

// replacementIsRefused reports whether PostgreSQL refuses this modification
// through CREATE OR REPLACE, so the routine has to be dropped before the new
// definition is created.
//
// Two changes are refused, and the second is refused silently, which is worse.
//
//   - A return type. The server answers `cannot change return type of existing
//     function` (SQLSTATE 42P13), so a plan made of the replacement alone could
//     be applied in neither direction (stokaro/ptah#3288).
//   - The parameter list. Renaming one is refused outright with
//     `cannot change name of input parameter "n"` (42P13). Changing one's type
//     is ACCEPTED and creates a second overload, so the database ends with both
//     `scalar(integer)` and `scalar(bigint)` where the author declared one
//     routine, and the next comparison finds a routine nobody wrote
//     (stokaro/ptah#3327). Both were measured on PostgreSQL 18.
//
// Dropping by the signature the database holds now is what makes the second
// case right: the drop names the old parameter list and the create names the
// new one, so exactly one routine survives.
//
// The rule is keyed on the change rather than applied to every modification,
// because a drop is not free: it fails on any routine a view, policy or trigger
// uses, where a replacement keeps those objects in place.
func replacementIsRefused(fnDiff difftypes.FunctionDiff) bool {
	return refusedReplacementChanges(fnDiff) != ""
}

// refusedReplacementChanges names the changes [replacementIsRefused] drops the
// routine for, as the drop's comment says them, or answers empty for none. A
// fixed reason would name a return type for a routine whose parameters
// changed, and send a reader looking for a change nobody made
// (stokaro/ptah#3673).
func refusedReplacementChanges(fnDiff difftypes.FunctionDiff) string {
	var changed []string
	for _, change := range []struct{ key, words string }{
		{key: "returns", words: "return type"},
		{key: "parameters", words: "parameters"},
	} {
		if _, found := fnDiff.Changes[change.key]; found {
			changed = append(changed, change.words)
		}
	}
	return strings.Join(changed, " and ")
}

// summarizeFunctionChanges produces a deterministic one-line summary of the
// changed attributes for use as a SQL comment.
func summarizeFunctionChanges(fnDiff difftypes.FunctionDiff) string {
	return strings.Join(slices.Sorted(maps.Keys(fnDiff.Changes)), ", ")
}

// routineRemovals prefers the list that carries signatures, falling back to the
// bare names for a diff built by a producer that fills only those.
//
// The fallback is not a formality: a SchemaDiff can be decoded from JSON
// written before the richer list existed, and a bare name still drops a routine
// correctly on every schema that does not overload it.

// removeFunctions drops the routines the declaration no longer holds, other
// than the ones dropped already: ahead of the relation they name, or by a view
// rebuild.
type routineRemovalPhase uint8

const (
	routinesBeforeTypes routineRemovalPhase = iota
	routinesAfterTypes
)

func (p *Planner) removeFunctions(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild, ahead routinesAhead, phase routineRemovalPhase) []ast.Node {
	groups := slices.DeleteFunc(slices.Clone(ahead.rest), func(group removedRoutineGroup) bool {
		return group.afterTypes != (phase == routinesAfterTypes)
	})
	return p.appendRoutineDrops(result, groups)
}

// appendRoutineDrops appends one statement for each group.
func (p *Planner) appendRoutineDrops(result []ast.Node, groups []removedRoutineGroup) []ast.Node {
	for _, group := range groups {
		node := p.dropRoutineNode(group.routines[0], group.kind)
		for _, other := range group.routines[1:] {
			node.Others = append(node.Others, ast.DropFunctionTarget{Name: other.Name, Parameters: other.Signature})
		}
		result = append(result, node)
	}
	return result
}

// dropRoutineNode is the statement that drops a removed routine of kind, a
// function or a procedure; the list the removal came from says which.
func (p *Planner) dropRoutineNode(routine difftypes.RoutineChange, kind string) *ast.DropFunctionNode {
	// The signature is what makes the statement addressable. A name alone is
	// refused with `function name "f" is not unique` on any schema that
	// overloads, and IF EXISTS does not help because the refusal is about
	// ambiguity rather than existence (stokaro/ptah#2296).
	node := ast.NewDropFunction(routine.Name).SetIfExists()
	if kind == schemamodel.FunctionKindProcedure {
		// A procedure is dropped with its own verb. PostgreSQL answers
		// `DROP FUNCTION` aimed at one with `could not find a function named
		// ...`, so the kind the comparator kept is what makes the statement
		// run (stokaro/ptah#1722).
		node = node.SetKind(schemamodel.FunctionKindProcedure)
		if p.describes() {
			node.SetComment("WARNING: Ensure no other objects depend on this procedure")
		}
	} else if p.describes() {
		node.SetComment("WARNING: Ensure no other objects depend on this function")
	}
	// An empty list addresses the overload that takes no arguments, so it is
	// carried like any other; only a removal that recorded no identity leaves
	// the statement naming the routine.
	if routine.Signature != nil {
		node = node.SetParameters(*routine.Signature)
	}
	return node
}

// addNewSequences emits CREATE SEQUENCE for newly added sequences. The OWNED BY
// association is deliberately omitted here and emitted later by
// addSequenceOwnership, because a sequence referenced by a column DEFAULT must
// be created before its table while OWNED BY requires the table to already
// exist.
func (p *Planner) addNewSequences(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// No lookup: the change carries the sequence (stokaro/ptah#2315).
	for _, sequence := range diff.SequencesAdded {
		sequenceNode := modelast.FromSequence(sequence)
		sequenceNode.OwnedBy = ""
		result = append(result, sequenceNode)
	}
	return result
}

// addSequenceOwnership emits ALTER SEQUENCE ... OWNED BY for newly added
// sequences that declare an owner, after their owning tables exist.
func (p *Planner) addSequenceOwnership(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, sequence := range diff.SequencesAdded {
		if sequence.OwnedBy == "" {
			continue
		}
		node := ast.NewAlterSequence(sequence.Name).SetOwnedBy(sequence.OwnedBy)
		if sequence.Schema != "" {
			node.SetSchema(sequence.Schema)
		}
		result = append(result, node)
	}
	return result
}

// modifyExistingSequences emits ALTER SEQUENCE for sequences whose options
// changed. Only the changed options (per the diff) are emitted.
func (p *Planner) modifyExistingSequences(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// The sequence travels WITH the change; the change map names the options
	// that moved and this carries their values (stokaro/ptah#2315).
	for _, sequenceDiff := range diff.SequencesModified {
		sequence := sequenceDiff.Desired
		if sequence.Name == "" {
			continue
		}
		node := alterSequenceFromDiff(sequence, sequenceDiff.Changes)
		if p.describes() {
			node.SetComment(fmt.Sprintf("Modify sequence %s: %s", sequenceDiff.SequenceName, summarizeSequenceChanges(sequenceDiff)))
		}
		result = append(result, node)
	}
	return result
}

// alterSequenceFromDiff builds an ALTER SEQUENCE node carrying only the options
// that the diff reports as changed, sourced from the target definition.
func alterSequenceFromDiff(target schemamodel.Sequence, changes map[string]string) *ast.AlterSequenceNode {
	node := ast.NewAlterSequence(target.Name)
	if target.Schema != "" {
		node.SetSchema(target.Schema)
	}
	if _, ok := changes["as"]; ok && target.AsType != "" {
		node.SetAs(target.AsType)
	}
	if _, ok := changes["start"]; ok && target.Start != nil {
		node.SetStart(*target.Start)
	}
	if _, ok := changes["increment"]; ok && target.Increment != nil {
		node.SetIncrement(*target.Increment)
	}
	if _, ok := changes["minvalue"]; ok && target.MinValue != nil {
		node.SetMinValue(*target.MinValue)
	}
	if _, ok := changes["maxvalue"]; ok && target.MaxValue != nil {
		node.SetMaxValue(*target.MaxValue)
	}
	if _, ok := changes["cache"]; ok && target.Cache != nil {
		node.SetCache(*target.Cache)
		node.SetCachePerSession(target.CachePerSession)
	}
	if _, ok := changes["cycle"]; ok {
		node.SetCycle(target.Cycle)
	}
	if _, ok := changes["owned_by"]; ok {
		node.SetOwnedBy(cmp.Or(target.OwnedBy, "NONE"))
	}
	return node
}

// summarizeSequenceChanges produces a deterministic one-line summary of the
// changed options for use as a SQL comment.
func summarizeSequenceChanges(sequenceDiff difftypes.SequenceDiff) string {
	return strings.Join(slices.Sorted(maps.Keys(sequenceDiff.Changes)), ", ")
}

// releaseRemovedSequenceOwners detaches each sequence the plan removes from the
// column that owns it, on CockroachDB. There ALTER COLUMN DROP DEFAULT on a column
// that owns the sequence its default draws from stops at an internal error,
// `relation "s": depended-on-by relation "t" has no reference to this sequence in
// column "n"` (SQLSTATE XX000), and it runs without one once the sequence has no
// owner, measured on v26.3.2. PostgreSQL takes the default away either way.
func (p *Planner) releaseRemovedSequenceOwners(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if p.targetDialect() != platform.CockroachDB {
		return result
	}
	for _, sequence := range diff.SequencesRemoved {
		if sequence.OwnedBy == "" {
			continue
		}
		node := ast.NewAlterSequence(sequence.Name).SetOwnedBy("NONE")
		if sequence.Schema != "" {
			node.SetSchema(sequence.Schema)
		}
		result = append(result, node)
	}
	return result
}

// releaseKeptSequenceOwners is [Planner.releaseRemovedSequenceOwners] for a
// sequence the plan keeps: CockroachDB answers a change of the default the same
// way, measured on v26.3.5 for DROP DEFAULT and for SET DEFAULT to another
// sequence. [Planner.restoreKeptSequenceOwners] gives the sequence its owner back.
func (p *Planner) releaseKeptSequenceOwners(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	return p.alterKeptSequenceOwners(result, diff, func(difftypes.TableDiff, difftypes.ColumnDiff) string { return "NONE" })
}

// restoreKeptSequenceOwners gives each sequence
// [Planner.releaseKeptSequenceOwners] detached its owner back, ahead of the option
// changes that may move the sequence to another owner. The owner is written as
// [tableref.Column] writes a column reference, so the renderer reads a column name
// holding a dot as one name: joined with a bare dot, `owners.co.de` renders as
// `OWNED BY "owners"."co"."de"`.
func (p *Planner) restoreKeptSequenceOwners(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	return p.alterKeptSequenceOwners(result, diff, func(table difftypes.TableDiff, column difftypes.ColumnDiff) string {
		// The table name is a qualified name the diff carries, which parses.
		ref, _ := tableref.Parse(table.TableName)
		return tableref.Column(ref.Schema, ref.Name, column.ColumnName)
	})
}

// alterKeptSequenceOwners writes one ALTER SEQUENCE ... OWNED BY for each column
// change that marks a kept sequence, on CockroachDB; see
// [difftypes.ColumnDiff.OwnedDefaultSequence].
func (p *Planner) alterKeptSequenceOwners(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	owner func(difftypes.TableDiff, difftypes.ColumnDiff) string,
) []ast.Node {
	if p.targetDialect() != platform.CockroachDB {
		return result
	}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if column.OwnedDefaultSequence == "" {
				continue
			}
			schema, name := splitQualifiedSequenceName(column.OwnedDefaultSequence)
			node := ast.NewAlterSequence(name).SetOwnedBy(owner(table, column))
			if schema != "" {
				node.SetSchema(schema)
			}
			result = append(result, node)
		}
	}
	return result
}

// removeSequences emits DROP SEQUENCE for sequences no longer present in the
// target schema. It runs after table removal so a table that draws a column
// default from the sequence is gone first.
func (p *Planner) removeSequences(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	defaultSchema := diff.EffectiveIdentifierSemantics(p.targetDialect()).DefaultSchema
	gone := make(map[string]bool)
	for _, tableDiff := range diff.TablesModified {
		for _, colDiff := range tableDiff.ColumnsModified {
			gone[sequenceGivingWayToIdentity(tableDiff.TableName, colDiff, diff.SequencesRemoved, defaultSchema)] = true
		}
	}
	for _, sequence := range diff.SequencesRemoved {
		if gone[sequence.QualifiedName()] {
			continue
		}
		schemaName, sequenceName := splitQualifiedSequenceName(sequence.QualifiedName())
		dropSequence := ast.NewDropSequence(sequenceName).
			SetIfExists()
		if p.describes() {
			dropSequence.SetComment("WARNING: Ensure no column default still draws from this sequence")
		}
		if schemaName != "" {
			dropSequence.SetSchema(schemaName)
		}
		result = append(result, dropSequence)
	}
	return result
}

// splitQualifiedSequenceName splits a "schema.name" qualified sequence name into
// its parts. An unqualified name yields an empty schema.
func splitQualifiedSequenceName(name string) (schema, sequence string) {
	ref, ok := tableref.Parse(name)
	if !ok {
		return "", name
	}
	return ref.Schema, ref.Name
}

// addNewViewLikeObjects creates the views and materialized views the plan
// adds, with the routines placed among them. An added object that reads one a
// view rebuild takes out, and a routine that names one, waits for the rebuild
// to put it back; see [Planner.createRebuiltViewLikes].
//
// One the read reported is a view the forward change removed and this plan, a
// rollback, creates again, so it gets back its owner and what it held.
func (p *Planner) addNewViewLikeObjects(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	routines relationRoutines,
	rebuild viewRebuild,
) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	deferred := make(viewLikeSet)
	for _, object := range append(slices.Clone(rebuild.deferred), deferredRoutines(rebuild, routines)...) {
		deferred[viewLikeKey(object)] = true
	}
	var objects []deporder.ViewLike
	for _, routine := range routines.viewLikes() {
		if !deferred.has(routine) {
			objects = append(objects, routine)
		}
	}
	routineNodes := routines.nodes
	var last []ast.Node
	for _, view := range diff.ViewsAdded {
		// The body travels WITH the change, so the dependency order this
		// computes does not depend on finding the view again.
		if object := (deporder.ViewLike{Name: view.Name, Body: view.Body}); !deferred.has(object) {
			objects = append(objects, object)
		}
	}
	for _, view := range diff.MaterializedViewsAdded {
		// The body travels WITH the change, so the dependency order this
		// computes does not depend on finding the view again.
		if object := (deporder.ViewLike{Name: view.Name, Body: view.Body, Materialized: true}); !deferred.has(object) {
			objects = append(objects, object)
		}
	}

	// The dialect is what lets a body reference resolve through PostgreSQL's
	// quoting rules. Without it a view referenced by its quoted qualified
	// spelling -- `"analytics"."base"` -- matches no declaration, gains no
	// dependency edge, and is created AFTER the view that reads it, so the plan
	// renders cleanly and fails when it runs.
	ordered := deporder.ViewLikesForCreateIn(objects, p.targetDialect(), semantics)
	for at, object := range ordered {
		if object.Routine {
			// Every overload of the name and its replacement statements, once.
			result = append(result, routineNodes[object.Name]...)
			delete(routineNodes, object.Name)
			continue
		}
		if node := p.viewLikeCreate(diff, object, semantics); node != nil {
			created := returnedView(diff, object, node, ordered[at+1:], semantics)
			result, last = append(result, created.now...), append(last, created.last...)
		}
	}
	return append(result, last...)
}

// modifyExistingViews re-renders each modified view, choosing between
// CREATE OR REPLACE VIEW and DROP + CREATE per view.
//
// Both statements cost something, and the two costs land in different places.
// PostgreSQL accepts CREATE OR REPLACE VIEW only for appending trailing columns;
// dropping, renaming or retyping a projected column is refused at execution
// time, so the replace can render perfectly and fail when it runs. The drop
// applies once everything that depends on the view is dropped before it, and
// each of those has to be created again, with its privileges; the replace
// disturbs none of them.
//
// So the choice is made per view from what viewReplaceLegality can prove, and
// the undecidable case is resolved by the direction being planned:
//
//	appends columns    replace, both directions -- PostgreSQL accepts it
//	moves columns      drop and recreate, both directions -- the replace would
//	                   be refused, and rendering a statement we know the engine
//	                   rejects helps nobody
//	undecidable        replace going forward, drop on a rollback. Forward, a
//	                   body this parser cannot read is usually a predicate-only
//	                   edit to a WITH / star / set-operation view, where the
//	                   column list never moves and the replace is accepted; if
//	                   it is not, PostgreSQL says so and the migration stops
//	                   with nothing destroyed. A rollback cannot afford that
//	                   answer -- it runs while an operator is undoing a
//	                   migration, and a rollback that fails is discovered during
//	                   the incident it was meant to end -- so it takes the
//	                   statement that always applies.
//
// Whatever the drop path takes with it comes back: every declared view and
// materialized view that reads a dropped view, transitively, the routines that
// use its row type, and the indexes, triggers and privileges on them. Without
// that the plan silently left the database short of the schema it was
// generated from, and re-planning did not converge (issue #1287). What CASCADE
// removes in the annotated style and nothing can rebuild is anything Ptah does
// not declare -- a hand-made view, a rule -- which is why the drop is taken only
// where it buys something.
//
// A view on the drop path is rebuilt, with everything that depends on it; see
// [viewRebuild]. This step replaces the views on the replace path that the
// rebuild neither owns nor replaced before its drops, in creation order, and
// then changes the options of the views and materialized views whose options
// are all that changes; see [Planner.alterViewOptions].
func (p *Planner) modifyExistingViews(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	owned, replaced := rebuild.owns(), rebuild.replaces()
	for _, object := range deporder.ViewLikesForCreateIn(modifiedViewPaths(diff).replaced, p.targetDialect(), semantics) {
		if !owned.has(object) && !replaced.has(object) {
			result = appendNode(result, p.viewReplace(diff, object, semantics))
		}
	}
	result = p.alterViewOptions(result, diff, rebuild)
	return alterViewOwners(result, diff, rebuild)
}

// alterViewOwners gives each view and materialized view whose declared owner
// the database does not report to that owner, in place: ALTER [MATERIALIZED]
// VIEW ... OWNER TO. The object keeps its definition, its rows, what depends on
// it and the privileges granted on it. It runs after every view is created or
// replaced and before any privilege is granted, so a grant the plan makes on
// the view is made to the view the declared role owns.
//
// An object the rebuild drops or replaces is left out: its CREATE, or its
// CREATE OR REPLACE VIEW, gives it to the declared owner.
func alterViewOwners(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	owned, replaced := rebuild.owns(), rebuild.replaces()
	alter := func(kind objectowner.Kind, name, owner string, materialized bool) {
		object := deporder.ViewLike{Name: name, Materialized: materialized}
		if owned.has(object) || replaced.has(object) {
			return
		}
		result = append(result, ast.NewAlterOwner(string(kind), name, owner))
	}
	for _, viewDiff := range diff.ViewsModified {
		if viewDiff.Desired.Name != "" && viewDiff.ChangesOwner() && viewDiff.Desired.Owner != "" && viewDiff.KeepsDefinition() {
			alter(objectowner.View, viewDiff.Desired.Name, viewDiff.Desired.Owner, false)
		}
	}
	for _, viewDiff := range diff.MaterializedViewsModified {
		if viewDiff.Desired.Name != "" && viewDiff.ChangesOwner() && viewDiff.Desired.Owner != "" && !viewDiff.Replaces() {
			alter(objectowner.MaterializedView, viewDiff.Desired.Name, viewDiff.Desired.Owner, true)
		}
	}
	return result
}

// alterViewOptions changes in place the options of each view whose options are
// all its change changes, and of each materialized view whose change keeps it:
// ALTER [MATERIALIZED] VIEW ... SET for each option declared and not held as
// declared, and RESET for each option held and not declared. The view keeps
// its definition, what depends on it and its privileges, and a materialized
// view keeps its rows. A security option held on reaches the RESET only in a
// rollback; see [refuseLostViewSecurity].
//
// An object the rebuild drops or replaces is left out: its CREATE or CREATE OR
// REPLACE VIEW states the declared options, which sets them and clears the
// others.
func (p *Planner) alterViewOptions(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	owned, replaced := rebuild.owns(), rebuild.replaces()
	alter := func(name string, materialized bool, previous, declared []string) {
		object := deporder.ViewLike{Name: name, Materialized: materialized}
		if owned.has(object) || replaced.has(object) {
			return
		}
		set, reset := viewoptions.Changes(previous, declared)
		result = append(result, ast.NewAlterViewOptions(name, materialized).SetOptions(set).ResetOptions(reset))
	}
	for _, viewDiff := range diff.ViewsModified {
		if viewDiff.Desired.Name != "" && viewDiff.OptionsOnly() {
			alter(viewDiff.Desired.Name, false, viewDiff.PreviousOptions, viewDiff.Desired.Options)
		}
	}
	for _, viewDiff := range diff.MaterializedViewsModified {
		if viewDiff.Desired.Name != "" && viewDiff.ChangesOptions() && !viewDiff.Replaces() {
			alter(viewDiff.Desired.Name, true, viewDiff.PreviousOptions, viewDiff.Desired.Options)
		}
	}
	return result
}

// viewPaths is the split [Planner.modifyExistingViews] makes of the modified
// views: the ones the rebuild drops and creates again, and the ones this step
// replaces in place. A view whose options are all that changes is on neither
// path; [Planner.alterViewOptions] changes it.
type viewPaths struct {
	dropped  []deporder.ViewLike
	replaced []deporder.ViewLike
}

func modifiedViewPaths(diff *difftypes.SchemaDiff) viewPaths {
	var paths viewPaths
	for _, viewDiff := range diff.ViewsModified {
		// The view this change leaves behind travels WITH it, in the direction
		// being planned (stokaro/ptah#2315).
		view := &viewDiff.Desired
		if view.Name == "" || viewDiff.KeepsDefinition() {
			continue
		}
		object := deporder.ViewLike{Name: view.Name, Body: view.Body}
		if viewReplaceKeepsDependents(diff, viewDiff, view.Body) {
			paths.replaced = append(paths.replaced, object)
			continue
		}
		paths.dropped = append(paths.dropped, object)
	}
	return paths
}

// viewReplaceKeepsDependents decides whether one modified view keeps the
// in-place replace, which is the statement that leaves dependents and grants
// alone. The table in modifyExistingViews explains the three answers.
func viewReplaceKeepsDependents(diff *difftypes.SchemaDiff, viewDiff difftypes.ViewDiff, targetBody string) bool {
	if viewStarReadsRemovedColumn(diff, targetBody) {
		return false
	}
	switch viewReplaceLegality(viewDiff.PreviousBody, targetBody) {
	case viewReplaceAppendsColumns:
		return true
	case viewReplaceMovesColumns:
		return false
	default:
		return !viewDiff.Rollback
	}
}

// PostgreSQL expands a bare SELECT * when it creates a view. A later DROP
// COLUMN still sees the captured column, even when the declaration's same
// SELECT * would now produce fewer columns. Rebuild the view around the drop.
func viewStarReadsRemovedColumn(diff *difftypes.SchemaDiff, body string) bool {
	projection, _, ok := viewProjectionText(body)
	if !ok || strings.TrimSpace(projection) != "*" {
		return false
	}
	for _, table := range diff.TablesModified {
		if len(table.ColumnsRemoved) > 0 && deporder.ReferencesRelation(body, table.TableName, rebuildSemantics(diff)) {
			return true
		}
	}
	return false
}

// A rebuilt view with a star projection must be created after the removed
// columns leave. PostgreSQL expands the projection at CREATE VIEW time.
func rebuildReadsRemovedColumn(diff *difftypes.SchemaDiff, rebuild viewRebuild) bool {
	return slices.ContainsFunc(rebuild.recreate, func(object deporder.ViewLike) bool {
		return !object.Materialized && viewStarReadsRemovedColumn(diff, object.Body)
	})
}

func (p *Planner) lateViewIndexFilter(diff *difftypes.SchemaDiff, rebuild viewRebuild, late bool) func(difftypes.IndexRef) bool {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	return func(ref difftypes.IndexRef) bool {
		return late && rebuild.lateMaterializedRelation(ref.TableName, semantics)
	}
}

// viewRebuildSchedule keeps the placement decision for operations that must
// follow a rebuilt view. Their steps are interleaved with unrelated work.
type viewRebuildSchedule struct {
	late bool
}

func (s viewRebuildSchedule) createEarlyRebuiltViewLikes(
	p *Planner, result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild, routines relationRoutines,
) []ast.Node {
	if s.late {
		return result
	}
	result = p.createRebuiltViewLikes(result, diff, rebuild, routines)
	result = p.addNewTriggers(result, diff)
	return p.modifyExistingTriggers(result, diff)
}

func (s viewRebuildSchedule) changeEarlyObjectComments(p *Planner, result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if s.late {
		return result
	}
	return p.changeObjectComments(result, diff)
}

func (s viewRebuildSchedule) addEarlyGrants(p *Planner, result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild) []ast.Node {
	if s.late {
		return result
	}
	return p.addNewGrants(result, diff, rebuild)
}

func (s viewRebuildSchedule) changeEarlyIndexComments(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if s.late {
		return result
	}
	return changeIndexComments(result, diff)
}

// createLateRebuiltViewLikes restores objects held back until a removed
// column leaves. Their indexes, triggers, comments and grants need the same
// late placement because the target relation did not exist earlier.
func (s viewRebuildSchedule) createLateRebuiltViewLikes(
	p *Planner, result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild, routines relationRoutines,
	lateIndex func(difftypes.IndexRef) bool,
) []ast.Node {
	if !s.late {
		return result
	}
	result = p.createRebuiltViewLikes(result, diff, rebuild, routines)
	result = p.addNewIndexes(result, diff, lateIndex)
	result = changeIndexComments(result, diff)
	result = p.addNewTriggers(result, diff)
	result = p.modifyExistingTriggers(result, diff)
	result = p.changeObjectComments(result, diff)
	result = p.addNewGrants(result, diff, rebuild)
	return p.revokeLateViewGrantOptions(result, diff, rebuild)
}

// removedViewOrder is the views and materialized views the declaration no
// longer holds, in the order they are dropped: each after every removed one that
// reads it, or that calls a routine depending on it. One the view rebuild drops
// is left out.
func (p *Planner) removedViewOrder(diff *difftypes.SchemaDiff, rebuild viewRebuild, ahead routinesAhead) []deporder.ViewLike {
	owned := rebuild.owns()
	removed := make([]deporder.ViewLike, 0, len(diff.ViewsRemoved)+len(diff.MaterializedViewsRemoved))
	for _, object := range removedViewLikes(diff) {
		if !owned.has(object) {
			object.DependsOn = ahead.viewsAfter[object.Name]
			removed = append(removed, object)
		}
	}
	return deporder.ViewLikesForDropIn(removed, p.targetDialect(), diff.EffectiveIdentifierSemantics(p.targetDialect()))
}

// removeViewLikes drops the views and materialized views of
// [Planner.removedViewOrder], so no drop relies on CASCADE to take another
// removed object. A drop relies on CASCADE when a policy of a removed table
// reads the object and still exists.
func (p *Planner) removeViewLikes(result []ast.Node, diff *difftypes.SchemaDiff, rebuild viewRebuild, ahead routinesAhead, droppedPolicies map[objectidentity.Key]bool) []ast.Node {
	for _, object := range p.removedViewOrder(diff, rebuild, ahead) {
		result = p.appendRoutineDrops(result, ahead.of(object.Name))
		result = append(result, p.dropViewLikeNode(object, p.cascades(removedTableReadsExcept(diff, object.Name, nil, droppedPolicies))))
	}
	return result
}

// dropViewNode is the statement that drops the view name, with CASCADE where
// cascade asks for it.
func (p *Planner) dropViewNode(name string, cascade bool) *ast.DropViewNode {
	drop := ast.NewDropView(name).SetIfExists()
	drop.Cascade = cascade
	return drop
}

// dropMaterializedViewNode is the statement that drops the materialized view
// name, with CASCADE where cascade asks for it. No target without CASCADE has
// materialized views.
func dropMaterializedViewNode(name string, cascade bool) *ast.DropMaterializedViewNode {
	drop := ast.NewDropMaterializedView(name).SetIfExists()
	drop.Cascade = cascade
	return drop
}

func (p *Planner) addNewTriggers(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	// The definition travels WITH the entry (stokaro/ptah#2315). An entry
	// carrying none names a trigger nothing can render, so it plans nothing.
	for _, triggerRef := range diff.TriggersAdded {
		if triggerRef.Desired.Name != "" {
			result = append(result, modelast.FromTrigger(triggerRef.Desired))
		}
	}
	return result
}

func (p *Planner) modifyExistingTriggers(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, triggerDiff := range diff.TriggersModified {
		if triggerDiff.Desired.Name == "" {
			continue
		}
		node := modelast.FromTrigger(triggerDiff.Desired)
		// Restating the trigger would also restate its condition, even
		// when the read could not report it. Keep status changes distinct
		// so the renderer can refuse them without emitting a replacement.
		if triggerDiff.StatusOnly() {
			result = append(result, node.SetStatusOnly())
			continue
		}
		result = append(result, node.SetReplace())
	}
	return result
}

func (p *Planner) removeTriggers(result []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	for _, triggerRef := range diff.TriggersRemoved {
		// Nothing depends on a trigger, so the drop never relies on CASCADE.
		drop := ast.NewDropTrigger(triggerRef.TriggerName, triggerRef.TableName).SetIfExists()
		if p.cascades(false) {
			drop.SetCascade()
		}
		if triggerRef.ExecuteFunction != "" {
			// The function is declared on its own; dropping it here would take
			// it from every other trigger that runs it (stokaro/ptah#3722).
			result = append(result, drop.SetExternalFunction())
			continue
		}
		functionName := triggerRef.GeneratedFunction
		if functionName == "" {
			functionName = schemamodel.Trigger{Name: triggerRef.TriggerName, Table: triggerRef.TableName}.FunctionName()
		}
		result = append(result, drop.SetFunctionName(functionName))
	}
	return result
}

// constraintsAroundColumnRemoval leaves a replacement primary key until its old
// column has been dropped. PostgreSQL removes the old key with that column, and
// refuses a second primary key while the column is still present. Foreign keys
// wait with the replacement because they may reference it.
func (p *Planner) constraintsAroundColumnRemoval(diff *difftypes.SchemaDiff, semantics identifier.Semantics) (early, late *difftypes.SchemaDiff) {
	if p.targetDialect() != platform.Postgres {
		return diff, nil
	}
	removedKeyColumns := make(map[string]struct{})
	for _, table := range diff.TablesModified {
		if slices.ContainsFunc(table.ColumnsRemoved, func(column schemamodel.Field) bool { return column.Primary }) {
			removedKeyColumns[semantics.QualifiedTableIdentityKey(table.TableName)] = struct{}{}
		}
	}
	for _, removal := range diff.ConstraintsRemoved {
		if strings.EqualFold(removal.Type, "PRIMARY KEY") {
			delete(removedKeyColumns, semantics.QualifiedTableIdentityKey(removal.TableName))
		}
	}
	deferred := make(map[string]struct{})
	for _, addition := range diff.ConstraintsAdded {
		if !strings.EqualFold(addition.Type, "PRIMARY KEY") {
			continue
		}
		table := semantics.QualifiedTableIdentityKey(addition.TableName)
		if _, found := removedKeyColumns[table]; found {
			deferred[table] = struct{}{}
		}
	}
	if len(deferred) == 0 {
		return diff, nil
	}
	earlyDiff, lateDiff := *diff, *diff
	earlyDiff.ConstraintsAdded = nil
	lateDiff.ConstraintsAdded = nil
	for _, addition := range diff.ConstraintsAdded {
		table := semantics.QualifiedTableIdentityKey(addition.TableName)
		_, movesKey := deferred[table]
		if strings.EqualFold(addition.Type, "FOREIGN KEY") ||
			(strings.EqualFold(addition.Type, "PRIMARY KEY") && movesKey) {
			lateDiff.ConstraintsAdded = append(lateDiff.ConstraintsAdded, addition)
		} else {
			earlyDiff.ConstraintsAdded = append(earlyDiff.ConstraintsAdded, addition)
		}
	}
	return &earlyDiff, &lateDiff
}

func (p *Planner) addConstraintsAfterColumnRemoval(result []ast.Node, diff, late *difftypes.SchemaDiff, droppedAhead map[constraintHostKey]struct{}) ([]ast.Node, error) {
	if late == nil {
		return result, nil
	}
	// Dropping an old primary-key column releases its key. Restore the new key
	// only after that drop, then add foreign keys that may reference it.
	result, err := p.addNewConstraints(result, late, droppedAhead)
	if err != nil {
		return nil, err
	}
	result = p.addForeignKeyConstraintsForModifiedTables(result, diff)
	result = p.addForeignKeyConstraintsForNewTables(result, diff)
	return result, nil
}

// addNewConstraints adds new table-level constraints via ALTER TABLE statements.
//
// This method processes constraints defined through Go struct annotations and creates
// appropriate ALTER TABLE ADD CONSTRAINT statements. It handles different constraint
// types including EXCLUDE, CHECK, UNIQUE, PRIMARY KEY, and FOREIGN KEY constraints.
//
// # Constraint Processing Order
//
// Referenced keys are added before foreign keys. Removed foreign keys have
// already been released before any key or column replacement. This method
// assumes that all referenced tables and columns already exist.
//
// # Supported Constraint Types
//
//   - EXCLUDE: PostgreSQL EXCLUDE constraints for preventing conflicts
//   - CHECK: Table-level CHECK constraints for data validation
//   - UNIQUE: Table-level UNIQUE constraints spanning multiple columns
//   - PRIMARY KEY: Composite primary key constraints
//   - FOREIGN KEY: Table-level foreign key constraints
//
// # Example Generated SQL
//
//	ALTER TABLE bookings ADD CONSTRAINT no_overlapping_bookings
//	  EXCLUDE USING gist (room_id WITH =, during WITH &&);
//
//	ALTER TABLE products ADD CONSTRAINT positive_price
//	  CHECK (price > 0);
func (p *Planner) addNewConstraints(result []ast.Node, diff *difftypes.SchemaDiff, released map[constraintHostKey]struct{}) ([]ast.Node, error) {
	state := newConstraintPlanState(diff, diff.EffectiveIdentifierSemantics(p.targetDialect()))
	maps.Copy(state.droppedForModify, released)

	result = p.addPrimaryKeyConstraintsWithTables(result, diff.ConstraintsAdded, state)
	result = p.addCheckAndUniqueConstraintsWithTables(
		result,
		diff.ConstraintsAdded,
		state,
		diff.IndexRemovalsRebuiltAsUniqueConstraints(),
	)
	result, err := p.addNamedConstraintsByKind(result, diff, state, nonForeignKeyConstraints)
	if err != nil {
		return nil, err
	}
	result = p.addForeignKeyConstraintsWithTables(result, diff.ConstraintsAdded, state)
	result, err = p.addNamedConstraintsByKind(result, diff, state, foreignKeyConstraints)
	if err != nil {
		return nil, err
	}
	return result, nil
}

type constraintKindFilter int

const (
	nonForeignKeyConstraints constraintKindFilter = iota
	foreignKeyConstraints
)

type constraintPlanState struct {
	// semantics is the rule the COMPARATOR resolved this diff's names under,
	// carried so every key built here answers the same question it did.
	semantics          identifier.Semantics
	removedNames       map[string]struct{}
	removalByTableName map[constraintHostKey]difftypes.ConstraintRemovalInfo
	removalsByName     map[string][]difftypes.ConstraintRemovalInfo
	addedHostsByName   map[string]map[constraintHostKey]struct{}
	handled            map[string]struct{}
	droppedForModify   map[constraintHostKey]struct{}
	// replacedPrimaryKeys are the primary keys the diff removes from a table
	// it adds a primary key to; see [replacedPrimaryKeys].
	replacedPrimaryKeys map[string]difftypes.ConstraintRemovalInfo
}

// constraintHostKey is the shared identity model's comparison value for a
// constraint, under this file's own name.
//
// It was a private struct here and a byte-identical one in the MySQL
// planner. Two copies of "which constraint is this" is how one planner comes to
// pair a drop with a different constraint than the other does
// (stokaro/ptah#1345).
type constraintHostKey = difftypes.ConstraintIdentity

func newConstraintPlanState(diff *difftypes.SchemaDiff, semantics identifier.Semantics) constraintPlanState {
	// A constraint name present in BOTH ConstraintsAdded and ConstraintsRemoved
	// is a modification (the comparator expresses a changed constraint as
	// remove + add of the same name — e.g. an on_delete change on a field-level
	// FK, issue #189). For those we must DROP the old definition before adding
	// the new one, otherwise the ADD CONSTRAINT collides with the still-present
	// constraint of the same name. removeConstraints runs later in the pipeline
	// and deliberately skips these names, so the drop+add is owned here and
	// ordered correctly.
	removedNames := make(map[string]struct{}, len(diff.ConstraintsRemoved))
	for _, name := range constraintscope.RemovalNames(diff) {
		removedNames[name] = struct{}{}
	}

	// Prefer the table-qualified additions when the comparator supplied them.
	// A field-level FK contributed by an embedded inline-relation mixin shares
	// one constraint name across every host table, so the bare ConstraintsAdded
	// name list (and a field scan keyed on the Go struct name) cannot target the
	// right table — it would emit ALTER TABLE <MixinStruct> once per host
	// (issue #197). ConstraintsAdded carries the concrete table and
	// the full FK definition, so each host gets its own correct ALTER. Names
	// handled here are recorded so the legacy name loop below skips them.
	//
	// A modified FK (dropped + re-added) must be dropped before its re-add. The
	// authoritative "is this host a modification" signal is whether the exact
	// (table, name) pair appears in the removal set — NOT whether the name alone
	// was removed somewhere. In the MIXED case a shared FK name can be a modify
	// on host A and a pure ADD on host B (B has no removal entry); keying the
	// modify decision on the name alone would emit a phantom
	// `ALTER TABLE B DROP CONSTRAINT IF EXISTS <name>` for the pure-add host.
	// Keying the drop decision on (table, name) — mirroring MySQL's
	// removalByTableName — gives the pure-add host no drop.
	removalByTableName := make(map[constraintHostKey]difftypes.ConstraintRemovalInfo, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removalByTableName[info.Identity] = info
	}

	// Index removals by bare name as well, so the legacy ConstraintsAdded loop
	// below can scope a modified non-FK constraint's DROP to its concrete host
	// table(s). The comparator records every removal in
	// ConstraintsRemoved in lockstep with the bare ConstraintsRemoved
	// list, so a modified constraint's host is normally known here even though
	// the bare loop iterates names alone.
	removalsByName := make(map[string][]difftypes.ConstraintRemovalInfo, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removalsByName[info.Name] = append(removalsByName[info.Name], info)
	}

	// Index the hosts that are actually being re-ADDED under each name. A modified
	// constraint's pre-drop must hit only the hosts whose constraint is being
	// re-added — NOT every host that merely has a removal entry for the name. In
	// the MIXED case (issue #206) a shared name is a modify on host A (re-added)
	// and a PURE removal on host B (not re-added): B's drop is owned by
	// removeConstraints, so the add-side modify-drop must leave B alone or it
	// would be dropped twice.
	// Keyed by the WHOLE identity, not by its table half: the outer map already
	// scopes by the constraint's name, so inside one bucket the name is a
	// constant and carrying it costs nothing.
	addedHostsByName := make(map[string]map[constraintHostKey]struct{}, len(diff.ConstraintsAdded))
	for _, add := range diff.ConstraintsAdded {
		if add.TableName == "" {
			// An addition entry with no recorded host is hostless: a "" host
			// would match no removal entry, so keeping it here would make
			// emitModifyDropForName filter out every REAL removal host and
			// skip a required pre-drop — the re-ADD then collides with the
			// still-present constraint (42710; IF EXISTS on the drop cannot
			// help because the drop was never emitted). Treat the name as if
			// it had no recorded addition hosts at all (issue #229, mirroring
			// the MySQL planner).
			continue
		}
		hosts := addedHostsByName[add.Name]
		if hosts == nil {
			hosts = make(map[constraintHostKey]struct{})
			addedHostsByName[add.Name] = hosts
		}
		hosts[add.Identity] = struct{}{}
	}

	return constraintPlanState{
		semantics:           semantics,
		removedNames:        removedNames,
		removalByTableName:  removalByTableName,
		removalsByName:      removalsByName,
		addedHostsByName:    addedHostsByName,
		handled:             make(map[string]struct{}),
		droppedForModify:    make(map[constraintHostKey]struct{}),
		replacedPrimaryKeys: replacedPrimaryKeys(diff, semantics),
	}
}

// replacedPrimaryKeys answers the primary keys diff removes from a table it
// adds a primary key to, keyed by table. A table holds one primary key, so the
// removed key is dropped before the added one whatever either is called. Under
// two names the pair is no modification, and the ADD ran ahead of the DROP
// the removals get, which the server refuses (stokaro/ptah#3959).
//
// The planner reads it twice: [Planner.addPrimaryKeyConstraintsWithTables]
// drops each key ahead of its replacement, and [Planner.removeConstraints]
// leaves it out of the removals, where a second drop would follow the ADD.
func replacedPrimaryKeys(diff *difftypes.SchemaDiff, semantics identifier.Semantics) map[string]difftypes.ConstraintRemovalInfo {
	adding := make(map[string]struct{})
	for _, add := range diff.ConstraintsAdded {
		if add.TableName != "" && strings.EqualFold(add.Type, "PRIMARY KEY") {
			adding[semantics.QualifiedTableIdentityKey(add.TableName)] = struct{}{}
		}
	}
	replaced := make(map[string]difftypes.ConstraintRemovalInfo)
	for _, info := range diff.ConstraintsRemoved {
		if info.TableName == "" || !strings.EqualFold(info.Type, "PRIMARY KEY") {
			continue
		}
		table := semantics.QualifiedTableIdentityKey(info.TableName)
		if _, found := adding[table]; found {
			replaced[table] = info
		}
	}
	return replaced
}

// addNamedConstraintsByKind refuses an addition the record-driven passes could
// not render.
//
// A comparison describes every constraint it adds, the synthesized ones
// included: `ConstraintsWithSemantics` folds a field's `check=` and `foreign=`
// into the same map before it compares, so they reach the diff as records like
// any other. A name arriving here therefore has no body, and a diff that names a
// constraint it does not describe is a caller error.
//
// Resolving such a name against a declaration handed to the planner, in three
// precedence steps, emits nothing when all three miss. That is a second input
// shape -- a diff of names, planned against a schema that describes them -- and
// withdrawing it is what lets a planner take no declaration at all
// (stokaro/ptah#2315).
func (p *Planner) addNamedConstraintsByKind(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	state constraintPlanState,
	kind constraintKindFilter,
) ([]ast.Node, error) {
	wantForeignKey := kind == foreignKeyConstraints
	for _, constraintName := range constraintscope.AdditionNames(diff) {
		// Already emitted via one of the record-driven passes.
		if _, done := state.handled[constraintName]; done {
			continue
		}
		if constraintRecordIsForeignKey(diff.ConstraintsAdded, constraintName) != wantForeignKey {
			continue
		}
		message := fmt.Sprintf(
			"%s: constraint %q is added without a definition the planner can render; "+
				"a diff has to describe the constraints it names",
			ptaherr.ErrInvalidSchemaDiff, constraintName,
		)
		return nil, (schemavalidation.Result{Complete: true, Diagnostics: []schemavalidation.Diagnostic{{
			Code: schemavalidation.InvalidSchema, Kind: "constraint", Object: constraintName, Message: message,
		}}}).Err(p.targetDialect())
	}
	return result, nil
}

// constraintRecordIsForeignKey answers which of the two passes a named addition
// belongs to, from the record the comparison carries for it.
//
// A record carrying no kind answers false, so such a name is refused once, by
// the non-foreign-key pass, rather than by both.
func constraintRecordIsForeignKey(additions difftypes.ConstraintAdditions, name string) bool {
	for _, add := range additions {
		if add.Name == name {
			return strings.EqualFold(add.Type, "FOREIGN KEY")
		}
	}
	return false
}

func (p *Planner) addForeignKeyConstraintsWithTables(
	result []ast.Node,
	additions difftypes.ConstraintAdditions,
	state constraintPlanState,
) []ast.Node {
	for _, add := range additions {
		if add.Type != "FOREIGN KEY" || add.TableName == "" {
			continue
		}
		// Only emit the DROP-before-ADD when this exact host's FK is being
		// modified (its (table, name) is in the removal set). A pure-add host
		// gets no phantom drop.
		key := add.Identity
		if _, modified := state.removalByTableName[key]; modified {
			result = p.emitModifyDrop(result, add, state)
		}
		result = append(result, p.foreignKeyAdditionNode(add))
		state.handled[add.Name] = struct{}{}
	}
	return result
}

func (p *Planner) addCheckAndUniqueConstraintsWithTables(
	result []ast.Node,
	additions difftypes.ConstraintAdditions,
	state constraintPlanState,
	rebuiltIndexes map[difftypes.IndexRef]struct{},
) []ast.Node {
	for _, add := range additions {
		constraint := constraintAdditionNode(add)
		if constraint == nil {
			continue
		}
		key := add.Identity
		if _, modified := state.removalByTableName[key]; modified {
			result = p.emitModifyDrop(result, add, state)
		}
		result = p.dropIndexRebuiltAsConstraint(result, add, rebuiltIndexes)
		result = append(result, &ast.AlterTableNode{
			Name:       add.TableName,
			Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: constraint}},
		})
		state.handled[add.Name] = struct{}{}
	}
	return result
}

// dropIndexRebuiltAsConstraint drops the index this UNIQUE constraint addition
// is about to rebuild, before the addition rather than after it.
//
// ADD CONSTRAINT ... UNIQUE builds an index named after the constraint, so an
// index of that name on that table has to be gone first: PostgreSQL 17.10
// answers `relation "uq_users_email" already exists (SQLSTATE 42P07)`
// otherwise. The pipeline emits constraint additions before index removals, so
// the drop is emitted here and [Planner.removeIndexes] leaves it alone; see
// [difftypes.SchemaDiff.IndexRemovalsRebuiltAsUniqueConstraints] for the shape that
// produces the collision.
func (p *Planner) dropIndexRebuiltAsConstraint(
	result []ast.Node,
	add difftypes.ConstraintAdditionInfo,
	rebuiltIndexes map[difftypes.IndexRef]struct{},
) []ast.Node {
	ref := difftypes.IndexRef{Name: add.Name, TableName: add.TableName}
	if _, rebuilt := rebuiltIndexes[ref]; !rebuilt {
		return result
	}
	dropIndexNode := ast.NewDropIndex(ref.Name).SetTable(ref.TableName)
	if p.capabilities().Has(capability.DropIndexIfExists) {
		dropIndexNode.SetIfExists()
	}
	return append(result, dropIndexNode)
}

func constraintAdditionNode(add difftypes.ConstraintAdditionInfo) *ast.ConstraintNode {
	node := constraintAdditionNodeByType(add)
	if node == nil {
		return nil
	}
	node.Comment = add.Comment
	node.Facets = add.Facets
	return node
}

// constraintAdditionNodeByType builds the node one constraint type needs.
//
// The comment is attached by the caller rather than here, so a constraint type
// added to this switch cannot lose it by omission.
func constraintAdditionNodeByType(add difftypes.ConstraintAdditionInfo) *ast.ConstraintNode {
	if add.TableName == "" {
		return nil
	}
	switch add.Type {
	case "CHECK":
		if add.CheckExpression == "" {
			return nil
		}
		return &ast.ConstraintNode{
			Type:        ast.CheckConstraint,
			Name:        add.Name,
			Expression:  add.CheckExpression,
			Deferrable:  add.Deferrable,
			Initially:   add.Initially,
			NotEnforced: add.NotEnforced,
			NotValid:    add.NotValid,
		}
	case "UNIQUE":
		if len(add.Columns) == 0 {
			return nil
		}
		constraint := ast.NewUniqueConstraint(add.Name, add.Columns...)
		constraint.IncludeColumns = append([]string(nil), add.IncludeColumns...)
		constraint.NullsDistinct = cloneBoolPtr(add.NullsDistinct)
		constraint.Deferrable, constraint.Initially = add.Deferrable, add.Initially
		constraint.WithoutOverlaps = add.WithoutOverlaps
		return constraint
	default:
		return nil
	}
}

func (p *Planner) addPrimaryKeyConstraintsWithTables(
	result []ast.Node,
	additions difftypes.ConstraintAdditions,
	state constraintPlanState,
) []ast.Node {
	for _, add := range additions {
		if add.Type != "PRIMARY KEY" || add.TableName == "" || len(add.Columns) == 0 {
			continue
		}
		var dropsKey []ast.AlterOperation
		if replaced, found := state.replacedPrimaryKeys[state.semantics.QualifiedTableIdentityKey(add.TableName)]; found && add.RenamedFrom == "" {
			// CockroachDB refuses a key's drop in a statement of its own, with
			// `this schema change is disallowed because table "t" is locked` on a
			// table of the default schema_locked and with `primary key dropped
			// without subsequent addition` on any other, measured on v26.3.5. It
			// takes the two together, and that keeps no second index over the old
			// column, as ALTER PRIMARY KEY does.
			if p.targetDialect() == platform.CockroachDB {
				dropsKey = append(dropsKey, &ast.DropConstraintOperation{ConstraintName: replaced.Name})
				state.droppedForModify[replaced.Identity] = struct{}{}
			} else {
				result = p.appendScopedDrop(result, replaced.TableName, replaced.Name, replaced.Identity, state)
			}
		}
		// A UNIQUE the key takes its name from is a modification like any other:
		// the plan's removals leave it to this step.
		if _, modified := state.removalByTableName[add.Identity]; modified {
			result = p.emitModifyDrop(result, add, state)
		}
		// The key holds its columns already: the name is all that moves, and a
		// foreign key over it has nothing to do. The plan's removals leave the old
		// name to this step.
		if add.RenamedFrom != "" {
			result = append(result, &ast.AlterTableNode{
				Name:       add.TableName,
				Operations: []ast.AlterOperation{&ast.RenameConstraintOperation{From: add.RenamedFrom, To: add.Name}},
			})
			state.handled[add.Name] = struct{}{}
			continue
		}
		// The payload rides with the key, exactly as it does for a covering
		// UNIQUE. Without it the re-ADD builds a plain key and the INCLUDE the
		// DROP just removed never comes back (stokaro/ptah#2199).
		primaryKey := ast.NewPrimaryKeyConstraint(add.Columns...)
		primaryKey.Name = writtenPrimaryKeyName(add)
		primaryKey.IncludeColumns = append([]string(nil), add.IncludeColumns...)
		// So does the deferral (stokaro/ptah#3824).
		primaryKey.Deferrable, primaryKey.Initially = add.Deferrable, add.Initially
		// And WITHOUT OVERLAPS (stokaro/ptah#6330).
		primaryKey.WithoutOverlaps = add.WithoutOverlaps
		result = append(result, &ast.AlterTableNode{
			Name:       add.TableName,
			Operations: append(dropsKey, &ast.AddConstraintOperation{Constraint: primaryKey}),
		})
		state.handled[add.Name] = struct{}{}
	}
	return result
}

// rowIDColumn is the hidden column CockroachDB keys a table declared without a primary
// key on.
const rowIDColumn = "rowid"

// keyLeavingForRowID removes a primary key on CockroachDB, where every table holds one.
// A table declared without one takes a hidden rowid column as its key, and the server
// refuses a key's drop with `primary key dropped without subsequent addition`, or with
// `this schema change is disallowed because table "t" is locked` on a table of the
// default schema_locked. These statements build the column and the key a table declared
// without one holds, measured on v26.3.5, and the comparison reads neither.
func keyLeavingForRowID(info difftypes.ConstraintRemovalInfo) []ast.Node {
	table := info.TableName
	if ref, ok := tableref.Parse(info.TableName); ok {
		table = ref.Name
	}
	key := ast.NewPrimaryKeyConstraint(rowIDColumn)
	key.Name = pgname.Object(table, "", "pkey")
	return []ast.Node{
		ast.NewRawSQL(rowIDColumnStatement(info.TableName)),
		&ast.AlterTableNode{Name: info.TableName, Operations: []ast.AlterOperation{
			&ast.DropConstraintOperation{ConstraintName: info.Name},
			&ast.AddConstraintOperation{Constraint: key},
		}},
	}
}

// rowIDColumnStatement adds the hidden column [keyLeavingForRowID] moves a key to.
func rowIDColumnStatement(table string) string {
	return fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s INT8 NOT VISIBLE NOT NULL DEFAULT unique_rowid();`,
		quotePostgresIdentifierPath(table), quotePostgresIdentifier(rowIDColumn))
}

// writtenPrimaryKeyName is the name an added primary key is written with: the
// name it asks for, or none where that is the name PostgreSQL gives an unnamed
// key. Without the name, a declared key is built as `<table>_pkey`, and the
// next comparison looks for it under the name it was declared with
// (stokaro/ptah#3959).
func writtenPrimaryKeyName(add difftypes.ConstraintAdditionInfo) string {
	table := add.TableName
	if ref, ok := tableref.Parse(add.TableName); ok {
		table = ref.Name
	}
	if add.Name == pgname.Object(table, "", "pkey") {
		return ""
	}
	return add.Name
}

// emitModifyDrop appends the DROP that must precede the re-ADD of a modified
// field-level FK (a constraint whose (table, name) is in both the additions and
// the removals). It always emits a table-qualified
// ALTER TABLE <host> DROP CONSTRAINT IF EXISTS <name>, deduped per (host, name),
// because the concrete host is carried on ConstraintAdditionInfo.TableName and
// is therefore always known at emit time.
//
// This is unconditional regardless of how many hosts share the FK name:
//   - When the name lands on >=2 host tables (an inline-relation mixin embedded
//     into many tables, issue #197), each modify host's old constraint must be
//     dropped before its own ADD; a name-only resolution would only reach one.
//   - When the name lands on a single host (the #189 on_delete/on_update action
//     drift case), the table is equally known, so scoping the drop directly is
//     both simpler and safe. The earlier single-host branch fell back to the
//     name-only information_schema DO block (p.dropConstraintNode), which resolves
//     the owning table with LIMIT 1 and no table_name filter. PostgreSQL
//     constraint names are unique per table, not per schema, so that lookup could
//     drop a same-named constraint on the WRONG table (issue #199). Emitting the
//     direct table-qualified drop eliminates the ambiguity.
//
// The name-only DO block (dropConstraintNode) is not used for a modify
// whose host the comparator recorded: the legacy ConstraintsAdded modify path
// scopes its DROP via emitModifyDropForName too, and removeConstraints scopes
// pure removals table-qualified as well. It remains in use only as a defensive
// fallback for a synthetic diff that carries no ConstraintsRemoved
// entry.
func (p *Planner) emitModifyDrop(
	result []ast.Node,
	add difftypes.ConstraintAdditionInfo,
	state constraintPlanState,
) []ast.Node {
	return p.appendScopedDrop(result, add.TableName, add.Name, add.Identity, state)
}

// appendScopedDrop appends a single direct, table-qualified
// ALTER TABLE <table> DROP CONSTRAINT IF EXISTS <name>, deduped per (table, name)
// via droppedForModify so a constraint name shared across host tables is dropped
// once per host and never twice for the same host.
func (p *Planner) appendScopedDrop(
	result []ast.Node,
	table, name string,
	dedupKey constraintHostKey,
	state constraintPlanState,
) []ast.Node {
	if _, done := state.droppedForModify[dedupKey]; done {
		return result
	}
	state.droppedForModify[dedupKey] = struct{}{}
	return append(result, &ast.AlterTableNode{
		Name: table,
		Operations: []ast.AlterOperation{&ast.DropConstraintOperation{
			ConstraintName: name,
			IfExists:       true,
		}},
	})
}

// foreignKeyAdditionNode builds the ALTER TABLE ADD CONSTRAINT node for a
// table-qualified field-level FK addition (ConstraintsAdded). The
// table comes straight from the comparator's synthesized constraint, so this
// path is correct for FK names that repeat across the many tables embedding an
// inline-relation mixin (issue #197), unlike the legacy field-scan fallback
// that re-derived the table from a Go struct name.
func (p *Planner) foreignKeyAdditionNode(add difftypes.ConstraintAdditionInfo) *ast.AlterTableNode {
	fkRef := &ast.ForeignKeyRef{
		Table:       add.ForeignTable,
		Column:      add.ForeignColumn,
		Columns:     add.ForeignColumns,
		OnDelete:    add.OnDelete,
		OnUpdate:    add.OnUpdate,
		Deferrable:  add.Deferrable,
		Initially:   add.Initially,
		Match:       add.Match,
		NotEnforced: add.NotEnforced,
		Period:      add.Period,
	}
	fkRef.Name = add.Name
	constraint := ast.NewForeignKeyConstraint(add.Name, add.Columns, fkRef)
	// The renderer writes the comment as COMMENT ON CONSTRAINT after the ADD.
	// Without it a commented foreign key is added bare, and the next
	// comparison plans its comment on its own.
	constraint.Comment = add.Comment
	constraint.NotValid = add.NotValid
	constraint.Facets = add.Facets
	return &ast.AlterTableNode{
		Name:       add.TableName,
		Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: constraint}},
	}
}

// removeConstraints removes table-level constraints via ALTER TABLE statements.
//
// This method generates ALTER TABLE DROP CONSTRAINT statements for constraints
// that exist in the database but not in the generated schema.
//
// # Safety Considerations
//
// Dropping constraints can affect data integrity and application behavior:
//   - Removing CHECK constraints may allow invalid data
//   - Removing UNIQUE constraints may allow duplicate data
//   - Removing FOREIGN KEY constraints may allow orphaned records
//   - Removing EXCLUDE constraints may allow conflicting data
//
// # Example Generated SQL
//
//	ALTER TABLE bookings DROP CONSTRAINT IF EXISTS no_overlapping_bookings;
//	ALTER TABLE products DROP CONSTRAINT IF EXISTS positive_price;
type constraintRemovalPhase uint8

const (
	constraintsBeforeRelations constraintRemovalPhase = iota
	constraintsAfterColumns
)

func (p *Planner) removeConstraints(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	released map[constraintHostKey]struct{},
	phase constraintRemovalPhase,
) []ast.Node {
	earlyChecks := phase == constraintsBeforeRelations
	// The pure-removal path keys its hosts by the same rule addNewConstraints
	// does, for the same reason: the two sides of a modify spell one table two
	// ways, and a verbatim key answers that they are two (stokaro/ptah#1987).
	// Its dedup set is its own -- these drops are not the modify pre-drops.
	state := constraintPlanState{
		semantics:        diff.EffectiveIdentifierSemantics(p.targetDialect()),
		droppedForModify: make(map[constraintHostKey]struct{}),
	}
	replacedKeys := replacedPrimaryKeys(diff, state.semantics)
	droppedTables := make(map[string]struct{}, len(diff.TablesRemoved))
	for _, name := range diff.TablesRemoved.Names() {
		droppedTables[state.semantics.QualifiedTableIdentityKey(name)] = struct{}{}
	}

	// A removed constraint is dropped from its exact owning table with a direct,
	// table-qualified ALTER TABLE <host> DROP CONSTRAINT IF EXISTS <name>. The
	// comparator records that host in ConstraintsRemoved in lockstep
	// with the bare ConstraintsRemoved name list, so real diff output always
	// carries it.
	//
	// The name-only information_schema DO block (dropConstraintNode) is used ONLY
	// as a defensive fallback for a synthetic, hand-built diff that lists a
	// removed constraint by name with no ConstraintsRemoved host — it
	// resolves the owning table at execution time via information_schema LIMIT 1.
	// That LIMIT 1 lookup is unsafe for real removals because PostgreSQL
	// constraint names are unique per table, not per schema, so a same-named
	// constraint could be dropped from the WRONG table (issue #199), and a name
	// that lands on multiple host tables would be dropped from only one of them
	// (issue #197). The table-qualified drop avoids both.
	//
	// A constraint that appears in BOTH the additions and the removals for the
	// SAME (table, name) is a modification (the comparator expresses a changed
	// constraint as remove + add of the same name). Those are emitted as
	// DROP-then-ADD by addNewConstraints, which runs earlier in the pipeline so
	// the drop precedes the re-add; dropping them again here would remove the
	// freshly added constraint, so they are skipped.
	//
	// The skip MUST be keyed on (table, name), not the bare name. A shared
	// constraint name can be a modify on host A (its name lands in
	// ConstraintsAdded) and a PURE removal on host B (B has no addition). Keying
	// the skip on the name alone would treat B's removal as a modify owned by
	// addNewConstraints and skip it, leaving the stale constraint on B forever
	// (issue #206). The comparator records every addition's host in
	// ConstraintsAdded in lockstep with the bare list, so the modify
	// owner is always known per host.
	modifySet := make(map[constraintHostKey]struct{}, len(diff.ConstraintsAdded))
	addedHostCounts := make(map[string]int, len(diff.ConstraintsAdded))
	for _, add := range diff.ConstraintsAdded {
		if add.TableName == "" {
			// Hostless addition entries do not count as recorded hosts —
			// mirroring addedHostsByName in addNewConstraints — so the
			// hostless-re-add rule below still engages (issue #229).
			continue
		}
		modifySet[add.Identity] = struct{}{}
		addedHostCounts[add.Name]++
	}

	// Bare added names, for re-adds whose hosts were NOT recorded
	// (ConstraintsAdded carries the name but ConstraintsAdded has no
	// entry for it — reverse/down diffs of non-FK modifies, legacy callers
	// without an introspected schema, and hand-built diffs). For those,
	// emitModifyDropForName cannot restrict its pre-drop to the re-added
	// hosts, so it drops EVERY recorded removal host BEFORE the re-add;
	// dropping any of them again here would land AFTER the re-add and delete
	// the freshly restored constraint — IF EXISTS is no protection against
	// dropping a constraint that now exists again. This silently destroyed
	// the constraint on every non-FK down migration (issue #229).
	addedBareNamesHosted := make(map[string]struct{}, len(diff.ConstraintsAdded))
	for _, name := range constraintscope.AdditionNames(diff) {
		addedBareNamesHosted[name] = struct{}{}
	}

	// When the comparator supplied the owning table (ConstraintsRemoved),
	// drop the constraint from that exact table with a direct ALTER TABLE … DROP
	// CONSTRAINT IF EXISTS, deduped per (table, name) via appendScopedDrop. This
	// is required for a field-level FK whose name repeats across the many tables
	// embedding an inline-relation mixin (issue #197): the name-only DO block
	// below resolves a single table via information_schema LIMIT 1, so it would
	// drop the constraint from only one of the host tables and silently leave the
	// rest. Names that carried at least one host are recorded so the bare
	// fallback below — which exists only for synthetic diffs — does not re-emit
	// the name-only DO block for them.
	namesWithHost := make(map[string]struct{})
	for _, info := range diff.ConstraintsRemoved {
		if info.TableName == "" {
			if earlyChecks {
				continue
			}
			// No host recorded for this entry; defer to the bare fallback.
			continue
		}
		namesWithHost[info.Name] = struct{}{}
		_, tableRemoved := droppedTables[state.semantics.QualifiedTableIdentityKey(info.TableName)]
		if (p.exact() && !tableRemoved) != earlyChecks {
			continue
		}
		if skipConstraintRemoval(info, state.semantics, replacedKeys, droppedTables,
			modifySet, released, addedBareNamesHosted, addedHostCounts) {
			continue
		}
		if p.targetDialect() == platform.CockroachDB && strings.EqualFold(info.Type, "PRIMARY KEY") && !tableRemoved {
			result = append(result, keyLeavingForRowID(info)...)
			continue
		}
		result = p.appendScopedDrop(result, info.TableName, info.Name, info.Identity, state)
	}

	// Bare fallback for synthetic diffs only: a hand-built diff may list a
	// removed constraint by name with no ConstraintsRemoved host. Such
	// names have genuinely no table to scope by, so the runtime information_schema
	// DO block (dropConstraintNode) remains the only option. Real comparator
	// output always carries the host, so it is fully handled above and skipped
	// here. A bare modify (name in ConstraintsAdded with no recorded host) is
	// owned by addNewConstraints and skipped.
	addedBareNames := make(map[string]struct{}, len(diff.ConstraintsAdded))
	for _, name := range constraintscope.AdditionNames(diff) {
		addedBareNames[name] = struct{}{}
	}
	if earlyChecks {
		return result
	}
	for _, constraintName := range constraintscope.RemovalNames(diff) {
		if _, hadHost := namesWithHost[constraintName]; hadHost {
			continue
		}
		if _, modified := addedBareNames[constraintName]; modified {
			continue
		}
		result = append(result, p.dropConstraintNode(constraintName))
	}
	return result
}

// skipConstraintRemoval leaves drops owned by another planning phase to that
// phase. A second drop can remove a freshly restored constraint.
func skipConstraintRemoval(
	info difftypes.ConstraintRemovalInfo,
	semantics identifier.Semantics,
	replacedKeys map[string]difftypes.ConstraintRemovalInfo,
	droppedTables map[string]struct{},
	modifySet, released map[constraintHostKey]struct{},
	addedBareNamesHosted map[string]struct{},
	addedHostCounts map[string]int,
) bool {
	key := info.Identity
	if _, modified := modifySet[key]; modified {
		return true
	}
	if replaced, found := replacedKeys[semantics.QualifiedTableIdentityKey(info.TableName)]; found && replaced.Identity == key {
		return true
	}
	if _, dropped := droppedTables[semantics.QualifiedTableIdentityKey(info.TableName)]; dropped && strings.EqualFold(info.Type, "PRIMARY KEY") {
		// PostgreSQL removes the key with its table. CockroachDB refuses an
		// isolated primary key drop (stokaro/ptah#4277).
		return true
	}
	if _, dropped := released[key]; dropped {
		return true
	}
	if _, added := addedBareNamesHosted[info.Name]; added && addedHostCounts[info.Name] == 0 {
		// addNewConstraints already dropped every recorded host before the
		// hostless re-add; repeating it would delete the new constraint.
		return true
	}
	return false
}

// dropConstraintNode builds a self-contained DROP CONSTRAINT statement for a
// constraint known only by name. The diff layer discards the table name for
// removed constraints (field-level CHECK / FK constraints are synthesized and
// presented by name alone), so the table is resolved at execution time from
// information_schema via a DO block.
//
// Constraint-name safety. Postgres constraint names should be plain ASCII
// alnum + underscore; we reject only the chars that would actually break our
// specific DO-block template:
//   - `$` would collide with the `$ptah$` dollar-quote tag and terminate the
//     body early.
//   - newline / carriage return would terminate the leading `--` comment line
//     and dump whatever follows as bare SQL.
//
// Anything else (apostrophe) is handled by SQL-literal escaping. Unsafe names
// produce a DO block whose only action is RAISE EXCEPTION, so the migration
// fails loudly rather than silently looping forever on subsequent runs.
func (p *Planner) dropConstraintNode(constraintName string) ast.Node {
	escaped := strings.ReplaceAll(constraintName, "'", "''")
	if strings.ContainsAny(constraintName, "$\n\r") {
		// Build a printable, single-quoted SQL string literal of the
		// rejected name so the operator's error output shows what was
		// rejected. `$` is rendered as `\$` so the surrounding `$ptah$`
		// dollar quoting can't be prematurely terminated; `\n` / `\r` /
		// `\t` are rendered as their printable escapes; apostrophes are
		// SQL-escaped via `''`. The result is plain ASCII inside `'…'`.
		visible := strings.NewReplacer(
			"\n", `\n`,
			"\r", `\r`,
			"\t", `\t`,
			"$", `\$`,
		).Replace(constraintName)
		visible = strings.ReplaceAll(visible, "'", "''")

		failBlock := fmt.Sprintf(`-- Unsafe constraint name rejected by the migration generator; the
-- following DO block raises an exception so the migration fails loudly.
DO $ptah$
BEGIN
    RAISE EXCEPTION 'refusing to drop constraint with unsafe name ''%s''; rename the constraint and regenerate the migration';
END
$ptah$`, visible)
		return ast.NewRawSQL(failBlock)
	}
	doBlock := fmt.Sprintf(`-- Drop constraint %s (table resolved at runtime from information_schema)
DO $ptah$
DECLARE
    target_table TEXT;
BEGIN
    SELECT table_name INTO target_table
    FROM information_schema.table_constraints
    WHERE constraint_name = '%s'
      AND table_schema = current_schema()
    LIMIT 1;

    IF target_table IS NOT NULL THEN
        EXECUTE format('ALTER TABLE %%I DROP CONSTRAINT IF EXISTS %%I', target_table, '%s');
        RAISE NOTICE 'Dropped constraint %s from table %%', target_table;
    ELSE
        RAISE NOTICE 'Constraint %s not found in current schema';
    END IF;
END
$ptah$`, constraintName, escaped, escaped, escaped, escaped)

	return ast.NewRawSQL(doBlock)
}

func cloneBoolPtr(value *bool) *bool {
	if value == nil {
		return nil
	}
	return new(*value)
}

func (p *Planner) refuseForeignDialectChanges(diff *difftypes.SchemaDiff) error {
	switch {
	case diff.FullText.HasChanges():
		return fmt.Errorf("%s cannot plan SQL Server full-text catalog or index changes", p.targetDialect())
	case len(diff.DefinedTypes) > 0:
		return fmt.Errorf("%s cannot plan SQL Server alias or table type changes", p.targetDialect())
	case len(diff.Dictionaries) > 0:
		return fmt.Errorf("%s cannot plan ClickHouse dictionary changes", p.targetDialect())
	}
	for _, table := range diff.TablesModified {
		if len(table.ProjectionsAdded)+len(table.ProjectionsRemoved) > 0 {
			return fmt.Errorf("%s cannot plan ClickHouse projection changes on %q", p.targetDialect(), table.TableName)
		}
	}
	return nil
}
