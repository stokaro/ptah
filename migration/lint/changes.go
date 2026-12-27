package lint

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/internal/sqlsyntax"
)

// SchemaChangeKind classifies the DDL effect of one semantic schema change.
type SchemaChangeKind string

const (
	// SchemaChangeAdd creates a schema object or adds an element to an existing
	// table (CREATE TABLE/INDEX/TYPE/…, ALTER TABLE … ADD COLUMN/CONSTRAINT).
	SchemaChangeAdd SchemaChangeKind = "add"
	// SchemaChangeModify alters an existing schema object in place (ALTER TABLE
	// … ALTER COLUMN, ALTER TYPE/SEQUENCE/ROLE, ENABLE/DISABLE ROW LEVEL
	// SECURITY, REFRESH MATERIALIZED VIEW, COMMENT ON …).
	SchemaChangeModify SchemaChangeKind = "modify"
	// SchemaChangeDrop removes a schema object or an element of a table (DROP
	// TABLE/INDEX/TYPE/…, ALTER TABLE … DROP COLUMN/CONSTRAINT).
	SchemaChangeDrop SchemaChangeKind = "drop"
	// SchemaChangeRename renames a column in place (ALTER TABLE … RENAME
	// COLUMN …): the table survives as the same object under the same name. A
	// table rename is not this kind — it retires one object name and
	// introduces another, so it is modeled as a drop plus an add, which is
	// also why it is a destructive change to the old name.
	SchemaChangeRename SchemaChangeKind = "rename"
)

// SchemaChange is one semantic schema change an up migration expresses. Changes
// are recovered from Ptah's dialect-aware SQL parser — the same parser the
// planner and dev-database replay rely on — rather than by counting statements
// or files. Parsing one statement can yield zero changes (a comment-only or
// operational statement such as INSERT/SELECT, or a statement outside Ptah's
// DDL grammar), exactly one (a single CREATE or DROP), or several (a
// multi-action ALTER TABLE, or a DROP TABLE naming several tables). A schema
// change count is therefore not interchangeable with a statement or file count.
type SchemaChange struct {
	// Version is the migration version that produced the change; zero when the
	// file name carries no recognizable version.
	Version int64 `json:"version"`
	// File is the migration file path exactly as findings report it (reporting
	// prefix included).
	File string `json:"file"`
	// StatementIndex is the zero-based index of the producing statement in the
	// owning file's Statements slice.
	StatementIndex int `json:"statement_index"`
	// Line is the 1-based line number of the producing statement's first token.
	Line int `json:"line,omitempty"`
	// Kind classifies the DDL effect.
	Kind SchemaChangeKind `json:"kind"`
	// Object is the primary schema object the change affects (the table, index,
	// type, column, … name). Best-effort: empty when the parser does not expose
	// a name for the construct.
	Object string `json:"object,omitempty"`
}

// extractSchemaChanges recovers the semantic schema changes an up migration
// expresses by parsing each of its statements with Ptah's dialect-aware SQL
// parser and classifying the resulting AST. Statements are parsed individually
// so a single construct the parser does not model (for example GRANT) cannot
// suppress the changes of its neighbors. Down migrations and files without
// parsed statements yield no changes.
// Changes to objects outside scope are dropped: the dev database the run
// compares against does not contain them, so they express no change to the
// state under review. Measured against the pinned community binary v1.3.0 with
// `?search_path=public`, a version that runs `CREATE SCHEMA app2; CREATE TABLE
// app2.t (id int); CREATE TABLE keep (id int);` counts one schema change, not
// three, and a version that drops two `app` tables counts none.
//
// The changes are every one the statements express, including those the
// starting state may show change nothing; [fileSchemaChanges] decides which
// count. The second return names the statements the scope removed entirely,
// keyed by statement index, so a finding about one of them is dropped by the
// same decision that dropped its change.
func extractSchemaChanges(file *File, dialect string, scope schemaScope) ([]countedChange, map[int]bool) {
	if !file.IsUp || len(file.Statements) == 0 {
		return nil, nil
	}
	var changes []countedChange
	excluded := make(map[int]bool)
	for i := range file.Statements {
		stmtChanges, out := statementSchemaChanges(file, file.Statements[i], dialect, scope)
		changes = append(changes, stmtChanges...)
		if out {
			excluded[file.Statements[i].Index] = true
		}
	}
	return changes, excluded
}

// foldAtlasReplacements counts a SQLite table replacement the way the
// community binary's SQLite analyzer does: as one change to the replaced
// table, at the CREATE TABLE line. Measured against the pinned community
// binary v1.3.0, the summary of `CREATE TABLE new_users ...; INSERT ...; DROP
// TABLE users; ALTER TABLE new_users RENAME TO users;` says one schema change
// where the statements alone say four, and the same steps under the name
// users_tmp say four.
//
// The fold follows the statements, not what the parser modeled of them: the
// analyzer reads the changes the dev database shows, which do not depend on
// Ptah's grammar. A replacement whose statements the scope removed entirely
// contributes no change, as it does there.
func foldAtlasReplacements(file *File, changes []SchemaChange) []SchemaChange {
	// spans maps every statement of a replacement to it.
	spans := make(map[int]lintkit.AtlasReplacement)
	for _, replacement := range lintkit.AtlasReplacements(file.dialect, file.sessionStart, file.contract, file.baseline) {
		for index := replacement.Create; index <= replacement.Rename; index++ {
			spans[index] = replacement
		}
	}
	folded := make([]SchemaChange, 0, len(changes))
	counted := make(map[int]bool)
	for _, change := range changes {
		replacement, inSpan := spans[change.StatementIndex]
		switch {
		case !inSpan:
			folded = append(folded, change)
		case !counted[replacement.Create]:
			counted[replacement.Create] = true
			create := file.Statements[replacement.Create]
			change.StatementIndex, change.Line = create.Index, create.Line
			change.Kind, change.Object = SchemaChangeModify, replacement.Table
			folded = append(folded, change)
		}
	}
	return folded
}

// statementSchemaChanges returns the changes a statement makes and reports
// whether the scope excluded the statement outright.
//
// The second return is what keeps the reported counts and the reported findings
// describing the same set: a statement the scope excluded has its findings
// dropped as well as its changes. An `ALTER TABLE app.users ADD CONSTRAINT ...`
// under a run reviewing `public` contributes no change, and the rule that fires
// on it attaches no subject, which [schemaScope.allowsFinding] deliberately
// keeps (stokaro/ptah#1249).
//
// A statement is excluded only when the scope rejected something it named and
// nothing it named survived; a change kept only for what it cascades to
// ([countedChange.outside]) does not survive. A statement the parser cannot
// model, one whose nodes name no object at all, and one the scope rejected
// nothing of are all left alone -- silence there is absence of evidence, and it
// must not be able to drop a finding.
func statementSchemaChanges(file *File, stmt Statement, dialect string, scope schemaScope) ([]countedChange, bool) {
	list, err := parseStatement(file, stmt.SQL, dialect)
	if err != nil || list == nil {
		// A statement Ptah's parser cannot model contributes no structural
		// change here, unless its words alone say which change it makes
		// ([wordSchemaChange]). A dev-database replay runs it, and a run with
		// no replay reports it under coverage/unparsed-statement, so it is only excluded from the
		// semantic change count.
		if counted, ok := wordSchemaChange(file, stmt); ok {
			return scope.keepChange(counted, counted.Object)
		}
		return nil, false
	}
	var changes []countedChange
	scopedOut := false
	for _, node := range list.Statements {
		nodeChanges, out := nodeSchemaChanges(file, stmt, node, scope)
		changes = append(changes, nodeChanges...)
		scopedOut = scopedOut || out
	}
	return changes, scopedOut && !slices.ContainsFunc(changes, func(change countedChange) bool { return !change.outside })
}

// parseStatement reads one statement in the grammar of the run's dialect. It is
// the one parse of a statement this package makes, so the schema change count and
// the report of a statement nothing read answer alike about the same text.
func parseStatement(file *File, sql, dialect string) (*ast.StatementList, error) {
	list, err := sqlsyntax.Parse(sql, dialect, parser.WithSQL(file.owners), parser.WithSingleBatch())
	if err != nil || list == nil || len(list.Statements) < 2 {
		return list, err
	}
	if !sqlserverbatch.Reads(dialect) {
		return list, nil
	}
	// The schema parser can end a routine at its outer END. The input already
	// belongs to one emitted piece: text after an unterminated END in that
	// piece stays in the module, rather than changing the schema immediately.
	statements, readErr := sqlserverbatch.Read(sql)
	if readErr == nil && len(statements) == 1 && statements[0].Kind == sqlserverbatch.Module {
		return &ast.StatementList{Statements: list.Statements[:1]}, nil
	}
	return list, nil
}

// nodeSchemaChanges returns a node's changes and reports whether the scope
// rejected an object the node named. A node that names nothing, and a node whose
// objects are all under review, report false: neither was scoped out, which is
// what lets the caller tell "removed by the scope" from "modeled as no change".
func nodeSchemaChanges(file *File, stmt Statement, node ast.Node, scope schemaScope) ([]countedChange, bool) {
	change := func(kind SchemaChangeKind, object string, on objectKind) countedChange {
		return countedChange{
			SchemaChange: SchemaChange{
				Version:        file.Version,
				File:           file.Path,
				StatementIndex: stmt.Index,
				Line:           stmt.Line,
				Kind:           kind,
				Object:         object,
			},
			on: on,
		}
	}
	// DROP TABLE and ALTER TABLE are the two constructs where one statement can
	// carry several changes; every other modeled node maps to exactly one.
	switch n := node.(type) {
	case *ast.CreateSchemaNode:
		// A CREATE SCHEMA names a schema rather than an object inside one, so
		// it is measured against the reviewed schema by name.
		if !scope.allowsSchema(n.Name) {
			return nil, true
		}
		return []countedChange{change(SchemaChangeAdd, n.Name, kindSchema)}, false
	case *ast.DropTableNode:
		names := n.TableNames()
		out := make([]countedChange, 0, len(names))
		scopedOut := false
		for _, name := range names {
			if !scope.allowsObject(name) {
				scopedOut = true
				continue
			}
			out = append(out, change(SchemaChangeDrop, name, kindTable))
		}
		return out, scopedOut
	case *ast.AlterTableNode:
		// Every action of an ALTER TABLE belongs to the table's schema, never
		// to the column or constraint it names.
		if !scope.allowsObject(n.Name) {
			// The altered table is not the only table the statement names. See
			// [alterReferencedTables]: a statement that reaches into the
			// reviewed schema has not left it, so it is not scoped out, even
			// though it still contributes no change there.
			return nil, !slices.ContainsFunc(alterReferencedTables(n), scope.allowsObject)
		}
		out := make([]countedChange, 0, len(n.Operations))
		for _, op := range n.Operations {
			// A table rename is two changes, not one: the old name stops
			// naming anything and the new name starts. Measured -- one
			// `ALTER TABLE t RENAME TO u` counts as two schema changes, and two
			// such statements as four, where one `ALTER TABLE t RENAME COLUMN a
			// TO b` counts as one.
			if rename, ok := op.(*ast.RenameTableOperation); ok {
				out = append(out,
					change(SchemaChangeDrop, n.Name, kindTable),
					change(SchemaChangeAdd, rename.NewName, kindTable),
				)
				continue
			}
			kind, object := alterOperationChange(n, op)
			counted := change(kind, object, alterOperationObject(op))
			counted.parent = lintkit.NormalizeReference(n.Name)
			counted.guarded = alterOperationGuarded(op)
			out = append(out, counted)
		}
		return out, false
	case *ast.IndexNode:
		counted := change(SchemaChangeAdd, n.Name, kindIndex)
		counted.parent, counted.guarded = lintkit.NormalizeReference(n.Table), n.IfNotExists
		return scope.keepChange(counted, nodeScopeReference(node, n.Name))
	case *ast.DropIndexNode:
		counted := change(SchemaChangeDrop, n.Name, kindIndex)
		counted.parent, counted.guarded = lintkit.NormalizeReference(n.Table), n.IfExists
		return scope.keepChange(counted, nodeScopeReference(node, n.Name))
	case *ast.CommentNode:
		// A COMMENT ON … statement modifies an object's comment. Bare SQL
		// comments never reach here; the scanner drops them before parsing.
		return []countedChange{change(SchemaChangeModify, "", commentObject(stmt.Words))}, false
	}
	if kind, object, ok := ownerStatementChange(node); ok {
		return scope.keepChange(change(kind, object, kindOwnerStatement), object)
	}
	if object, on, ok := addNodeObject(node); ok {
		return scope.keepChange(change(SchemaChangeAdd, object, on), nodeScopeReference(node, object))
	}
	if object, on, ok := dropNodeObject(node); ok {
		counted := change(SchemaChangeDrop, object, on)
		counted.guarded, counted.parent = dropNodeGuard(node)
		counted.cascades = dropNodeCascades(node)
		kept, out := scope.keepChange(counted, nodeScopeReference(node, object))
		if out && counted.cascades != "" {
			// The sequence is outside the scope, and a table whose default
			// calls it may be inside: the cascade changes that table.
			counted.outside = true
			return []countedChange{counted}, true
		}
		return kept, out
	}
	if object, on, ok := modifyNodeObject(node); ok {
		return scope.keepChange(change(SchemaChangeModify, object, on), nodeScopeReference(node, object))
	}
	// Operational nodes (INSERT/SELECT wrappers, DO blocks, raw SQL) and any
	// construct Ptah does not model as a schema object contribute nothing.
	return nil, false
}

// alterReferencedTables returns the tables an ALTER TABLE names besides the one
// it alters: the target of each foreign key it adds, written either as a table
// constraint or inline on an added column.
//
// A statement names more objects than the node's primary name carries, and the
// scope has to see all of them before it removes the statement. `ALTER TABLE
// app.child ADD CONSTRAINT c FOREIGN KEY (pid) REFERENCES public.parent (id)`
// validates every existing row and holds a SHARE ROW EXCLUSIVE lock on
// `public.parent` for the duration, which is what `locking/add-foreign-key` reports. Under a run
// reviewing `public` that hazard lands on a table the run is responsible for, so
// excluding the statement on the strength of `app.child` alone silenced a
// diagnostic about an in-scope object (stokaro/ptah#1300).
//
// The change count is a separate question and does not move: the constraint
// lands on `app.child`, which is out of review, so the statement still counts
// zero changes. Not being scoped out is not the same as contributing one.
//
// A reference the parser did not record is left out rather than returned empty,
// so a missing name cannot be read as "unqualified, therefore in scope" and pull
// a statement back under review by accident.
func alterReferencedTables(alter *ast.AlterTableNode) []string {
	tables := make([]string, 0, len(alter.Operations))
	for _, op := range alter.Operations {
		table := ""
		switch o := op.(type) {
		case *ast.AddConstraintOperation:
			if o.Constraint != nil && o.Constraint.Reference != nil {
				table = o.Constraint.Reference.Table
			}
		case *ast.AddColumnOperation:
			if o.Column != nil && o.Column.ForeignKey != nil {
				table = o.Column.ForeignKey.Table
			}
		}
		if strings.TrimSpace(table) != "" {
			tables = append(tables, table)
		}
	}
	return tables
}

// nodeScopeReference is the reference a change is measured against, which is not
// always the object it names.
//
// A CREATE INDEX names its index bare in every dialect Ptah renders -- the
// index lands in its table's schema and the grammar has nowhere else to put it
// -- so measuring one by its own name puts every index in scope whatever schema
// its table lives in. `CREATE INDEX idx ON app.users (id)` was counted as a
// change under a run reviewing `public` (stokaro/ptah#1249).
//
// The table is the answer because it is where the index actually lives. A node
// with no table recorded keeps its own name, which is all there is left to
// measure -- and for a DROP INDEX that is not a fallback but the ordinary case:
// `DROP INDEX app.idx` names a schema on the index and no table at all, so the
// name is where the qualifier is and reading it is what puts the statement
// outside a run reviewing `public` (stokaro/ptah#1296). See
// [ast.DropIndexNode.Name] for why Table still comes first when it is there:
// MySQL, MariaDB, SQL Server and CockroachDB spell the same drop the other way
// round, naming the table and leaving the index bare.
func nodeScopeReference(node ast.Node, object string) string {
	switch n := node.(type) {
	case *ast.IndexNode:
		if table := strings.TrimSpace(n.Table); table != "" {
			return table
		}
	case *ast.DropIndexNode:
		if table := strings.TrimSpace(n.Table); table != "" {
			return table
		}
	case *ast.DropTriggerNode:
		if table := strings.TrimSpace(n.Table); table != "" {
			return table
		}
	}
	return object
}

// addNodeObject reports the object a CREATE (or GRANT) node adds, and the
// kind of object the change lands on. CREATE INDEX is handled by the caller,
// which also records the table the index is on.
func addNodeObject(node ast.Node) (object string, on objectKind, ok bool) {
	switch n := node.(type) {
	case *ast.CreateTableNode:
		return n.Name, kindTable, true
	case *ast.EnumNode:
		return n.Name, kindType, true
	case *ast.CreateTypeNode:
		return n.Name, kindType, true
	case *ast.CreateSequenceNode:
		return qualifiedName(n.Schema, n.Name), kindSequence, true
	case *ast.CreateDatabaseNode:
		return n.Name, kindSchema, true
	case *ast.CreateViewNode:
		return n.Name, kindView, true
	case *ast.CreateMaterializedViewNode:
		return n.Name, kindMaterializedView, true
	case *ast.CreateTriggerNode:
		return n.Name, kindTrigger, true
	case *ast.CreateFunctionNode:
		return n.Name, kindRoutine, true
	case *ast.CreatePolicyNode:
		return n.Name, kindPolicy, true
	case *ast.CreateRoleNode:
		return n.Name, kindRole, true
	case *ast.GrantPrivilegeNode:
		return n.ObjectName, kindPrivilege, true
	case *ast.RoutineNode:
		return n.Name, kindRoutine, true
	case *ast.OpaqueRoutineNode:
		// The one routine node with no name to give: it is the fallback the
		// parser preserves verbatim when no dialect path claimed the statement,
		// so there is nothing parsed to take a name from. The routine node
		// above does carry one, and returning "" for it handed the change
		// model a routine creation with no object name at all -- so a finding
		// about a routine could not say which routine (stokaro/ptah#1270).
		return "", kindRoutine, true
	default:
		return "", 0, false
	}
}

// dropNodeObject reports the object a DROP (or REVOKE) node removes, and the
// kind of object the change lands on. DROP TABLE is handled by the caller
// because it can name several tables at once, and DROP INDEX because the
// caller records the table the index is on.
func dropNodeObject(node ast.Node) (object string, on objectKind, ok bool) {
	switch n := node.(type) {
	case *ast.DropTypeNode:
		return n.Name, kindType, true
	case *ast.DropSequenceNode:
		return qualifiedName(n.Schema, n.Name), kindSequence, true
	case *ast.DropViewNode:
		return n.Name, kindView, true
	case *ast.DropMaterializedViewNode:
		return n.Name, kindMaterializedView, true
	case *ast.DropTriggerNode:
		return n.Name, kindTrigger, true
	case *ast.DropFunctionNode:
		return n.Name, kindRoutine, true
	case *ast.DropPolicyNode:
		return n.Name, kindPolicy, true
	case *ast.DropRoleNode:
		return n.Name, kindRole, true
	case *ast.RevokePrivilegeNode:
		return n.ObjectName, kindPrivilege, true
	default:
		return "", 0, false
	}
}

// dropNodeGuard reports a drop node written IF EXISTS, which the engine skips
// when the object is absent, and the folded reference of the table a trigger is
// dropped from where the statement names one, as PostgreSQL's DROP TRIGGER ...
// ON does.
func dropNodeGuard(node ast.Node) (guarded bool, parent string) {
	switch n := node.(type) {
	case *ast.DropTypeNode:
		return n.IfExists, ""
	case *ast.DropSequenceNode:
		return n.IfExists, ""
	case *ast.DropViewNode:
		return n.IfExists, ""
	case *ast.DropMaterializedViewNode:
		return n.IfExists, ""
	case *ast.DropTriggerNode:
		return n.IfExists, lintkit.NormalizeReference(n.Table)
	case *ast.DropFunctionNode:
		return n.IfExists, ""
	default:
		return false, ""
	}
}

// dropNodeCascades returns the folded reference of the sequence a DROP
// SEQUENCE ... CASCADE drops, which takes with it every column default that
// calls the sequence, and "" for any other drop.
func dropNodeCascades(node ast.Node) string {
	if n, ok := node.(*ast.DropSequenceNode); ok && n.Cascade {
		return lintkit.NormalizeReference(qualifiedName(n.Schema, n.Name))
	}
	return ""
}

// qualifiedName joins the schema a node keeps apart from its name back onto
// the name, so a sequence is named the way every other object is: an object
// measured by its bare name would be in every schema's scope at once.
func qualifiedName(schema, name string) string {
	if schema == "" {
		return name
	}
	return schema + "." + name
}

// wordSchemaChange returns the change a statement the parser cannot model
// makes, where the statement's words alone say which: an ALTER TYPE ... ADD
// VALUE or RENAME VALUE of a PostgreSQL enum ([lintkit.AlterEnumValue]). The
// parser reads no ALTER TYPE, and the community binary counts each of the two
// as one change to the type, which its dev database reads as an enum.
func wordSchemaChange(file *File, stmt Statement) (countedChange, bool) {
	value, ok := lintkit.AlterEnumValue(stmt.Words, stmt.sourceWords)
	if !ok {
		return countedChange{}, false
	}
	return countedChange{
		SchemaChange: SchemaChange{
			Version:        file.Version,
			File:           file.Path,
			StatementIndex: stmt.Index,
			Line:           stmt.Line,
			Kind:           SchemaChangeModify,
			Object:         value.Type.Name,
		},
		on:      kindType,
		guarded: value.IfNotExists,
	}, true
}

// modifyNodeObject reports the object an in-place ALTER node mutates, and the
// kind of object the change lands on. COMMENT ON is handled by the caller,
// which reads the kind of its target off the statement.
func modifyNodeObject(node ast.Node) (object string, on objectKind, ok bool) {
	switch n := node.(type) {
	case *ast.AlterTypeNode:
		return n.Name, kindType, true
	case *ast.AlterSequenceNode:
		return qualifiedName(n.Schema, n.Name), kindSequence, true
	case *ast.RefreshMaterializedViewNode:
		return n.Name, kindMaterializedView, true
	case *ast.AlterRoleNode:
		return n.Name, kindRole, true
	case *ast.AlterTableEnableRLSNode:
		return n.Table, kindRowSecurity, true
	case *ast.AlterTableDisableRLSNode:
		return n.Table, kindRowSecurity, true
	case *ast.AlterTableForceRLSNode:
		return n.Table, kindRowSecurity, true
	default:
		return "", 0, false
	}
}

func alterOperationChange(alter *ast.AlterTableNode, op ast.AlterOperation) (SchemaChangeKind, string) {
	switch o := op.(type) {
	case *ast.AddColumnOperation:
		return SchemaChangeAdd, columnName(o.Column)
	case *ast.DropColumnOperation:
		return SchemaChangeDrop, o.ColumnName
	case *ast.ModifyColumnOperation:
		return SchemaChangeModify, columnName(o.Column)
	case *ast.AlterGeneratedColumnExpressionOperation:
		return SchemaChangeModify, o.ColumnName
	case *ast.AddConstraintOperation:
		return SchemaChangeAdd, constraintName(o.Constraint)
	case *ast.DropConstraintOperation:
		return SchemaChangeDrop, o.ConstraintName
	case *ast.RenameColumnOperation:
		return SchemaChangeRename, o.OldName
	case *ast.ExtensionAlterOperation:
		return extensionOperationChange(alter, o)
	default:
		// Any other ALTER TABLE action still mutates the table.
		return SchemaChangeModify, alter.Name
	}
}

func columnName(column *ast.ColumnNode) string {
	if column == nil {
		return ""
	}
	return column.Name
}

func constraintName(constraint *ast.ConstraintNode) string {
	if constraint == nil {
		return ""
	}
	return constraint.Name
}

// A logical addition can have a behavioral execution risk. Do not derive these
// reporting categories from Effect, which serves the safety classifier.
// ownerStatementChange reports the change an owner's statement makes, as its
// payload reports it, such as the extension a PostgreSQL CREATE EXTENSION
// adds. A statement whose payload reports no named change contributes none,
// as an unmodeled statement does: it has no parent to fall back to.
func ownerStatementChange(node ast.Node) (SchemaChangeKind, string, bool) {
	statement, ok := node.(*ast.ExtensionStatement)
	if !ok || statement == nil || schemaext.ValidatePayload(statement.Payload) != nil {
		return "", "", false
	}
	reporter, ok := statement.Payload.(ast.ExtensionChangeReporter)
	if !ok {
		return "", "", false
	}
	change := reporter.SchemaChange()
	if strings.TrimSpace(change.Name) == "" {
		return "", "", false
	}
	switch change.Action {
	case ast.ExtensionAdd:
		return SchemaChangeAdd, change.Name, true
	case ast.ExtensionDrop:
		return SchemaChangeDrop, change.Name, true
	case ast.ExtensionModify:
		return SchemaChangeModify, change.Name, true
	case ast.ExtensionRename:
		return SchemaChangeRename, change.Name, true
	default:
		return "", "", false
	}
}

func extensionOperationChange(alter *ast.AlterTableNode, op *ast.ExtensionAlterOperation) (SchemaChangeKind, string) {
	if op == nil || schemaext.ValidatePayload(op.Payload) != nil {
		return SchemaChangeModify, alter.Name
	}
	reporter, ok := op.Payload.(ast.ExtensionChangeReporter)
	if !ok {
		return SchemaChangeModify, alter.Name
	}
	change := reporter.SchemaChange()
	if strings.TrimSpace(change.Name) == "" {
		return SchemaChangeModify, alter.Name
	}
	switch change.Action {
	case ast.ExtensionAdd:
		return SchemaChangeAdd, change.Name
	case ast.ExtensionDrop:
		return SchemaChangeDrop, change.Name
	case ast.ExtensionModify:
		return SchemaChangeModify, change.Name
	case ast.ExtensionRename:
		return SchemaChangeRename, change.Name
	default:
		return SchemaChangeModify, alter.Name
	}
}
