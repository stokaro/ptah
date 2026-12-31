package sqlschema

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/internal/columnkey"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlcheck"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/pgname"
)

// alterTarget is the table an ALTER TABLE names, found in this file or in an
// earlier file of the same document, together with the databases whose
// objects the statement may change.
//
// A schema directory, and a file with its imports, is one script run in order.
// So a later file may change what an earlier one declared: base is that
// earlier state, and a change to one of its objects is made to base in place.
// The objects this file adds stay in database, which is what the caller
// merges.
type alterTarget struct {
	written    string
	structName string
	qualified  string
	table      *schemamodel.Table
	databases  []*schemamodel.Database
	// sourcePlatform decides how a name the statement writes is read; see
	// [identifierPart]. A name already in the model was read that way once and
	// is compared as it is.
	sourcePlatform string
	// document is the document the statement belongs to, which answers what
	// the parse found that no node carries; see [Document.foreignKeyIndex].
	document *Document
	// statement is what the operations of the statement share. It is set by
	// [appendAlterTable] and never nil there.
	statement *alterStatement
	// keys are the indexes the document's server built for foreign keys; see
	// [keyIndex]. Set by [appendAlterTable] and never nil there.
	keys *keyIndexes
}

// alterStatement is what the operations of one ALTER TABLE share.
//
// A server decides some names once per statement rather than once per
// operation. The first unnamed foreign key takes its number from the keys the
// table held before the statement ran; see [mysqlname.NextForeignKeyNumber].
// The operations change the model one at a time, so by the second operation
// the model no longer says what the table held: a key the statement dropped is
// gone from it, and a key the statement named is in it, and the server counts
// the first and not the second.
type alterStatement struct {
	// nextForeignKey is the number the next unnamed foreign key of the
	// statement takes, on an engine [numbersForeignKeys] answers for.
	nextForeignKey int
	// nextCheck is the number the next unnamed CHECK of the statement takes
	// on MySQL. MySQL counts the CHECKs the table holds once the statement's
	// drops are made, and not the ones the statement adds under a name:
	// measured on 8.4.11 and 26.7.0, `ALTER TABLE s1 ADD CONSTRAINT s1_chk_5
	// CHECK (...), ADD CHECK (...)` names the second `s1_chk_1`, and `ALTER TABLE
	// s2 DROP CHECK s2_chk_3, ADD CHECK (...)` names it `s2_chk_1`.
	nextCheck uint32
	// checkNames are the CHECK names MariaDB's `CONSTRAINT_<n>` must avoid:
	// the table's once the statement's drops are made, and every name the
	// statement writes, before an unnamed CHECK or after it. Measured on
	// 11.8.9, `ALTER TABLE s1 ADD CHECK (...), ADD CONSTRAINT CONSTRAINT_1
	// CHECK (...)` names the first `CONSTRAINT_2`.
	checkNames []string
	// laterDrops are the constraint names the operations after the current
	// one drop. See [refuseCheckNameDroppedLater].
	laterDrops []string
	// laterColumns are the names the operations after the current one add or
	// rename columns to, which a key of the statement may name; see
	// [alterTarget.keyColumns].
	laterColumns []string
	// unindexed are the foreign keys an index drop of the statement left with
	// no index; see [alterTarget.refuseUnsupportedForeignKeys].
	unindexed []unindexedForeignKey
	// primaryKeyAdded reports that the statement added the primary key the
	// table holds; see [alterTarget.dropsNamedPrimaryKey].
	primaryKeyAdded bool
	// clause is the index a MySQL `ADD FOREIGN KEY name (columns)` clause
	// names, which the parser hands over as an operation of its own just
	// before the key's, until that key takes it.
	clause *schemamodel.Index
}

// newAlterStatement reads what the statement's operations share from the
// table before the first of them runs.
func newAlterStatement(target alterTarget, operations []ast.AlterOperation) *alterStatement {
	statement := &alterStatement{nextForeignKey: 1, nextCheck: 1}
	if target.table == nil {
		return statement
	}
	if !needsNameNumbers(operations) {
		return statement
	}
	if numbersForeignKeys(target.sourcePlatform) {
		statement.nextForeignKey = mysqlname.NextForeignKeyNumber(target.table.Name, target.foreignKeyNames())
	}
	if factsOf(target.sourcePlatform).checkNaming == "" {
		return statement
	}
	held := remainingCheckNames(tableCheckNames(target.databases, *target.table), operations, target.sourcePlatform)
	statement.nextCheck = mysqlname.NextCheckNumber(target.table.Name, held)
	statement.checkNames = slices.Concat(held, addedCheckNames(operations, target.sourcePlatform))
	return statement
}

// primaryKeyDropFirst returns operations in the order the server runs them
// where one of them drops the primary key the table holds, on an engine that
// drops it before it adds anything
// ([descriptor.Statements.PrimaryKeyDropRunsFirst]). Read as written, `ADD
// COLUMN c int PRIMARY KEY, DROP CONSTRAINT a_pkey` adds a second key, and the
// drop then takes the new key away.
//
// The other drops of the statement run in the same pass, in the order written.
// Measured on PostgreSQL 18, `ALTER COLUMN id DROP NOT NULL, DROP CONSTRAINT
// a_pkey` answers `column "id" is in a primary key`, and the other order leaves
// id nullable; `DROP CONSTRAINT u, DROP COLUMN b, DROP CONSTRAINT a_pkey` drops
// the column that u no longer holds. See [runsWithDrops].
//
// names reports whether a DROP CONSTRAINT names that key. The conversion
// answers it from the model and the follower of the stored names from the
// names the server holds, and both take the order from here, so they cannot
// disagree about what a statement leaves.
func primaryKeyDropFirst(operations []ast.AlterOperation, sourcePlatform string, names func(constraint string) bool) []ast.AlterOperation {
	statements := factsOf(sourcePlatform).statements
	if !statements.PrimaryKeyDropRunsFirst {
		return operations
	}
	dropsKey := func(operation ast.AlterOperation) bool {
		drop, ok := operation.(*ast.DropConstraintOperation)
		return ok && (drop.PrimaryKey || droppedConstraintKind(drop) == "" && names(drop.ConstraintName))
	}
	last := -1
	for i, operation := range operations {
		if dropsKey(operation) {
			last = i
		}
	}
	var drops, others []ast.AlterOperation
	for _, operation := range operations[:last+1] {
		if runsWithDrops(operation, statements) {
			drops = append(drops, operation)
			continue
		}
		others = append(others, operation)
	}
	return slices.Concat(drops, others, operations[last+1:])
}

// runsWithDrops reports a clause the server runs in the pass that drops the
// primary key: a DROP of a column, a constraint or an index, and an ALTER
// COLUMN that drops the column's NOT NULL, its expression or, where
// [descriptor.Statements.DefaultDropRunsFirst] holds, its default.
func runsWithDrops(operation ast.AlterOperation, statements descriptor.Statements) bool {
	switch typed := operation.(type) {
	case *ast.DropColumnOperation, *ast.DropConstraintOperation:
		return true
	case *ast.AlterColumnOperation:
		if typed.Action == ast.AlterColumnDropDefault {
			return statements.DefaultDropRunsFirst
		}
		return typed.Action == ast.AlterColumnDropNotNull || typed.Action == ast.AlterColumnDropExpression
	default:
		return false
	}
}

// laterColumnNames lists the names operations add columns under or rename
// columns to, as the read records them.
func laterColumnNames(operations []ast.AlterOperation, sourcePlatform string) []string {
	var names []string
	for _, operation := range operations {
		switch typed := operation.(type) {
		case *ast.AddColumnOperation:
			if typed.Column != nil {
				names = append(names, normalizeSQLIdentifier(sourcePlatform, typed.Column.Name))
			}
		case *ast.RenameColumnOperation:
			names = append(names, normalizeSQLIdentifier(sourcePlatform, typed.NewName))
		}
	}
	return names
}

// foreignKeyNames is every foreign key name the table holds: its table-level
// keys and the keys its columns declare.
func (t alterTarget) foreignKeyNames() []string {
	var names []string
	for _, database := range t.databases {
		for _, constraint := range database.Constraints {
			if isForeignKey(constraint) && constraint.Table == t.qualified {
				names = append(names, constraint.Name)
			}
		}
		for _, field := range database.Fields {
			if field.Foreign != "" && field.StructName == t.structName {
				names = append(names, field.ForeignKeyName)
			}
		}
	}
	return names
}

// findAlterTarget looks the table up in database, then in base.
//
// The table is found by the name the statement resolves to, and its columns and
// constraints through the struct name that table carries. A struct name derived
// from the statement's own spelling is not an identity: it camel-cases and
// singularizes, so matched by it, `ALTER TABLE docs` changes a table created
// as "Docs", a statement PostgreSQL refuses (stokaro/ptah#3642).
func findAlterTarget(database, base *schemamodel.Database, written, sourcePlatform string) (alterTarget, bool) {
	target := alterTarget{
		written:        written,
		qualified:      normalizeSQLTableReference(sourcePlatform, written),
		databases:      []*schemamodel.Database{database},
		sourcePlatform: sourcePlatform,
	}
	if base != nil {
		target.databases = append(target.databases, base)
	}
	if table := resolveTable(target.databases, target.qualified, sourcePlatform); table != nil {
		target.table = table
		target.structName = table.StructName
		target.qualified = table.QualifiedName()
		return target, true
	}
	return target, false
}

func undeclaredTableError(written, clause string) error {
	return undeclared(fmt.Errorf("%w: ALTER TABLE %s %s names a table this schema does not declare",
		ErrUnmodeledStatement, written, clause))
}

// undeclared marks err, the refusal of a statement that changes an object the
// document and what was read before it do not declare, as
// [sqlext.ErrUndeclared], keeping its text.
func undeclared(err error) error {
	return undeclaredError{err: err}
}

// undeclaredError is a refusal [undeclared] marked.
type undeclaredError struct {
	err error
}

func (e undeclaredError) Error() string { return e.err.Error() }

func (e undeclaredError) Unwrap() []error { return []error{e.err, sqlext.ErrUndeclared} }

// field returns the table's column that name reaches, or nil. See
// [resolveColumn].
func (t alterTarget) field(name string) *schemamodel.Field {
	return resolveColumn(t.databases, t.structName, name, t.sourcePlatform)
}

// reachesColumn reports whether a column name another declaration of the
// table records reaches column, by the rule [alterTarget.field] used to reach
// column itself.
func (t alterTarget) reachesColumn(name, column string) bool {
	_, names := tableColumns(t.databases, t.structName)
	index := resolveDeclaredName(t.sourcePlatform, name, names)
	return index >= 0 && names[index] == column
}

// reachesTable reports whether a table name another declaration records
// reaches the target table, by the rule [findAlterTarget] used to reach it.
func (t alterTarget) reachesTable(name string) bool {
	if name == "" {
		return false
	}
	table := resolveTable(t.databases, normalizeSQLTableReference("", name), t.sourcePlatform)
	return table != nil && table.QualifiedName() == t.qualified
}

// ownsIndex reports whether index belongs to the table; see [indexOwner].
func (t alterTarget) ownsIndex(index schemamodel.Index) bool {
	owner := indexOwner(t.databases, index, t.sourcePlatform)
	return owner != nil && owner.QualifiedName() == t.qualified
}

// indexOwner returns the table index belongs to, looking in each database in
// order, or nil. Every index the reader records names its table, and belongs
// to the table that name reaches by the rule [findAlterTarget] uses; one that
// does not is matched by the struct name an ALTER TABLE ... ADD INDEX gives
// it, or by its bare table name.
//
// It is the one answer to whose index this is, for a statement that names the
// table, which asks whether the table owns the index, and for one that names
// only the index, which asks for its table.
func indexOwner(databases []*schemamodel.Database, index schemamodel.Index, sourcePlatform string) *schemamodel.Table {
	name := index.TableName
	if name == "" {
		for _, database := range databases {
			for i := range database.Tables {
				if index.StructName != "" && database.Tables[i].StructName == index.StructName {
					return &database.Tables[i]
				}
			}
		}
		name = index.StructName
	}
	if name == "" {
		return nil
	}
	return resolveTable(databases, normalizeSQLTableReference("", name), sourcePlatform)
}

// isPrimaryKeyColumn reports whether the column belongs to the table's primary
// key, declared on the column or on the table.
func (t alterTarget) isPrimaryKeyColumn(field *schemamodel.Field) bool {
	return field.Primary || slices.Contains(t.table.PrimaryKey, field.Name)
}

// applyAlterColumn applies one ALTER COLUMN action to the column it names.
func applyAlterColumn(target alterTarget, operation *ast.AlterColumnOperation) error {
	field := target.field(operation.ColumnName)
	if field == nil {
		return fmt.Errorf("ALTER TABLE %s ALTER COLUMN %s names a column the table does not declare",
			target.written, operation.ColumnName)
	}
	switch operation.Action {
	case ast.AlterColumnSetType, ast.AlterColumnSetDefault, ast.AlterColumnDropDefault, ast.AlterColumnDropNotNull:
		// Each of these changes what a serial type builds, not the type.
		if err := target.expandSerialColumn(field, operation); err != nil {
			return err
		}
	}
	switch operation.Action {
	case ast.AlterColumnSetDefault:
		field.Default, field.DefaultSet, field.DefaultExpr = "", false, ""
		if operation.Default != nil && operation.Default.HasLiteral() {
			field.Default, field.DefaultSet = operation.Default.Value, true
		} else if operation.Default != nil {
			field.DefaultExpr = operation.Default.Expression
		}
	case ast.AlterColumnDropDefault:
		field.Default, field.DefaultSet, field.DefaultExpr = "", false, ""
	case ast.AlterColumnDropExpression:
		if !strings.EqualFold(field.GeneratedKind, "STORED") && field.GeneratedKind != "" || field.GeneratedExpression == "" {
			return fmt.Errorf("ALTER TABLE %s ALTER COLUMN %s DROP EXPRESSION requires a stored generated column",
				target.written, operation.ColumnName)
		}
		field.GeneratedExpression, field.GeneratedKind = "", ""
	case ast.AlterColumnSetNotNull:
		return applySetNotNull(target, field, operation)
	case ast.AlterColumnDropNotNull:
		// PostgreSQL 18.6: `column "id" is in a primary key`.
		if target.isPrimaryKeyColumn(field) {
			return fmt.Errorf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL: the column is in the primary key",
				target.written, operation.ColumnName)
		}
		field.Nullable = true
		field.NotNullConstraintName = ""
	case ast.AlterColumnSetType:
		return applySetType(target, field, operation)
	case ast.AlterColumnAddIdentity:
		return applyAddIdentity(target, field, operation)
	default:
		return fmt.Errorf("%w: ALTER TABLE %s ALTER COLUMN %s %s",
			ErrUnmodeledStatement, target.written, operation.ColumnName, operation.Action)
	}
	return nil
}

// applySetNotNull makes a column NOT NULL, under the name the statement states.
//
// Measured on PostgreSQL 18.6 for `ADD CONSTRAINT name NOT NULL column`: a column NOT
// NULL under another name answers `cannot create not-null constraint`, the name it
// holds changes nothing, and a name another constraint of the table holds answers
// `already exists`.
func applySetNotNull(target alterTarget, field *schemamodel.Field, operation *ast.AlterColumnOperation) error {
	if operation.NotNullConstraintName == "" {
		field.Nullable = false
		return nil
	}
	name := normalizeSQLIdentifier(target.sourcePlatform, operation.NotNullConstraintName)
	held := field.NotNullConstraintName
	if held == "" {
		held = pgname.NotNull(target.table.Name, field.Name)
	}
	switch {
	case (!field.Nullable || target.isPrimaryKeyColumn(field)) && name != held:
		return fmt.Errorf("ALTER TABLE %s ADD CONSTRAINT %s NOT NULL %s: the column is NOT NULL under another name",
			target.written, operation.NotNullConstraintName, operation.ColumnName)
	case field.Nullable && target.holdsConstraint(name):
		return fmt.Errorf("ALTER TABLE %s ADD CONSTRAINT %s NOT NULL %s: another constraint of the table holds the name",
			target.written, operation.NotNullConstraintName, operation.ColumnName)
	}
	field.Nullable = false
	field.NotNullConstraintName = name
	return nil
}

// applyModifyColumn applies a whole new column definition: MySQL's MODIFY, or
// SQL Server's ALTER COLUMN.
//
// The two mean different things. MODIFY replaces the definition, so what it
// does not restate is gone, as on the server. SQL Server's ALTER COLUMN states
// the type, nullability and collation and leaves the default alone, because a
// default there is a constraint of its own.
//
// A key is not part of the definition MODIFY replaces; see
// [alterTarget.keepColumnKey].
func applyModifyColumn(
	database *schemamodel.Database, target alterTarget, operation *ast.ModifyColumnOperation, sourcePlatform string,
) error {
	if operation.Column == nil {
		return fmt.Errorf("ALTER TABLE %s MODIFY carries no column", target.written)
	}
	field := target.field(operation.Column.Name)
	if field == nil {
		return fmt.Errorf("ALTER TABLE %s MODIFY %s names a column the table does not declare",
			target.written, operation.Column.Name)
	}
	replacement := fieldFromColumn(operation.Column, target.structName, sourcePlatform)
	if replacement.Primary {
		if err := target.claimPrimaryKey("MODIFY " + operation.Column.Name + " PRIMARY KEY"); err != nil {
			return err
		}
	}
	_, columns := tableColumns(target.databases, target.structName)
	if err := refuseMySQLColumnCheckReference(replacement, columns, target); err != nil {
		return err
	}
	if factsOf(sourcePlatform).columns.AlterColumnKeepsRest {
		field.Type = replacement.Type
		field.Nullable = replacement.Nullable
		field.Collate = replacement.Collate
		return nil
	}
	if replacement.Primary || replacement.Unique {
		// The server drops the index of the column's foreign key when it builds
		// the new one, before it names it.
		target.releaseKeyIndexes(ascending([]string{field.Name}))
	}
	replacement.Primary = replacement.Primary || field.Primary
	replacement.RenamedFrom = field.RenamedFrom
	target.keepColumnKey(database, field, &replacement)
	if isMySQLFamily(sourcePlatform) {
		if err := target.keepModifiedColumnConstraints(database, field, &replacement); err != nil {
			return err
		}
	}
	*field = replacement
	return nil
}

// keepModifiedColumnConstraints keeps the foreign key and MySQL's numbered
// CHECK when MODIFY replaces a column. MariaDB replaces its column CHECK.
func (t alterTarget) keepModifiedColumnConstraints(database *schemamodel.Database, field, replacement *schemamodel.Field) error {
	if replacement.Check != "" {
		if err := nameAddedMySQLFamilyCheck(&replacement.CheckName, replacement, t); err != nil {
			return err
		}
	}
	if factsOf(t.sourcePlatform).checkNaming == descriptor.CheckNamingTableNumbered && field.Check != "" {
		constraint, _ := movedColumnConstraint(*t.table, field, field.CheckName)
		database.Constraints = append(database.Constraints, constraint)
	}
	if replacement.Foreign == "" {
		replacement.Foreign, replacement.ForeignKeyName = field.Foreign, field.ForeignKeyName
		replacement.OnDelete, replacement.OnUpdate = field.OnDelete, field.OnUpdate
		replacement.Deferrable, replacement.Initially = field.Deferrable, field.Initially
		replacement.ForeignKeyMatch, replacement.ForeignKeyNotEnforced = field.ForeignKeyMatch, field.ForeignKeyNotEnforced
	}
	return nil
}

// keepColumnKey carries the own UNIQUE of a column that MODIFY rewrites onto
// the definition that replaces it, on MySQL and MariaDB.
//
// Measured on MySQL 8.4.11 and 26.7.0 and MariaDB 11.8.9 and 12.3.3 against
// Atlas CE v1.3.0, the server reads UNIQUE in MODIFY as a request for a new
// key, not as part of the column (stokaro/ptah#3875):
//
//   - `x int UNIQUE`, then `MODIFY x bigint`, keeps the key `x`.
//   - `x int UNIQUE`, then `MODIFY x bigint UNIQUE`, adds a second key over x,
//     `x_2`, named as [columnkey.Name] names a key whose name is held.
//
// So a column keeps its own key when the definition omits UNIQUE, and a
// definition that restates it on a column that has one adds a UNIQUE
// constraint under the name the server gives the new key. A column without a
// key of its own takes one.
func (t alterTarget) keepColumnKey(database *schemamodel.Database, field, replacement *schemamodel.Field) {
	if !factsOf(t.sourcePlatform).indexNaming.UniqueIsIndex || !field.Unique {
		return
	}
	if replacement.Unique {
		// The column's own key still holds its name here, so the new key
		// takes the next one.
		name, _ := columnkey.Name(t.sourcePlatform, t.table.Name, field.Name, func(name string) bool {
			return t.keyNameHeld(name, nil)
		})
		database.Constraints = append(database.Constraints, schemamodel.Constraint{
			StructName: t.structName,
			Name:       name,
			Type:       "UNIQUE",
			Table:      normalizeSQLTableReference("", t.qualified),
			Columns:    []string{field.Name},
		})
	}
	replacement.Unique = true
}

// refuseMySQLColumnCheckReference refuses, for MySQL, the CHECK on a column
// ALTER TABLE adds or modifies when it names another column of the table, as
// MySQL refuses it; see [mysqlcheck.OtherColumn]. columns are the table's
// columns, the one written here included. The parser refuses the same CHECK in
// CREATE TABLE, where the whole table is in the statement.
func refuseMySQLColumnCheckReference(field schemamodel.Field, columns []string, target alterTarget) error {
	if !factsOf(target.sourcePlatform).columns.CheckOwnColumnOnly || field.Check == "" {
		return nil
	}
	if other, found := mysqlcheck.OtherColumn(field.Name, field.Check, columns); found {
		return fmt.Errorf("ALTER TABLE %s: %w", target.written, mysqlcheck.Refusal(field.Name, other))
	}
	return nil
}

// applyDropColumn removes a column nothing else in the schema refers to, and
// the sequences it owns.
//
// PostgreSQL drops an index or a table constraint on the column with it, and
// refuses a column another table's foreign key references. A schema file that
// keeps those objects declared would render them over a column it no longer
// has, so a column something still refers to is refused, and the message names
// the object to drop first. PostgreSQL also drops the foreign key the column
// itself carries, and another server keeps the column for it; see
// [descriptor.Statements.ForeignKeyBlocksDropColumn]. A sequence the column
// owns goes with it, measured on PostgreSQL 16.16, 17.11 and 18.6; kept, it is
// planned back with an owner the table no longer has. So does the index the
// server built for a foreign key that is gone; see
// [alterTarget.dropFromKeyIndexes].
func applyDropColumn(target alterTarget, operation *ast.DropColumnOperation) error {
	if operation.Cascade {
		return fmt.Errorf(
			"ALTER TABLE %s DROP COLUMN %s CASCADE also drops the objects that depend on the column, "+
				"which a schema file does not list; drop them by name",
			target.written, operation.ColumnName)
	}
	field := target.field(operation.ColumnName)
	if field == nil {
		if operation.IfExists {
			return nil
		}
		return fmt.Errorf("ALTER TABLE %s DROP COLUMN %s names a column the table does not declare",
			target.written, operation.ColumnName)
	}
	if field.RenamedFrom != "" {
		return fmt.Errorf("%w: ALTER TABLE %s DROP COLUMN %s discards an %s declaration",
			ptaherr.ErrUnsupportedFeature, target.written, operation.ColumnName, renameDirective)
	}
	if target.isPrimaryKeyColumn(field) {
		return fmt.Errorf("ALTER TABLE %s DROP COLUMN %s: the column is in the primary key",
			target.written, operation.ColumnName)
	}
	reference := columnReference(target, field.Name)
	if reference == "" && field.Foreign != "" && factsOf(target.sourcePlatform).statements.ForeignKeyBlocksDropColumn {
		reference = "foreign key constraint " + cmp.Or(field.ForeignKeyName, "(unnamed)")
	}
	if reference != "" {
		return fmt.Errorf("ALTER TABLE %s DROP COLUMN %s: %s still refers to the column",
			target.written, operation.ColumnName, reference)
	}
	name := field.Name
	target.dropFromKeyIndexes(name)
	target.updateColumnGrants(name, "")
	delete(target.document.serialSequences, serialColumn{table: target.structName, column: name})
	for _, database := range target.databases {
		database.Sequences = slices.DeleteFunc(database.Sequences, func(sequence schemamodel.Sequence) bool {
			return target.ownsSequence(sequence, field)
		})
		database.Constraints = slices.DeleteFunc(database.Constraints, func(constraint schemamodel.Constraint) bool {
			if !target.promotedColumnUnique(constraint, name) {
				return false
			}
			delete(target.document.columnUniqueKeys, columnKeyName{target.structName, constraint.Name})
			return true
		})
	}
	for _, database := range target.databases {
		database.Fields = slices.DeleteFunc(database.Fields, func(candidate schemamodel.Field) bool {
			return candidate.StructName == target.structName && candidate.Name == name
		})
	}
	return nil
}

// ownsSequence reports whether column, a column of the table, owns sequence,
// by the lookup [ownerOf] states.
func (t alterTarget) ownsSequence(sequence schemamodel.Sequence, column *schemamodel.Field) bool {
	table, owner := ownerOf(t.databases, sequence, t.sourcePlatform)
	return table != nil && table.QualifiedName() == t.qualified && owner == column
}

// applyRenameColumn renames a column, and the primary key's list and the
// owner of each sequence the column owns with it.
//
// Anything else that names the column -- an index, a constraint, an expression,
// another table's foreign key -- refuses the rename. PostgreSQL follows the
// rename in each of them; a schema file keeps their text, which would then name
// a column that no longer exists. An index the server built for a foreign key
// has no text in the file, so it follows the rename; see
// [alterTarget.renameInKeyIndexes]. A sequence's owner is a name the model holds,
// not text, so it follows the rename as the server's does, measured on
// PostgreSQL 16.16, 17.11 and 18.6; left as it is, the plan gives the sequence
// back to the column's old name, which the server refuses.
func applyRenameColumn(target alterTarget, operation *ast.RenameColumnOperation) error {
	field := target.field(operation.OldName)
	if field == nil {
		return fmt.Errorf("ALTER TABLE %s RENAME COLUMN %s names a column the table does not declare",
			target.written, operation.OldName)
	}
	if target.field(operation.NewName) != nil {
		return fmt.Errorf("ALTER TABLE %s RENAME COLUMN %s TO %s: the table already declares %s",
			target.written, operation.OldName, operation.NewName, operation.NewName)
	}
	var reference string
	if expressionMentions(target, field.Check, field.Name) {
		reference = fmt.Sprintf("check constraint on column %s", field.Name)
	} else {
		reference = columnReference(target, field.Name)
	}
	if reference != "" {
		return fmt.Errorf(
			"ALTER TABLE %s RENAME COLUMN %s: %s names the column, and a schema file keeps its text; "+
				"declare the column under its new name",
			target.written, operation.OldName, reference)
	}
	oldName, newName := field.Name, normalizeSQLIdentifier(target.sourcePlatform, operation.NewName)
	keyName := ""
	if field.Unique && field.UniqueExpr == "" {
		taken := columnkey.Taken(target.sourcePlatform, target.databases, *target.table)
		keyName, _ = columnkey.Name(target.sourcePlatform, target.table.Name, field.Name, taken)
	}
	target.updateColumnGrants(oldName, newName)
	target.keepSerialSequence(field, newName)
	target.renameInKeyIndexes(oldName, newName)
	var owned []*schemamodel.Sequence
	for _, database := range target.databases {
		for i := range database.Sequences {
			if target.ownsSequence(database.Sequences[i], field) {
				owned = append(owned, &database.Sequences[i])
			}
		}
		for i := range database.Constraints {
			constraint := &database.Constraints[i]
			if target.promotedColumnUnique(*constraint, oldName) {
				constraint.Columns = []string{newName}
			}
		}
	}
	field.Name = newName
	if keyName != "" {
		target.keyAsConstraint(target.databases[0], field, keyName)
	}
	for _, sequence := range owned {
		sequence.OwnedBy = ownerReference(target.table.Name, newName)
	}
	for i, column := range target.table.PrimaryKey {
		if column == oldName {
			target.table.PrimaryKey[i] = newName
		}
	}
	for i := range target.table.PrimaryKeyParts {
		if target.table.PrimaryKeyParts[i].Name == oldName {
			target.table.PrimaryKeyParts[i].Name = newName
		}
	}
	// A key an earlier operation of the statement added under the new name.
	field.Primary = field.Primary || slices.Equal(target.table.PrimaryKey, []string{newName})
	return nil
}

// columnReference names the first object other than the column itself and the
// table's primary key that refers to column, or returns "".
//
// A name in another declaration refers to column when it reaches column by the
// rule the ALTER TABLE used to reach it, [resolveDeclaredName]. Compared
// exactly, SQLite's `CHECK (length(note) > 0)` lets `DROP COLUMN Note`
// through, a statement SQLite refuses, and the render keeps a CHECK over a
// column the document no longer declares.
//
// Expressions are searched for identifier tokens. An index the server built for
// a foreign key has no text in the file, and it follows its column through a
// rename and a drop, so it keeps neither; see [alterTarget.renameInKeyIndexes]
// and [alterTarget.dropFromKeyIndexes].
func columnReference(target alterTarget, column string) string {
	if reference := tableFacetColumnReference(target, column); reference != "" {
		return reference
	}
	for _, database := range target.databases {
		if reference := ownedConstraintColumnReference(target, database, column); reference != "" {
			return reference
		}
		for _, constraint := range database.Constraints {
			if target.promotedColumnUnique(constraint, column) {
				continue
			}
			if reference := constraintColumnReference(target, constraint, column); reference != "" {
				return reference
			}
		}
		for _, index := range database.Indexes {
			if target.ownsIndex(index) && !target.keys.isDeclaredKeyIndex(target.qualified, index.Name) && indexMentions(target, index, column) {
				return fmt.Sprintf("index %s", index.Name)
			}
		}
		for _, field := range database.Fields {
			if reference := fieldColumnReference(target, field, column); reference != "" {
				return reference
			}
		}
		if reference := queryColumnReference(target, database, column); reference != "" {
			return reference
		}
	}
	return ""
}

type columnKeyName struct{ table, name string }

// An inline UNIQUE still follows its own column after the reader moves it
// to a named table constraint to keep the key's established name.
func (t alterTarget) promotedColumnUnique(constraint schemamodel.Constraint, column string) bool {
	return t.ownsUniqueConstraint(constraint, constraint.Name) && len(constraint.Columns) == 1 &&
		t.document.columnUniqueKeys[columnKeyName{t.structName, constraint.Name}] &&
		t.reachesColumn(constraint.Columns[0], column)
}

func (t alterTarget) renamePromotedColumnKey(from, to string) {
	old := columnKeyName{t.structName, from}
	if t.document.columnUniqueKeys[old] {
		delete(t.document.columnUniqueKeys, old)
		t.document.columnUniqueKeys[columnKeyName{t.structName, to}] = true
	}
}

func constraintColumnReference(target alterTarget, constraint schemamodel.Constraint, column string) string {
	name := constraint.Name
	if name == "" {
		name = "(unnamed)"
	}
	reaches := func(name string) bool { return target.reachesColumn(name, column) }
	if constraint.StructName == target.structName &&
		(slices.ContainsFunc(constraint.Columns, reaches) || slices.ContainsFunc(constraint.IncludeColumns, reaches) ||
			expressionMentions(target, constraint.CheckExpression, column)) {
		return fmt.Sprintf("%s constraint %s", strings.ToLower(constraint.Type), name)
	}
	if strings.EqualFold(constraint.Type, "FOREIGN KEY") &&
		target.reachesTable(constraint.ForeignTable) &&
		slices.ContainsFunc(constraint.ForeignColumnsOrDefault(), reaches) {
		return fmt.Sprintf("the foreign key %s of %s", name, constraint.Table)
	}
	return ""
}

func indexMentions(target alterTarget, index schemamodel.Index, column string) bool {
	for _, element := range index.Fields {
		if target.reachesColumn(element, column) || expressionMentions(target, element, column) {
			return true
		}
	}
	for _, part := range index.Parts {
		if target.reachesColumn(part.Name, column) || expressionMentions(target, part.Expr, column) {
			return true
		}
	}
	return slices.ContainsFunc(index.IncludeColumns, func(name string) bool { return target.reachesColumn(name, column) }) ||
		expressionMentions(target, index.Condition, column)
}

func fieldColumnReference(target alterTarget, field schemamodel.Field, column string) string {
	if field.StructName == target.structName && field.Name != column &&
		(expressionMentions(target, field.Check, column) ||
			expressionMentions(target, field.GeneratedExpression, column) ||
			expressionMentions(target, field.DefaultExpr, column)) {
		return fmt.Sprintf("column %s", field.Name)
	}
	if field.Foreign == "" {
		return ""
	}
	open := strings.Index(field.Foreign, "(")
	if open < 0 || !strings.HasSuffix(field.Foreign, ")") {
		return ""
	}
	// Foreign holds names the read already folded, so they are not folded
	// again; they are resolved as any other name the table's declarations
	// record.
	if !target.reachesTable(field.Foreign[:open]) {
		return ""
	}
	for referenced := range strings.SplitSeq(field.Foreign[open+1:len(field.Foreign)-1], ",") {
		if target.reachesColumn(normalizeSQLIdentifier("", strings.TrimSpace(referenced)), column) {
			return fmt.Sprintf("the foreign key on column %s", field.Name)
		}
	}
	return ""
}

// expressionMentions reports whether expression contains, quoted or not, an
// identifier that reaches column. An expression is SQL as written, so each
// token is read the way the source dialect reads a name.
func expressionMentions(target alterTarget, expression, column string) bool {
	if expression == "" || column == "" {
		return false
	}
	options := dialectlexer.Options(target.sourcePlatform)
	options.DoubleQuotedNames = !factsOf(target.sourcePlatform).doubleQuotedStrings
	scan := lexer.NewLexerWithOptions(expression, options)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type == lexer.TokenIdentifier && target.reachesColumn(normalizeSQLIdentifier(target.sourcePlatform, token.Value), column) {
			return true
		}
	}
	return false
}

// applyDropConstraint removes the constraint an ALTER TABLE ... DROP names.
//
// A name is matched within the kind the statement drops: a table constraint
// or index, the primary key, and the foreign key and CHECK a column carries. A
// column's own UNIQUE is found by the name the server gives it, as the
// comparison finds it; see [alterTarget.columnWithKey]. `DROP INDEX b` on
// MySQL and MariaDB and `DROP CONSTRAINT c_b_key` on PostgreSQL drop the key
// of `b int UNIQUE`, and the column is no longer UNIQUE. Any other name no
// declaration gave -- the one a server generates for an unnamed constraint --
// is not in the model, so dropping it is refused rather than guessed at,
// unless the statement says IF EXISTS. A foreign key is also found by the name
// [alterTarget.foreignKeyReached] answers, where no constraint has the name as
// written.
func applyDropConstraint(target alterTarget, operation *ast.DropConstraintOperation) error {
	if !operation.PrimaryKey && !operation.ForeignKey && !operation.Check && !operation.Unique {
		if holder, ref, found := target.ownedConstraint(normalizeSQLIdentifier(target.sourcePlatform, operation.ConstraintName)); found {
			holder.FeatureObjects = holder.FeatureObjects.Without(ref)
			delete(target.document.comments, ref.Key())
			return nil
		}
	}
	if operation.PrimaryKey {
		if len(target.table.PrimaryKey) == 0 && !target.hasPrimaryField() {
			return fmt.Errorf("ALTER TABLE %s DROP PRIMARY KEY: the table declares no primary key", target.written)
		}
		target.clearPrimaryKey()
		return nil
	}
	name := normalizeSQLIdentifier(target.sourcePlatform, operation.ConstraintName)
	kind := droppedConstraintKind(operation)
	target.rememberDropped(name, kind)
	if operation.ForeignKey {
		if target.removeForeignKey(name) {
			target.keepKeyIndexes(name)
			return nil
		}
	} else if key := kind == "" && target.holdsForeignKey(name); target.removeNamedConstraint(name, kind) {
		if key {
			target.keepKeyIndexes(name)
		}
		if operation.Unique {
			target.keys.forget(target.qualified, name)
			target.noteUnindexedForeignKeys(operation.ConstraintName)
		}
		return nil
	}
	// DROP FOREIGN KEY and DROP CHECK name no unique key; the servers answer
	// that the key does not exist.
	if !operation.ForeignKey && !operation.Check {
		if field := target.columnWithKey(name); field != nil {
			field.Unique = false
			target.noteUnindexedForeignKeys(operation.ConstraintName)
			return nil
		}
	}
	if target.dropForeignKeyReached(name, kind) {
		return nil
	}
	if operation.IfExists {
		return nil
	}
	return fmt.Errorf(
		"ALTER TABLE %s DROP CONSTRAINT %s names a constraint this schema does not declare by that name",
		target.written, operation.ConstraintName)
}

// droppedConstraintKind identifies a named drop that selects one kind of
// constraint. DROP INDEX selects UNIQUE constraints as well as indexes.
func droppedConstraintKind(operation *ast.DropConstraintOperation) string {
	switch {
	case operation.ForeignKey:
		return "FOREIGN KEY"
	case operation.Check:
		return "CHECK"
	case operation.Unique:
		return "UNIQUE"
	default:
		return ""
	}
}

// applyRenameConstraint renames a constraint the schema declares by name,
// including a column's NOT NULL, or a column's own UNIQUE by the name the
// server gives it; see [alterTarget.nameColumnKey].
func applyRenameConstraint(database *schemamodel.Database, target alterTarget, operation *ast.RenameConstraintOperation) error {
	from, to := normalizeSQLIdentifier(target.sourcePlatform, operation.From),
		normalizeSQLIdentifier(target.sourcePlatform, operation.To)
	if holder, ref, found := target.ownedConstraint(from); found {
		return target.renameOwnedConstraint(holder, ref, to)
	}
	if target.renameNamedConstraint(from, to) {
		return nil
	}
	if field := target.columnWithKey(from); field != nil {
		return target.nameColumnKey(database, field, operation.To, "RENAME CONSTRAINT "+operation.From)
	}
	return fmt.Errorf(
		"ALTER TABLE %s RENAME CONSTRAINT %s names a constraint this schema does not declare by that name",
		target.written, operation.From)
}

// applyRenameIndex renames an index of the table, as MySQL and MariaDB read
// `RENAME {INDEX | KEY} old TO new`: an index the table declares, a UNIQUE
// constraint, which is an index there, or a column's own UNIQUE by the name
// the server gives it; see [alterTarget.nameColumnKey].
//
// A name the table's indexes already hold is refused, as the servers refuse it
// with `ERROR 1061 (42000): Duplicate key name`, and so is a name the table
// has no index under.
func applyRenameIndex(database *schemamodel.Database, target alterTarget, operation *ast.RenameIndexOperation) error {
	from, to := normalizeSQLIdentifier(target.sourcePlatform, operation.From),
		normalizeSQLIdentifier(target.sourcePlatform, operation.To)
	clause := "RENAME INDEX " + operation.From
	field := target.columnWithKey(from)
	if !target.renamesIndex(from) && field == nil {
		return fmt.Errorf("ALTER TABLE %s %s names an index this schema does not declare by that name",
			target.written, clause)
	}
	if target.keyNameHeld(to, field) {
		return fmt.Errorf("ALTER TABLE %s %s TO %s: the table already holds a key named %s",
			target.written, clause, operation.To, to)
	}
	if field != nil {
		return target.nameColumnKey(database, field, operation.To, clause)
	}
	target.renameIndex(from, to)
	return nil
}

// columnWithKey answers the column of the table whose own UNIQUE the server
// names name, or nil.
//
// The model keeps no name for a column's own key, so the name is derived the
// way the comparison derives it, from the names the schema read so far holds;
// see [columnkey.Name] and [columnkey.Taken]. So `b int UNIQUE` is found under
// `b` on MySQL and MariaDB, or `b_2` where another key of the table holds `b`,
// and under `c_b_key` on PostgreSQL. A dialect whose naming is not measured
// answers nil.
func (t alterTarget) columnWithKey(name string) *schemamodel.Field {
	if t.table == nil || !columnkey.Named(t.sourcePlatform) {
		return nil
	}
	taken := columnkey.Taken(t.sourcePlatform, t.databases, *t.table)
	for _, database := range t.databases {
		for i := range database.Fields {
			field := &database.Fields[i]
			if field.StructName != t.structName || !field.Unique || strings.TrimSpace(field.UniqueExpr) != "" {
				continue
			}
			own, _ := columnkey.Name(t.sourcePlatform, t.table.Name, field.Name, taken)
			if columnkey.Same(t.sourcePlatform, own, name) {
				return field
			}
		}
	}
	return nil
}

// keyNameHeld reports whether name is a name the column's own key cannot
// take: one [columnkey.Taken] counts, or the own key of a column other than
// except.
func (t alterTarget) keyNameHeld(name string, except *schemamodel.Field) bool {
	if t.table == nil {
		return false
	}
	if columnkey.Taken(t.sourcePlatform, t.databases, *t.table)(name) {
		return true
	}
	held := t.columnWithKey(name)
	return held != nil && held != except
}

// nameColumnKey gives a column's own UNIQUE the name to, written as the
// statement wrote it. The model keeps no name on the column, so the key
// becomes a UNIQUE constraint of that name over the column, which is what the
// server holds once the key is renamed, and the column is no longer UNIQUE
// itself. A name another key holds is refused, as the servers refuse it.
func (t alterTarget) nameColumnKey(database *schemamodel.Database, field *schemamodel.Field, to, clause string) error {
	name := normalizeSQLIdentifier(t.sourcePlatform, to)
	if t.keyNameHeld(name, field) {
		return fmt.Errorf("ALTER TABLE %s %s TO %s: the table already holds a key named %s",
			t.written, clause, to, name)
	}
	t.keyAsConstraint(database, field, name)
	return nil
}

// keyAsConstraint turns the own UNIQUE of field into a UNIQUE constraint of
// the table named name, over the column. The caller has settled that the name
// is free.
func (t alterTarget) keyAsConstraint(database *schemamodel.Database, field *schemamodel.Field, name string) {
	field.Unique = false
	if t.document.columnUniqueKeys == nil {
		t.document.columnUniqueKeys = make(map[columnKeyName]bool)
	}
	t.document.columnUniqueKeys[columnKeyName{t.structName, name}] = true
	database.Constraints = append(database.Constraints, schemamodel.Constraint{
		StructName: t.structName,
		Name:       name,
		Type:       "UNIQUE",
		Table:      normalizeSQLTableReference("", t.qualified),
		Columns:    []string{field.Name},
	})
}

// renamesIndex reports whether the table declares an index, or a UNIQUE
// constraint, named name.
func (t alterTarget) renamesIndex(name string) bool {
	for _, database := range t.databases {
		if slices.ContainsFunc(database.Indexes, func(index schemamodel.Index) bool {
			return t.ownsIndex(index) && sameIndexName(t.sourcePlatform, index.Name, name)
		}) || slices.ContainsFunc(database.Constraints, func(constraint schemamodel.Constraint) bool {
			return t.ownsUniqueConstraint(constraint, name)
		}) {
			return true
		}
	}
	return false
}

// applyIndexVisibility shows or hides an index the schema declares by name.
// A UNIQUE constraint of that name is an index on the MySQL family, where the
// statement is read, and it becomes the unique index the server holds, which
// is where the model keeps visibility. A name the table holds no index under
// is refused, as the servers refuse it.
func applyIndexVisibility(target alterTarget, operation *ast.AlterIndexVisibilityOperation) error {
	name := normalizeSQLIdentifier(target.sourcePlatform, operation.IndexName)
	if target.setIndexVisibility(name, operation.Invisible) {
		return nil
	}
	return fmt.Errorf("ALTER TABLE %s ALTER INDEX %s names an index this schema does not declare by that name",
		target.written, operation.IndexName)
}

// setIndexVisibility sets the visibility of the index or UNIQUE constraint
// named name, and reports whether the table has one.
func (t alterTarget) setIndexVisibility(name string, invisible bool) bool {
	for _, database := range t.databases {
		for i := range database.Indexes {
			if t.ownsIndex(database.Indexes[i]) && database.Indexes[i].Name == name {
				database.Indexes[i].Invisible = invisible
				return true
			}
		}
		for i, constraint := range database.Constraints {
			if !t.ownsUniqueConstraint(constraint, name) {
				continue
			}
			database.Constraints = slices.Delete(database.Constraints, i, i+1)
			database.Indexes = append(database.Indexes, schemamodel.Index{
				Name:       constraint.Name,
				StructName: t.structName,
				Fields:     slices.Clone(constraint.Columns),
				Unique:     true,
				Invisible:  invisible,
				TableName:  t.qualified,
			})
			return true
		}
	}
	return false
}

// renameIndex renames the index, or the UNIQUE constraint, of the table named
// from.
func (t alterTarget) renameIndex(from, to string) {
	for _, database := range t.databases {
		for i := range database.Indexes {
			if t.ownsIndex(database.Indexes[i]) && sameIndexName(t.sourcePlatform, database.Indexes[i].Name, from) {
				database.Indexes[i].Name = to
				return
			}
		}
		for i := range database.Constraints {
			if t.ownsUniqueConstraint(database.Constraints[i], from) {
				t.renamePromotedColumnKey(database.Constraints[i].Name, to)
				database.Constraints[i].Name = to
				return
			}
		}
	}
}

// ownsUniqueConstraint reports whether constraint is a UNIQUE of the table
// named name.
func (t alterTarget) ownsUniqueConstraint(constraint schemamodel.Constraint, name string) bool {
	return constraint.StructName == t.structName && strings.EqualFold(constraint.Type, "UNIQUE") &&
		sameIndexName(t.sourcePlatform, constraint.Name, name)
}

func (t alterTarget) hasPrimaryField() bool {
	for _, field := range t.fields() {
		if field.Primary {
			return true
		}
	}
	return false
}

func needsNameNumbers(ops []ast.AlterOperation) bool {
	for _, op := range ops {
		switch a := op.(type) {
		case *ast.AddColumnOperation:
			if a.Column != nil && (a.Column.ForeignKey != nil || a.Column.Check != "") {
				return true
			}
		case *ast.AddConstraintOperation:
			if a.Constraint != nil && a.Constraint.Type != ast.PrimaryKeyConstraint {
				return true
			}
		default:
			return true
		}
	}
	return false
}

func (t alterTarget) clearPrimaryKey() {
	keepNotNull := factsOf(t.sourcePlatform).primaryKeyLeavesNotNull
	for _, database := range t.databases {
		for i := range database.Fields {
			field := &database.Fields[i]
			if field.StructName != t.structName {
				continue
			}
			if keepNotNull && t.isPrimaryKeyColumn(field) {
				field.Nullable = false
			}
			field.Primary = false
		}
	}
	t.table.PrimaryKey, t.table.PrimaryKeyName = nil, ""
	t.table.PrimaryKeyParts, t.table.PrimaryKeyInclude = nil, nil
	t.table.PrimaryKeyDeferrable, t.table.PrimaryKeyInitially = false, ""
	t.table.PrimaryKeyWithoutOverlaps = false
	t.table.PrimaryKeyMethod = ""
	t.table.PrimaryKeyComment = ""
	t.table.PrimaryKeyFacets = schemaext.Facets{}
}

// removeNamedConstraint removes the object that carries name, and reports
// whether there was one.
func (t alterTarget) removeNamedConstraint(name, kind string) bool {
	if kind == "" && t.dropsNamedPrimaryKey(name) {
		t.clearPrimaryKey()
		return true
	}
	for _, database := range t.databases {
		before := len(database.Constraints) + len(database.Indexes)
		database.Constraints = slices.DeleteFunc(database.Constraints, func(constraint schemamodel.Constraint) bool {
			if !t.matchesNamedConstraint(constraint, name, kind) {
				return false
			}
			if constraint.Type == "UNIQUE" {
				delete(t.document.columnUniqueKeys, columnKeyName{t.structName, constraint.Name})
			}
			return true
		})
		if kind == "UNIQUE" {
			database.Indexes = slices.DeleteFunc(database.Indexes, func(index schemamodel.Index) bool {
				return t.ownsIndex(index) && sameIndexName(t.sourcePlatform, index.Name, name)
			})
		}
		if len(database.Constraints)+len(database.Indexes) != before {
			return true
		}
		for i := range database.Fields {
			field := &database.Fields[i]
			if field.StructName != t.structName {
				continue
			}
			if t.removeFieldConstraint(field, name, kind) {
				return true
			}
		}
	}
	return false
}

func (t alterTarget) removeFieldConstraint(field *schemamodel.Field, name, kind string) bool {
	if kind == "" && field.Foreign != "" && field.ForeignKeyName == name {
		field.Foreign, field.ForeignKeyName, field.OnDelete, field.OnUpdate = "", "", "", ""
		field.Deferrable, field.Initially = false, ""
		field.ForeignKeyMatch, field.ForeignKeyNotEnforced = "", false
		return true
	}
	if kind == "" && field.DefaultConstraintName == name {
		field.Default, field.DefaultSet, field.DefaultExpr, field.DefaultConstraintName = "", false, "", ""
		return true
	}
	if kind != "UNIQUE" && field.Check != "" && sameIndexName(t.sourcePlatform, field.CheckName, name) {
		field.Check, field.CheckName, field.CheckNotEnforced = "", "", false
		return true
	}
	return false
}

func (t alterTarget) renameFieldConstraint(field *schemamodel.Field, from, to string) bool {
	if field.Foreign != "" && field.ForeignKeyName == from {
		field.ForeignKeyName = to
		return true
	}
	if field.DefaultConstraintName == from {
		field.DefaultConstraintName = to
		return true
	}
	if field.Check != "" && sameIndexName(t.sourcePlatform, field.CheckName, from) {
		field.CheckName = to
		return true
	}
	if !field.Nullable && field.NotNullConstraintName == from {
		field.NotNullConstraintName = to
		return true
	}
	return false
}

// dropsNamedPrimaryKey reports whether a DROP CONSTRAINT of name drops the
// table's primary key. On an engine that runs the drop first, a key the same
// statement adds is not there to drop: PostgreSQL 18 answers `constraint "p" of
// relation "t" does not exist` to `ADD CONSTRAINT p PRIMARY KEY (b), DROP
// CONSTRAINT p`, and keeps the new key where the drop says IF EXISTS.
func (t alterTarget) dropsNamedPrimaryKey(name string) bool {
	if t.statement.primaryKeyAdded && factsOf(t.sourcePlatform).statements.PrimaryKeyDropRunsFirst {
		return false
	}
	return t.hasNamedPrimaryKey(name)
}

func (t alterTarget) hasNamedPrimaryKey(name string) bool {
	return hasPrimaryKey(t.databases, *t.table) && sameIndexName(t.sourcePlatform, primaryKeyIndexName(*t.table, t.sourcePlatform), name)
}

func (t alterTarget) matchesNamedConstraint(constraint schemamodel.Constraint, name, kind string) bool {
	return constraint.StructName == t.structName && (kind == "" || strings.EqualFold(constraint.Type, kind)) &&
		(constraint.Name == name || constraint.Type == "CHECK" && sameIndexName(t.sourcePlatform, constraint.Name, name) ||
			kind == "UNIQUE" && t.ownsUniqueConstraint(constraint, name))
}

// applyValidateConstraint validates a CHECK or foreign key the schema declares
// by name. One added NOT VALID becomes validated. One written on a column, or
// added without the clause, is validated already, and the server takes the
// statement and changes nothing. A name the table holds no CHECK or foreign
// key under is refused, as the server refuses it.
func applyValidateConstraint(target alterTarget, operation *ast.ValidateConstraintOperation) error {
	name := normalizeSQLIdentifier(target.sourcePlatform, operation.ConstraintName)
	if target.validateNamedConstraint(name) {
		return nil
	}
	return fmt.Errorf(
		"ALTER TABLE %s VALIDATE CONSTRAINT %s names no CHECK or foreign key this schema declares by that name",
		target.written, operation.ConstraintName)
}

// applyDisableConstraint disables a CHECK or foreign key the schema declares
// by name on its table. One written on a column is refused, since a column's
// CHECK or reference has no room for the state: written as a constraint of the
// table, it takes it. A name the table holds no such constraint under is
// refused, as the server refuses it.
func applyDisableConstraint(target alterTarget, operation *ast.DisableConstraintOperation) error {
	name := normalizeSQLIdentifier(target.sourcePlatform, operation.ConstraintName)
	switch target.disableNamedConstraint(name) {
	case constraintOnTable:
		return nil
	case constraintOnColumn:
		return fmt.Errorf(
			"ALTER TABLE %s NOCHECK CONSTRAINT %s names a constraint written on a column; write it as a constraint of the table",
			target.written, operation.ConstraintName)
	default:
		return fmt.Errorf(
			"ALTER TABLE %s NOCHECK CONSTRAINT %s names no CHECK or foreign key this schema declares by that name",
			target.written, operation.ConstraintName)
	}
}

// constraintPlace is where a schema declares the constraint a statement names.
type constraintPlace int

const (
	constraintMissing constraintPlace = iota
	constraintOnTable
	constraintOnColumn
)

// disableNamedConstraint disables the table's CHECK or foreign key named
// name, and reports where the schema declares it.
func (t alterTarget) disableNamedConstraint(name string) constraintPlace {
	for _, database := range t.databases {
		for i := range database.Constraints {
			constraint := &database.Constraints[i]
			if constraint.StructName != t.structName || constraint.Name != name {
				continue
			}
			if strings.EqualFold(constraint.Type, "CHECK") || strings.EqualFold(constraint.Type, "FOREIGN KEY") {
				constraint.Disabled = true
				return constraintOnTable
			}
		}
		for _, field := range database.Fields {
			if field.StructName == t.structName &&
				((field.Foreign != "" && field.ForeignKeyName == name) || (field.Check != "" && field.CheckName == name)) {
				return constraintOnColumn
			}
		}
	}
	return constraintMissing
}

// applyAlterConstraint changes when a foreign key the schema declares by name is
// checked. A property the statement leaves out keeps its value, and a key made
// not deferrable loses its timing, as the server records it. A name the table
// holds no foreign key under is refused, as the server refuses it.
func applyAlterConstraint(target alterTarget, operation *ast.AlterConstraintOperation) error {
	name := normalizeSQLIdentifier(target.sourcePlatform, operation.ConstraintName)
	if target.alterForeignKeyDeferral(name, operation) {
		return nil
	}
	return fmt.Errorf(
		"ALTER TABLE %s ALTER CONSTRAINT %s names no foreign key this schema declares by that name",
		target.written, operation.ConstraintName)
}

// alterForeignKeyDeferral applies the deferral change to the foreign key named
// name, and reports whether the table has one.
func (t alterTarget) alterForeignKeyDeferral(name string, operation *ast.AlterConstraintOperation) bool {
	for _, database := range t.databases {
		for i := range database.Constraints {
			constraint := &database.Constraints[i]
			if constraint.StructName == t.structName && constraint.Name == name &&
				strings.EqualFold(constraint.Type, "FOREIGN KEY") {
				after := changedDeferral(deferralState{constraint.Deferrable, constraint.Initially}, operation)
				constraint.Deferrable, constraint.Initially = after.deferrable, after.initially
				return true
			}
		}
		for i := range database.Fields {
			field := &database.Fields[i]
			if field.StructName == t.structName && field.Foreign != "" && field.ForeignKeyName == name {
				after := changedDeferral(deferralState{field.Deferrable, field.Initially}, operation)
				field.Deferrable, field.Initially = after.deferrable, after.initially
				return true
			}
		}
	}
	return false
}

// deferralState is when a foreign key is checked: whether the check may be put
// off, and the default timing of a key that may.
type deferralState struct {
	deferrable bool
	initially  string
}

// changedDeferral returns the state a key has after the operation, given the one
// it had. A property the operation leaves out keeps its value, and a key that is
// not deferrable has no timing.
func changedDeferral(before deferralState, operation *ast.AlterConstraintOperation) deferralState {
	after := before
	if operation.Deferrable != nil {
		after.deferrable = *operation.Deferrable
	}
	if operation.Initially != "" {
		after.initially = operation.Initially
	}
	if !after.deferrable {
		after.initially = ""
	}
	return after
}

// validateNamedConstraint marks the CHECK or foreign key named name validated,
// and reports whether the table has one.
func (t alterTarget) validateNamedConstraint(name string) bool {
	for _, database := range t.databases {
		for i := range database.Constraints {
			constraint := &database.Constraints[i]
			if constraint.StructName != t.structName || constraint.Name != name {
				continue
			}
			if strings.EqualFold(constraint.Type, "CHECK") || strings.EqualFold(constraint.Type, "FOREIGN KEY") {
				constraint.NotValid = false
				return true
			}
		}
		for _, field := range database.Fields {
			if field.StructName != t.structName {
				continue
			}
			if (field.Foreign != "" && field.ForeignKeyName == name) || (field.Check != "" && field.CheckName == name) {
				return true
			}
		}
	}
	return false
}

// renameNamedConstraint renames the object that carries from, and reports
// whether there was one.
func (t alterTarget) renameNamedConstraint(from, to string) bool {
	if t.hasNamedPrimaryKey(from) {
		t.table.PrimaryKeyName = to
		return true
	}
	for _, database := range t.databases {
		for i := range database.Constraints {
			if t.matchesNamedConstraint(database.Constraints[i], from, "") {
				if database.Constraints[i].Type == "UNIQUE" {
					t.renamePromotedColumnKey(from, to)
				}
				database.Constraints[i].Name = to
				return true
			}
		}
		for i := range database.Fields {
			field := &database.Fields[i]
			if field.StructName != t.structName {
				continue
			}
			if t.renameFieldConstraint(field, from, to) {
				return true
			}
		}
	}
	return false
}

// Shift only the target's field slots. A schema directory can keep columns
// of one table in both the current document and the earlier declarations.
func (t alterTarget) positionColumn(op ast.AlterOperation) error {
	var position ast.ColumnPosition
	var column *ast.ColumnNode
	switch change := op.(type) {
	case *ast.AddColumnOperation:
		position, column = change.Position, change.Column
	case *ast.ModifyColumnOperation:
		position, column = change.Position, change.Column
	}
	if column == nil || position == (ast.ColumnPosition{}) {
		return nil
	}
	fields := t.fields()
	source := slices.Index(fields, t.field(column.Name))
	if source < 0 {
		return fmt.Errorf("cannot position unknown column %s on %s", column.Name, t.written)
	}
	dest := 0
	if !position.First {
		after := slices.Index(fields, t.field(position.After))
		if after < 0 || after == source {
			return fmt.Errorf("cannot place %s after %s on %s", column.Name, position.After, t.written)
		}
		dest = after
		if source > after {
			dest++
		}
	}
	value := *fields[source]
	for source < dest {
		*fields[source] = *fields[source+1]
		source++
	}
	for source > dest {
		*fields[source] = *fields[source-1]
		source--
	}
	*fields[dest] = value
	return nil
}
