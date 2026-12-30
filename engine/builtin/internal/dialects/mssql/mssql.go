// Package mssql renders Ptah AST nodes to Microsoft SQL Server T-SQL DDL.
package mssql

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/internal/grantrefusal"
	"ptah.run/engine/builtin/internal/dialects/internal/viewbody"
	"ptah.run/engine/builtin/internal/dialects/internal/viewrefusal"
	"ptah.run/internal/mssqlkey"
	"ptah.run/internal/mssqlplacement"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/internal/sqlservername"
	"ptah.run/internal/sqlservertype"
	"ptah.run/internal/tableref"
	"ptah.run/internal/triggerdef"
)

const DialectName = platform.SQLServer

type Renderer struct {
	w    bufwriter.Writer
	caps capability.Capabilities
	// sink receives a record for each declaration this target does not emit.
	// A nil sink drops what it is given, so a render nobody asked to report
	// costs nothing.
	sink *renderdiag.Sink
}

// ReportOmissionsTo directs this renderer's omission records to sink.
//
// The ordered-render path builds a renderer per statement, so the sink outlives
// the renderer rather than the other way round; that is what lets one report
// span a schema without any state surviving a statement.
func (r *Renderer) ReportOmissionsTo(sink *renderdiag.Sink) {
	r.sink = sink
}

func New() *Renderer {
	return NewWithCapabilities(capability.SQLServer2022())
}

// NewWithCapabilities constructs a SQL Server renderer for a concrete server
// capability set. The set is cloned so later caller mutations cannot change
// rendering behavior (stokaro/ptah#916).
func NewWithCapabilities(caps capability.Capabilities) *Renderer {
	return &Renderer{caps: caps}
}

func (r *Renderer) capabilities() capability.Capabilities { return r.caps }

func (r *Renderer) Dialect() string { return DialectName }

func (r *Renderer) GetDialect() string { return r.Dialect() }

func (r *Renderer) Reset() { r.w.Reset() }

func (r *Renderer) Output() string { return r.w.Output() }

func (r *Renderer) GetOutput() string { return r.Output() }

func (r *Renderer) Render(node ast.Node) (string, error) {
	r.Reset()
	if err := node.Accept(r); err != nil {
		return "", err
	}
	return r.Output(), nil
}

func (r *Renderer) renderCreateSchema(node *ast.CreateSchemaNode) error {
	// Only the MySQL family has a schema-level character set and collation, so
	// a declared one reaches the output nowhere here.
	r.sink.RecordLostProperty(renderdiag.SchemaKind, node.Name, renderdiag.CharsetProperty, node.Charset)
	r.sink.RecordLostProperty(renderdiag.SchemaKind, node.Name, renderdiag.CollateProperty, node.Collate)
	// Every SQL Server database holds dbo, and a description opens with it, so it
	// takes a statement only to carry a comment.
	if node.Name == defaultSchema && node.Comment == "" {
		return nil
	}
	if !node.IfNotExists {
		r.w.WriteLinef("CREATE SCHEMA %s;", escapeIdentifier(node.Name))
		if node.Comment != "" {
			r.w.WriteLinef("EXEC sp_addextendedproperty %s;", schemaCommentArguments(node.Name, node.Comment))
		}
		return nil
	}
	r.w.WriteLinef("IF SCHEMA_ID(%s) IS NULL", sqlserverexec.UnicodeLiteral(node.Name))
	r.w.WriteLinef("    EXEC(%s);", sqlserverexec.UnicodeLiteral("CREATE SCHEMA "+escapeIdentifier(node.Name)))
	if node.Comment != "" {
		// A schema this statement finds keeps its comment, which adding a
		// property would refuse; the comparison plans a change to it.
		r.w.WriteLinef("IF NOT EXISTS (SELECT 1 FROM sys.extended_properties WHERE class = 3 AND major_id = SCHEMA_ID(%s) "+
			"AND minor_id = 0 AND name = %s)", sqlserverexec.UnicodeLiteral(node.Name), sqlserverexec.UnicodeLiteral(commentPropertyName))
		r.w.WriteLinef("    EXEC sp_addextendedproperty %s;", schemaCommentArguments(node.Name, node.Comment))
	}
	return nil
}

// schemaCommentArguments addresses the comment of a schema, as a list of string
// literals: @level0name is a sysname, so bracket quoting would address a schema
// literally called `[app]`. A drop passes no comment.
func schemaCommentArguments(schema, comment string) string {
	arguments := []string{"@name = " + sqlserverexec.UnicodeLiteral(commentPropertyName)}
	if comment != "" {
		arguments = append(arguments, "@value = "+sqlserverexec.UnicodeLiteral(comment))
	}
	arguments = append(arguments, "@level0type = N'SCHEMA'", "@level0name = "+sqlserverexec.UnicodeLiteral(schema))
	return strings.Join(arguments, ", ")
}

func (r *Renderer) renderCreateDatabase(node *ast.CreateDatabaseNode) error {
	if node.IfNotExists {
		r.w.WriteLinef("IF DB_ID(%s) IS NULL", sqlserverexec.UnicodeLiteral(node.Name))
		r.w.WriteLinef("    CREATE DATABASE %s;", escapeIdentifier(node.Name))
		return nil
	}
	r.w.WriteLinef("CREATE DATABASE %s;", escapeIdentifier(node.Name))
	return nil
}

// namedColumnCheck gives an unnamed column CHECK the name the comparison will
// look for.
//
// SQL Server names an inline CHECK itself -- `CK__orders__status__571DF1D5`,
// with is_system_named = 1 -- and the hash is per database. The comparison
// looks for the convention an unnamed column check carries everywhere else,
// `<table>_<column>_check`, so the first read-back after CREATE TABLE
// disagreed with the declaration and the next apply renamed the constraint.
// The schema converged, but only on the second run (stokaro/ptah#1716).
//
// A declaration that names its own check keeps that name; only the unnamed
// case is filled in.
func namedColumnCheck(table string, column *ast.ColumnNode) *ast.ColumnNode {
	if column == nil || column.Check == "" || column.CheckName != "" {
		return column
	}
	named := *column
	named.CheckName = unquoteIdentifier(tableLeafName(table)) + "_" + column.Name + "_check"
	return &named
}

// primaryKeyName is the name a primary key nobody named goes by on table,
// as [sqlservername.PrimaryKey] derives it from the table's bare name.
func primaryKeyName(table string) string {
	return sqlservername.PrimaryKey(unquoteIdentifier(tableLeafName(table)))
}

// namedKey gives an unnamed primary key its name.
func namedKey(table string, constraint *ast.ConstraintNode) *ast.ConstraintNode {
	if constraint == nil || constraint.Name != "" || constraint.Type != ast.PrimaryKeyConstraint {
		return constraint
	}
	named := *constraint
	named.Name = primaryKeyName(table)
	return &named
}

// namedTableKey gives an unnamed primary key of a created table its name,
// except a key whose name the server chose ([ast.CreateTableNode.PrimaryKeyServerNamed]),
// which is written as it was declared, with none.
func namedTableKey(table *ast.CreateTableNode, constraint *ast.ConstraintNode) *ast.ConstraintNode {
	if table.PrimaryKeyServerNamed {
		return constraint
	}
	return namedKey(table.Name, constraint)
}

// renderCreatedColumn writes a column of a created table as [renderColumnOf]
// does, except the primary key of a table whose key name the server chose
// ([ast.CreateTableNode.PrimaryKeyServerNamed]), which is written with no name.
func renderCreatedColumn(table *ast.CreateTableNode, column *ast.ColumnNode) (string, error) {
	var tableKeyColumns []string
	if column != nil && column.GeneratedExpression != "" {
		key := slices.IndexFunc(table.Constraints, func(constraint *ast.ConstraintNode) bool {
			return constraint != nil && constraint.Type == ast.PrimaryKeyConstraint
		})
		if key >= 0 {
			tableKeyColumns = table.Constraints[key].Columns
		}
	}
	if table.PrimaryKeyServerNamed {
		return renderColumn(column, tableKeyColumns)
	}
	return renderColumnOf(table.Name, column, tableKeyColumns)
}

// renderColumnOf writes a column of a table, with the name of the primary key it declares.
func renderColumnOf(table string, column *ast.ColumnNode, tableKeyColumns []string) (string, error) {
	line, err := renderColumn(column, tableKeyColumns)
	if err != nil || column == nil || !column.Primary {
		return line, err
	}
	return strings.Replace(line, " PRIMARY KEY", " CONSTRAINT "+escapeIdentifier(primaryKeyName(table))+" PRIMARY KEY", 1), nil
}

// tableLeafName drops the schema qualifier, so a table in a named schema gets
// the same check name it would get in the default one.
func tableLeafName(table string) string {
	parts := splitQualifiedIdentifier(table)
	if len(parts) == 0 {
		return table
	}
	return parts[len(parts)-1]
}

func (r *Renderer) renderCreateTable(node *ast.CreateTableNode) error {
	// T-SQL has no trailing table-option clause, so every option the author
	// declared is dropped here. It was dropped before this line too; what is
	// new is that the loss is now reported rather than silent.
	r.sink.RecordDroppedTableOptions(node.Name, node.Options)
	for _, column := range node.Columns {
		r.recordColumnOmissions(node.Name, column)
	}
	if node.SelectBody != "" {
		return unsupportedFeaturef("CREATE TABLE AS SELECT is not supported")
	}
	if node.IfNotExists {
		r.w.WriteLinef("IF OBJECT_ID(%s, 'U') IS NULL", sqlserverexec.UnicodeLiteral(node.Name))
	}
	r.w.WriteLinef("CREATE TABLE %s (", escapeQualifiedIdentifier(node.Name))

	lines := make([]string, 0, len(node.Columns)+len(node.Constraints))
	for _, column := range node.Columns {
		line, err := renderCreatedColumn(node, namedColumnCheck(node.Name, column))
		if err != nil {
			return fmt.Errorf("render column %s: %w", column.Name, err)
		}
		lines = append(lines, line)
	}
	for _, constraint := range node.Constraints {
		line, err := renderConstraint(namedTableKey(node, constraint))
		if err != nil {
			return fmt.Errorf("render constraint: %w", err)
		}
		if line != "" {
			lines = append(lines, line)
		}
	}
	for i, line := range lines {
		if i == len(lines)-1 {
			r.w.WriteLine(line)
			continue
		}
		r.w.WriteLinef("%s,", line)
	}
	r.w.Write(")")
	clause, err := placementClause(node.Facets)
	if err != nil {
		return fmt.Errorf("table %s: %w", node.Name, err)
	}
	r.w.Write(clause)
	// The author's own raw tail closes the statement (stokaro/ptah#2590).
	r.writeCustomSQL(node)
	r.w.WriteLine(";")
	return r.writeCreatedComments(node)
}

// writeCreatedComments writes the comments of a table it just created, and of its
// columns, as extended properties. T-SQL has no comment clause, so a comment left
// out here arrives only with the next plan, and a description of a database would
// not carry it at all. A table the statement found keeps the comment it holds,
// which adding a property would refuse; the comparison plans a change to it.
func (r *Renderer) writeCreatedComments(node *ast.CreateTableNode) error {
	object := "OBJECT_ID(" + sqlserverexec.UnicodeLiteral(node.Name) + ")"
	write := func(column, comment, minor string) error {
		if comment == "" {
			return nil
		}
		if node.IfNotExists {
			r.w.WriteLinef("IF NOT EXISTS (SELECT 1 FROM sys.extended_properties WHERE class = 1 AND major_id = %s "+
				"AND minor_id = %s AND name = %s)", object, minor, sqlserverexec.UnicodeLiteral(commentPropertyName))
		}
		return r.writeSetComment(node.Name, &ast.SetCommentOperation{Column: column, Comment: comment})
	}
	if err := write("", node.Comment, "0"); err != nil {
		return err
	}
	for _, column := range node.Columns {
		minor := "COLUMNPROPERTY(" + object + ", " + sqlserverexec.UnicodeLiteral(column.Name) + ", 'ColumnId')"
		if err := write(column.Name, column.Comment, minor); err != nil {
			return err
		}
	}
	return nil
}

// writeCustomSQL writes the raw SQL tail the author attached to CREATE TABLE,
// preceded by one space, and writes nothing for a table declaring none.
//
// The text is emitted verbatim. Ptah does not parse it, so there is nothing to
// validate it against and nothing to normalize -- see
// [ptah.run/core/ast.CreateTableNode.CustomSQL].
func (r *Renderer) writeCustomSQL(node *ast.CreateTableNode) {
	if custom := strings.TrimSpace(node.CustomSQL); custom != "" {
		r.w.Write(" " + custom)
	}
}

func (r *Renderer) renderAlterTable(node *ast.AlterTableNode) error {
	for _, operation := range node.Operations {
		switch op := operation.(type) {
		case *ast.AddColumnOperation:
			r.recordColumnOmissions(node.Name, op.Column)
			line, err := renderColumnOf(node.Name, op.Column, nil)
			if err != nil {
				return fmt.Errorf("render added column %s: %w", op.Column.Name, err)
			}
			r.w.WriteLinef("ALTER TABLE %s ADD %s;", escapeQualifiedIdentifier(node.Name), strings.TrimSpace(line))
		case *ast.AddConstraintOperation:
			if err := r.writeAddConstraint(node.Name, op); err != nil {
				return err
			}
		case *ast.DropConstraintOperation:
			r.writeDropConstraint(node.Name, op)
		case *ast.ValidateConstraintOperation, *ast.DisableConstraintOperation:
			r.renderConstraintState(node.Name, op)
		case *ast.DropColumnOperation:
			r.w.WriteLinef("ALTER TABLE %s DROP COLUMN %s;",
				escapeQualifiedIdentifier(node.Name),
				escapeIdentifier(op.ColumnName),
			)
		case *ast.ModifyColumnOperation:
			line, err := renderColumnForAlter(op.Column)
			if err != nil {
				return fmt.Errorf("render modified column %s: %w", op.Column.Name, err)
			}
			r.w.WriteLinef("ALTER TABLE %s ALTER COLUMN %s;", escapeQualifiedIdentifier(node.Name), line)
		case *ast.AlterColumnOperation:
			if err := r.writeAlterColumn(node.Name, op); err != nil {
				return err
			}
		case *ast.RenameColumnOperation:
			// No capability gate: sp_rename IS the SQL Server rename, and it
			// is what capability.RenameColumnClause being false on every SQL
			// Server line records -- `ALTER TABLE ... RENAME COLUMN` is
			// "Incorrect syntax near 'RENAME'" on 15.0, 16.0 and 17.0 alike,
			// so there is no arm where the clause becomes the right emission
			// (stokaro/ptah#916).
			r.w.WriteLine(sqlserverexec.Rename{
				Name:    append(nameParts(node.Name), op.OldName),
				NewName: op.NewName,
				Type:    sqlserverexec.RenameColumn,
			}.Statement())
		case *ast.RenameConstraintOperation:
			// A constraint is an object of the table's schema, so its name is
			// qualified by that schema alone. Measured on SQL Server 2025:
			// EXEC sp_rename N'[dbo].[rich_pkey]', N'rich_pk', N'OBJECT'
			// renames a primary key and the index that backs it.
			r.w.WriteLine(sqlserverexec.Rename{
				Name:    append(schemaParts(node.Name), op.From),
				NewName: op.To,
				Type:    sqlserverexec.RenameObject,
			}.Statement())
		case *ast.RenameTableOperation:
			// OBJECT, because sp_rename without a type looks the name up as a
			// user data type first, and refuses the rename as ambiguous when
			// a type shares the table's name. Measured on SQL Server 2025.
			r.w.WriteLine(sqlserverexec.Rename{
				Name:    nameParts(node.Name),
				NewName: op.NewName,
				Type:    sqlserverexec.RenameObject,
			}.Statement())
		case *ast.SetCommentOperation:
			if err := r.writeSetComment(node.Name, op); err != nil {
				return err
			}
		default:
			return unsupportedFeaturef("unsupported alter table operation %T", operation)
		}
	}
	return nil
}

// writeDropConstraint writes the statement that drops the constraint op
// names from table: by a lookup of its name where the server chose it
// ([generatedDrop]), and by its name otherwise.
func (r *Renderer) writeDropConstraint(table string, op *ast.DropConstraintOperation) {
	if drop, ok := generatedDrop(table, op); ok {
		r.w.WriteLine(drop.Statement())
		return
	}
	// SQL Server has one spelling for every constraint kind, so
	// op.ForeignKey and op.Check -- which a planner sets for targets
	// that need MySQL's dedicated clauses -- are deliberately ignored
	// here. The guard is not: it is ACCEPTED on every supported line,
	// and dropping it turned a re-runnable statement into one that
	// fails the second time (stokaro/ptah#916).
	guard := ""
	if op.IfExists && r.capabilities().Has(capability.DropConstraintIfExists) {
		guard = "IF EXISTS "
	}
	r.w.WriteLinef("ALTER TABLE %s DROP CONSTRAINT %s%s;",
		escapeQualifiedIdentifier(table),
		guard,
		escapeIdentifier(op.ConstraintName),
	)
}

// generatedDrop is the lookup that drops the constraint op names, when the
// server chose that name and op says enough to find the constraint without
// it: a primary key, which a table holds one of, a CHECK by its definition
// as the database holds it, or a foreign key by its columns and the table it
// references. Another database holding the same table gave the constraint
// another name, so a drop by the name read here fails there with
// error 3728 (stokaro/ptah#7378). The name read here still finds the
// constraint where it was added back under that name, as a down migration
// adds it, and the twins op counts bound how many the lookup may find. ok is
// false for a constraint the drop names.
func generatedDrop(table string, op *ast.DropConstraintOperation) (sqlserverexec.GeneratedDrop, bool) {
	if !op.GeneratedName {
		return sqlserverexec.GeneratedDrop{}, false
	}
	drop := sqlserverexec.GeneratedDrop{Table: nameParts(table), Name: op.ConstraintName}
	switch {
	case op.PrimaryKey:
		drop.PrimaryKey = true
		return drop, true
	case op.Unique && len(op.Columns) > 0:
		drop.Unique, drop.Columns = true, slices.Clone(op.Columns)
		return drop, true
	case op.CheckExpression != "":
		drop.Definition = op.CheckExpression
	case op.ForeignKey && len(op.Columns) > 0 && op.ForeignTable != "":
		drop.Columns, drop.Referenced = slices.Clone(op.Columns), nameParts(op.ForeignTable)
	default:
		return sqlserverexec.GeneratedDrop{}, false
	}
	if op.TwinState {
		drop.State = &sqlserverexec.ConstraintState{Disabled: op.Disabled, Untrusted: op.NotValid}
		drop.Twins, drop.TwinsKept = op.Twins, op.TwinsKept
	}
	return drop, true
}

// writeAddConstraint writes the statement that adds a constraint to table.
//
// WITH NOCHECK ADD, for a constraint the plan disables next, checks no row the
// table holds. Measured on SQL Server 2025, it leaves the constraint enabled
// and untrusted, is_disabled 0 and is_not_trusted 1, and still refuses a new
// row with error 547, so the NOCHECK CONSTRAINT the plan writes next is what
// disables it. A plain ADD fails with 547 on a row the constraint refuses.
func (r *Renderer) writeAddConstraint(table string, op *ast.AddConstraintOperation) error {
	line, err := renderConstraint(namedKey(table, op.Constraint))
	if err != nil {
		return fmt.Errorf("render added constraint: %w", err)
	}
	add := "ADD"
	if op.Disabled {
		add = "WITH NOCHECK ADD"
	}
	r.w.WriteLinef("ALTER TABLE %s %s %s;", escapeQualifiedIdentifier(table), add, strings.TrimSpace(line))
	return nil
}

// renderConstraintState writes the statement that enables or disables a CHECK
// or foreign key in place.
//
// WITH CHECK CHECK CONSTRAINT enables a constraint NOCHECK disabled and checks
// every row the table holds against it, so the server trusts it again:
// is_disabled and is_not_trusted both read 0 after it. A row the constraint
// refuses fails the statement with error 547 and leaves the constraint as it
// was. The other spelling, CHECK CONSTRAINT without WITH CHECK, enables it and
// checks no row, so it stays untrusted.
//
// NOCHECK CONSTRAINT keeps the constraint and stops checking rows against it:
// is_disabled and is_not_trusted both read 1 after it, measured on SQL Server
// 2025.
//
// A constraint the server named holds another name in every other database,
// so either change finds it by its definition through
// [sqlserverexec.GeneratedState]: a CHECK by its condition, a foreign key by
// its columns and the table it references. The name read would fail there
// with error 4917.
func (r *Renderer) renderConstraintState(table string, operation ast.AlterOperation) {
	switch op := operation.(type) {
	case *ast.ValidateConstraintOperation:
		if state, ok := generatedState(table, op.GeneratedName, op.CheckExpression, op.Columns, op.ForeignTable); ok {
			state.Enable = true
			r.w.WriteLine(state.Statement())
			return
		}
		r.w.WriteLinef("ALTER TABLE %s WITH CHECK CHECK CONSTRAINT %s;",
			escapeQualifiedIdentifier(table),
			escapeIdentifier(op.ConstraintName),
		)
	case *ast.DisableConstraintOperation:
		if state, ok := generatedState(table, op.GeneratedName, op.CheckExpression, op.Columns, op.ForeignTable); ok {
			state.Added = op.Added
			r.w.WriteLine(state.Statement())
			return
		}
		r.w.WriteLinef("ALTER TABLE %s NOCHECK CONSTRAINT %s;",
			escapeQualifiedIdentifier(table),
			escapeIdentifier(op.ConstraintName),
		)
	}
}

// generatedState is the lookup that finds a constraint of table the server
// named by its definition, and whether the operation carries one: a CHECK's
// condition, or a foreign key's columns and the table it references.
func generatedState(table string, generated bool, check string, columns []string, foreignTable string) (sqlserverexec.GeneratedState, bool) {
	switch {
	case !generated:
		return sqlserverexec.GeneratedState{}, false
	case len(columns) > 0 && foreignTable != "":
		return sqlserverexec.GeneratedState{Table: nameParts(table), Columns: columns, Referenced: nameParts(foreignTable)}, true
	case check != "":
		return sqlserverexec.GeneratedState{Table: nameParts(table), Definition: check}, true
	default:
		return sqlserverexec.GeneratedState{}, false
	}
}

func (r *Renderer) renderColumn(_ *ast.ColumnNode) error { return nil }

func (r *Renderer) renderConstraint(_ *ast.ConstraintNode) error { return nil }

func (r *Renderer) renderIndex(node *ast.IndexNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The line above is a SQL comment, which the server does not store: the
	// render looks like it kept the text and the database has none of it.
	r.sink.RecordLostComment(renderdiag.IndexKind, node.Name, node.Comment)
	// Only the PostgreSQL family has an operator-class clause, so a declared
	// class reaches the output nowhere here.
	r.recordLostOperatorClasses(node)
	// Storage parameters are a PostgreSQL clause; this target has none.
	r.sink.RecordLostStorageParams(node.Name, node.StorageParams)
	// There is no clause here to name an access method, so a declared one
	// reaches the output nowhere. A declared BTREE is not reported: it is what
	// this target builds anyway. CLUSTERED is the kind of index T-SQL writes
	// before INDEX, and is written there.
	clustered := strings.EqualFold(node.Type, clusteredIndex)
	if !clustered {
		r.sink.RecordLostIndexType(node.Name, node.Type)
	}
	if node.IfNotExists {
		r.w.WriteLinef("IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = %s AND object_id = OBJECT_ID(%s))",
			sqlserverexec.UnicodeLiteral(node.Name),
			sqlserverexec.UnicodeLiteral(node.Table),
		)
	}
	parts := []string{"CREATE"}
	if node.Unique {
		parts = append(parts, "UNIQUE")
	}
	if clustered {
		parts = append(parts, clusteredIndex)
	}
	parts = append(parts, "INDEX", escapeIdentifier(node.Name), "ON", escapeQualifiedIdentifier(node.Table))
	parts = append(parts, "("+strings.Join(renderIndexParts(node.EffectiveParts()), ", ")+")")
	// The payload comes after the key list and before the filter, which is
	// the order the server takes them in. Measured on 16.0.4295.3 and
	// 17.0.5005.3, sys.index_columns reports the payload in the order written.
	if len(node.IncludeColumns) > 0 {
		included := make([]string, 0, len(node.IncludeColumns))
		for _, column := range node.IncludeColumns {
			included = append(included, escapeIdentifier(column))
		}
		parts = append(parts, "INCLUDE", "("+strings.Join(included, ", ")+")")
	}
	if strings.TrimSpace(node.Condition) != "" {
		parts = append(parts, "WHERE", strings.TrimSpace(node.Condition))
	}
	clause, err := placementClause(node.Facets)
	if err != nil {
		return fmt.Errorf("index %s: %w", node.Name, err)
	}
	r.w.WriteLinef("%s%s;", strings.Join(parts, " "), clause)
	return nil
}

// placementClause is the ON clause that stores a table's or an index's rows
// on the data space its facets declare, with a leading space, or empty
// where they declare none. T-SQL takes it after the column list of CREATE
// TABLE and after the filter of CREATE INDEX.
func placementClause(facets schemaext.Facets) (string, error) {
	placement, declared, err := mssqlplacement.Of(facets)
	if err != nil || !declared {
		return "", err
	}
	clause := " ON " + escapeIdentifier(placement.DataSpace)
	if placement.Column != "" {
		clause += "(" + escapeIdentifier(placement.Column) + ")"
	}
	return clause, nil
}

// clusteredIndex is the index type of the index that orders a table's or a
// view's rows, as the SQL Server reader reports it and the parser reads
// CREATE CLUSTERED INDEX. The first index of a view has to be one, and unique:
// measured on SQL Server 2025 (17.0.5065.9), any other index on a view that
// has none answers Msg 1940, and a clustered one that is not unique Msg 1941.
const clusteredIndex = "CLUSTERED"

func (r *Renderer) renderDropIndex(node *ast.DropIndexNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	if node.Table == "" {
		return unsupportedFeaturef("DROP INDEX requires table name")
	}
	parts := []string{"DROP INDEX"}
	if node.IfExists && r.capabilities().Has(capability.DropIndexIfExists) {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, escapeIdentifier(node.Name), "ON", escapeQualifiedIdentifier(node.Table))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// A standalone enum node cannot supply inline values to a column.
func (r *Renderer) renderEnum(node *ast.EnumNode) error {
	r.sink.Record(renderdiag.Omission{Reason: renderdiag.ReasonUnsupported, Kind: "CREATE TYPE", Name: node.Name})
	return nil
}

func (r *Renderer) renderCreateType(node *ast.CreateTypeNode) error {
	r.notSupported("CREATE TYPE", node.Name)
	return nil
}

func (r *Renderer) renderAlterType(node *ast.AlterTypeNode) error {
	r.notSupported("ALTER TYPE", node.Name)
	return nil
}

// renderComment writes a comment node -- a planner's note or warning -- as a
// plain line comment. An empty comment is a separator line.
func (r *Renderer) renderComment(node *ast.CommentNode) error {
	if node.Text == "" {
		r.w.WriteLine("--")
		return nil
	}
	r.w.WriteLinef("-- %s", node.Text)
	return nil
}

func (r *Renderer) renderDropTable(node *ast.DropTableNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP TABLE"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, strings.Join(escapeQualifiedIdentifierList(node.TableNames()), ", "))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

func (r *Renderer) renderDropType(node *ast.DropTypeNode) error {
	r.notSupported("DROP TYPE", node.Name)
	return nil
}

// defaultSchema is where SQL Server puts an object whose name carries no
// schema, and therefore where an existence guard has to look for one.
const defaultSchema = "dbo"

// refuses reports whether this target declines an object kind, writing the
// named skip diagnostic when it does.
//
// It is the same shape [Renderer.notSupported] writes, so a kind gated by a
// capability and a kind this renderer never generates read identically to the
// caller: a comment naming the object rather than a missing statement.
func (r *Renderer) refuses(key capability.Capability, kind, name string) bool {
	if r.capabilities().Has(key) {
		return false
	}
	r.notSupported(strings.ToUpper(kind), name)
	return true
}

// renderCreateSequence renders a T-SQL CREATE SEQUENCE.
//
// Every clause here was measured against SQL Server 2025 (RTM-CU8),
// 17.0.4075.5, rather than read from the grammar, because T-SQL and PostgreSQL
// disagree in three places and each disagreement is a statement the engine
// refuses:
//
//   - CREATE SEQUENCE IF NOT EXISTS is `Incorrect syntax near the keyword
//     'IF'`. A declaration asking for the guard gets the sys.sequences
//     existence test this renderer already uses for CREATE SCHEMA, which is
//     idempotent on a second run.
//   - CACHE 0 is `The cache size for sequence object must be greater than 0`,
//     so a declared cache of zero renders NO CACHE, which the engine accepts
//     and which is what a cache of zero means.
//   - There is no OWNED BY. A declaration carrying one is reported rather than
//     dropped: the association is not made, and saying so is the difference
//     between a limitation and a surprise.
//
// The clause ORDER is PostgreSQL's, and that is measured too:
// `AS ... INCREMENT BY ... MINVALUE ... MAXVALUE ... START WITH ... CACHE ...
// CYCLE` is accepted, so the shared ordering needs no T-SQL variant.
func (r *Renderer) renderCreateSequence(node *ast.CreateSequenceNode) error {
	if r.refuses(capability.Sequences, "sequence", node.Name) {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	r.omitSequenceOwner(node.Name, node.OwnedBy)
	statement := strings.Join(append(
		[]string{"CREATE SEQUENCE", sequenceIdentifier(node.Name, node.Schema)},
		sequenceOptions(node.AsType, node.Start, node.Increment, node.MinValue, node.MaxValue,
			node.Cache, cyclePointer(node.Cycle))...,
	), " ")
	if !node.IfNotExists {
		r.w.WriteLinef("%s;", statement)
		return nil
	}
	r.w.WriteLinef("IF NOT EXISTS (SELECT 1 FROM sys.sequences sq JOIN sys.schemas sc "+
		"ON sc.schema_id = sq.schema_id WHERE %s)", sequenceGuardCondition(node.Name, node.Schema))
	r.w.WriteLinef("    EXEC(%s);", sqlserverexec.UnicodeLiteral(statement))
	return nil
}

// omitSequenceOwner names the OWNED BY association of the sequence name, which
// T-SQL has no clause for. It writes nothing for a sequence that declares none.
func (r *Renderer) omitSequenceOwner(name, owner string) {
	if owner == "" {
		return
	}
	r.omitf(renderdiag.Omission{Kind: "sequence", Name: name, Property: "OWNED BY", Detail: owner},
		"sequence %q declares OWNED BY %q, which T-SQL has no clause for; the association is not made.", name, owner)
}

// renderAlterSequence renders a T-SQL ALTER SEQUENCE, and refuses by name the
// two options the engine will not alter in place.
//
// `ALTER SEQUENCE ... AS <type>` is `Argument 'AS' cannot be used in an ALTER
// SEQUENCE statement`, and `START WITH` is the same refusal for its own
// keyword: T-SQL spells that one RESTART WITH, which also resets the current
// value. Both are named rather than dropped, because a plan that silently
// omits the option an author changed reports success and leaves the sequence
// as it was.
func (r *Renderer) renderAlterSequence(node *ast.AlterSequenceNode) error {
	if r.refuses(capability.Sequences, "sequence", node.Name) {
		return nil
	}
	if node.AsType != "" {
		return fmt.Errorf("%w: SQL Server sequence %q cannot change its type in place; "+
			"ALTER SEQUENCE refuses AS, so this needs a drop and a create", ptaherr.ErrUnsupportedFeature, node.Name)
	}
	r.omitSequenceOwner(node.Name, node.OwnedBy)
	options := sequenceOptions("", nil, node.Increment, node.MinValue, node.MaxValue, node.Cache, node.Cycle)
	kept := options
	if node.Start != nil {
		// RESTART WITH, not START WITH: the engine refuses the second spelling
		// in an ALTER, and the first also resets the sequence's current value.
		options = append([]string{fmt.Sprintf("RESTART WITH %d", *node.Start)}, options...)
	}
	if len(options) == 0 {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	name := sequenceIdentifier(node.Name, node.Schema)
	if node.Start != nil && node.KeepReachedStart {
		r.renderForwardRestart(name, *node.Start, options, kept)
		return nil
	}
	r.w.WriteLinef("ALTER SEQUENCE %s %s;", name, strings.Join(options, " "))
	return nil
}

// renderForwardRestart restarts the sequence name at start with options, unless
// the counter has reached start, and then alters it with kept, the options
// without the restart.
//
// The server answers where the counter is when the statement runs, because a
// migration is written on one database and runs on others: one whose counter is
// at 900 where the restart was planned may be at 7000 where it runs, and
// RESTART WITH 5000 would issue 2000 values a second time. A sequence that is
// gone has no row in sys.sequences, so the ALTER runs and the server names it.
func (r *Renderer) renderForwardRestart(name string, start int64, options, kept []string) {
	r.w.WriteLinef("-- SQLSERVER: RESTART WITH moves the counter of sequence %s so that it issues %d next, "+
		"unless the counter has reached %d.", name, start, start)
	lines := []string{
		fmt.Sprintf("IF NOT EXISTS (SELECT 1 FROM sys.sequences WHERE object_id = OBJECT_ID(%s)", sqlserverexec.UnicodeLiteral(name)),
		fmt.Sprintf("    AND ((increment > 0 AND current_value >= %d) OR (increment < 0 AND current_value <= %d)))", start, start),
		fmt.Sprintf("    ALTER SEQUENCE %s %s", name, strings.Join(options, " ")),
	}
	if len(kept) > 0 {
		lines = append(lines, "ELSE", fmt.Sprintf("    ALTER SEQUENCE %s %s", name, strings.Join(kept, " ")))
	}
	r.w.WriteLinef("%s;", strings.Join(lines, "\n"))
}

// renderDropSequence renders a T-SQL DROP SEQUENCE.
//
// DROP SEQUENCE IF EXISTS is accepted; CASCADE is `Incorrect syntax near the
// keyword 'CASCADE'`, and there is nothing to render in its place. The engine
// refuses a drop a column default still draws from -- `Cannot DROP SEQUENCE
// because it is being referenced by object` -- which is the same protection
// PostgreSQL gives without CASCADE.
func (r *Renderer) renderDropSequence(node *ast.DropSequenceNode) error {
	if r.refuses(capability.Sequences, "sequence", node.Name) {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	if node.Cascade {
		r.w.WriteLinef("-- SQLSERVER: sequence %q asks for CASCADE, which T-SQL has no clause for; "+
			"the engine refuses a drop a column default still draws from.", node.Name)
	}
	parts := []string{"DROP SEQUENCE"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, sequenceIdentifier(node.Name, node.Schema))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// sequenceIdentifier renders a sequence's escaped, schema-qualified name.
func sequenceIdentifier(name, schema string) string {
	return sqlserverexec.QuoteQualifiedName(sequenceParts(name, schema))
}

// sequenceParts keeps a separately declared schema when a quoted leaf
// contains a dot. The creation statement and its guard must name one object.
func sequenceParts(name, schema string) []string {
	parts := []string{name}
	if strings.Contains(name, ".") {
		parts = nameParts(name)
	}
	if len(parts) == 1 && schema != "" {
		return []string{schema, parts[0]}
	}
	return parts
}

// sequenceGuardCondition is the existence guard's condition on the schema
// and the name of the sequence CREATE SEQUENCE creates, split as
// [sequenceIdentifier] writes them: a name that carries its schema is the
// schema and the last part, and the schema field is then not written. A name
// written without a schema is created in the default schema of the login that
// runs the statement, or in dbo for one with none, so the guard reads that
// schema when it runs: a literal dbo would find dbo.s for a login whose
// default schema is app and skip creating app.s, or miss app.s and create it
// twice, and for a name that carries app it would look for app.s in dbo.
func sequenceGuardCondition(name, schema string) string {
	parts := sequenceParts(name, schema)
	name = parts[len(parts)-1]
	if len(parts) > 1 {
		schema = parts[len(parts)-2]
	}
	condition := "sq.schema_id = COALESCE(SCHEMA_ID(), 1)"
	if strings.TrimSpace(schema) != "" {
		condition = "sc.name = " + sqlserverexec.UnicodeLiteral(sequenceSchemaOrDefault(schema))
	}
	return condition + " AND sq.name = " + sqlserverexec.UnicodeLiteral(name)
}

// sequenceSchemaOrDefault names the schema an unqualified sequence lands in,
// which is the one the existence guard has to look in.
//
// A named schema keeps its bytes, as the CREATE SEQUENCE beside the guard
// does. Trimmed, the guard of a sequence in [ b] would look in b and find the
// sequence of the same name there, so the one in [ b] would never be created.
// A schema of white space alone names none.
func sequenceSchemaOrDefault(schema string) string {
	if strings.TrimSpace(schema) == "" {
		return defaultSchema
	}
	return schema
}

// sequenceOptions renders the option clauses in the order the engine accepts.
//
// A cache of zero renders NO CACHE: T-SQL refuses CACHE 0, and zero cached
// values is what NO CACHE means.
func sequenceOptions(asType string, start, increment, minValue, maxValue, cache *int64, cycle *bool) []string {
	parts := make([]string, 0)
	if asType != "" {
		parts = append(parts, "AS "+asType)
	}
	if increment != nil {
		parts = append(parts, fmt.Sprintf("INCREMENT BY %d", *increment))
	}
	if minValue != nil {
		parts = append(parts, fmt.Sprintf("MINVALUE %d", *minValue))
	}
	if maxValue != nil {
		parts = append(parts, fmt.Sprintf("MAXVALUE %d", *maxValue))
	}
	if start != nil {
		parts = append(parts, fmt.Sprintf("START WITH %d", *start))
	}
	if cache != nil {
		parts = append(parts, cacheClause(*cache))
	}
	if cycle != nil {
		parts = append(parts, cycleClauses[*cycle])
	}
	return parts
}

func cacheClause(cache int64) string {
	if cache <= 0 {
		return "NO CACHE"
	}
	return fmt.Sprintf("CACHE %d", cache)
}

// cycleClauses spells both sides of the option. The engine takes NO CYCLE as a
// clause of its own rather than as the absence of CYCLE.
var cycleClauses = map[bool]string{true: "CYCLE", false: "NO CYCLE"}

// cyclePointer renders NO CYCLE for a CREATE only when the declaration asks for
// CYCLE, matching what the PostgreSQL renderer emits for the same node.
func cyclePointer(cycle bool) *bool {
	return map[bool]*bool{true: &cycle, false: nil}[cycle]
}

// viewAttributeClause writes the WITH clause a view carries, before the AS.
//
// SQL Server's grammar is `CREATE VIEW name [(columns)] [WITH attribute [,...]]
// AS`, and the attributes belong to the view rather than to its body:
// SCHEMABINDING binds it to the tables it names, so they cannot be altered
// under it, and an indexed view requires it. Nothing wrote them, so a replayed
// view came back unbound -- measured on SQL Server 2025, source against the
// replay of Ptah's own description:
//
//	v_bound   IsSchemaBound=1   ->   v_bound   IsSchemaBound=0
//
// with the replay reporting success and --dry-run reporting `Schema is synced`,
// so the guarantee was dropped and nothing said so (stokaro/ptah#2125).
//
// It is written before the AS and not beside WITH CHECK OPTION, which is a
// different clause in a different place: that one follows the body.
func viewAttributeClause(attributes []string) string {
	if len(attributes) == 0 {
		return ""
	}
	return " WITH " + strings.Join(attributes, ", ")
}

func (r *Renderer) renderCreateView(node *ast.CreateViewNode) error {
	if err := viewrefusal.IfNotExists(DialectName, node); err != nil {
		return err
	}
	if err := viewrefusal.Security(DialectName, node); err != nil {
		return err
	}
	if err := viewrefusal.Definer(DialectName, node); err != nil {
		return err
	}
	if err := viewrefusal.Options(DialectName, "view", node.Name, node.Options); err != nil {
		return err
	}
	if err := viewrefusal.Owner(DialectName, "view", node.Name, node.Owner); err != nil {
		return err
	}
	if err := viewrefusal.LocalCheck(DialectName, node); err != nil {
		return err
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	create := "CREATE VIEW"
	if node.Replace {
		create = "CREATE OR ALTER VIEW"
	}
	r.w.WriteLinef("%s %s%s AS", create, escapeQualifiedIdentifier(node.Name), viewAttributeClause(node.Attributes))
	r.w.WriteLine(viewbody.Text(node.Body, node, DialectName))
	r.w.WriteLine(";")
	return nil
}

func (r *Renderer) renderDropView(node *ast.DropViewNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP VIEW"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, escapeQualifiedIdentifier(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderCreateMaterializedView refuses: SQL Server has no materialized view
// object (an indexed view is a different construct with different rules).
//
// Rendering a comment instead makes `schema render` exit 0 on a model the
// planner refuses at `schema apply` time, so the surface a user is told to
// validate with disagrees with the surface that executes.
func (r *Renderer) renderCreateMaterializedView(node *ast.CreateMaterializedViewNode) error {
	return materializedViewsUnsupported("CREATE MATERIALIZED VIEW", node.Name)
}

// renderDropMaterializedView refuses for the same reason as
// renderCreateMaterializedView.
func (r *Renderer) renderDropMaterializedView(node *ast.DropMaterializedViewNode) error {
	return materializedViewsUnsupported("DROP MATERIALIZED VIEW", node.Name)
}

// renderRefreshMaterializedView refuses for the same reason as
// renderCreateMaterializedView.
func (r *Renderer) renderRefreshMaterializedView(node *ast.RefreshMaterializedViewNode) error {
	return materializedViewsUnsupported("REFRESH MATERIALIZED VIEW", node.Name)
}

func materializedViewsUnsupported(statement, name string) error {
	return unsupportedFeaturef("%s %s: materialized views are not supported by SQL Server; remove matview definitions for this target", statement, name)
}

func (r *Renderer) renderCreateTrigger(node *ast.CreateTriggerNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	create := "CREATE TRIGGER"
	if node.Replace {
		create = "CREATE OR ALTER TRIGGER"
	}
	body := strings.TrimSpace(node.Body)
	if body == "" {
		return unsupportedFeaturef("CREATE TRIGGER requires a body")
	}
	event, err := renderTriggerEvent(node)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(strings.ToUpper(body), "AS") {
		body = "AS " + body
	}
	r.w.WriteLinef("%s %s ON %s %s %s",
		create,
		triggerIdentifier(node.Name, node.Table),
		escapeQualifiedIdentifier(node.Table),
		event,
		terminateStatement(body),
	)
	return nil
}

func (r *Renderer) renderDropTrigger(node *ast.DropTriggerNode) error {
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	parts := []string{"DROP TRIGGER"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, triggerIdentifier(node.Name, node.Table))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// triggerIdentifier writes the name of a trigger on table, which may carry the
// schema of its table as `dbo.Audit` does. A name that carries none is one
// stored name, so a quote or bracket around it is part of it. It takes the
// schema table is written with: a trigger lives in its table's schema, and the
// server looks an unqualified name up in the login's default schema. DROP
// TRIGGER [audit] for a trigger of [app].[t] drops the dbo.audit of another
// table where there is one, and CREATE OR ALTER TRIGGER [audit] ON [app].[t]
// fails beside it with error 2110.
func triggerIdentifier(name, table string) string {
	if ref, ok := tableref.Parse(name); ok && ref.Qualified {
		return sqlserverexec.QuoteQualifiedName([]string{ref.Schema, ref.Name})
	}
	if ref, ok := tableref.Parse(table); ok && ref.Qualified {
		return sqlserverexec.QuoteQualifiedName([]string{ref.Schema, name})
	}
	return escapeIdentifier(name)
}

// renderCreateRole renders a T-SQL CREATE ROLE, and refuses a declaration
// carrying attributes a database role does not have.
//
// This is where the two engines' role models actually differ, and the
// difference is not cosmetic. A SQL Server DATABASE ROLE is a container for
// permissions inside one database; it cannot log in and cannot own a password.
// `CREATE ROLE [r] LOGIN` is `Incorrect syntax near 'LOGIN'` on 17.0.4075.5,
// measured -- the thing that logs in is a LOGIN, a server principal outside any
// database schema.
//
// Writing a comment and creating the role anyway is what would make this a
// silent trap twice over. The author would get a principal that cannot do what
// they wrote; and because the reader can only ever report those attributes
// false, the comparison would report the same pending change on every run
// forever. The fail-closed shape is ClickHouse's and mysqllike's -- name the
// role, name the reason, refuse (stokaro/ptah#1698).
func (r *Renderer) renderCreateRole(node *ast.CreateRoleNode) error {
	if r.refuses(capability.RoleManagement, "roles", node.Name) {
		return nil
	}
	if err := refuseServerLevelRoleAttributes("CREATE ROLE", node); err != nil {
		return err
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	// The line above is a SQL comment, which the server does not store: the
	// render looks like it kept the text and the database has none of it. Only
	// the PostgreSQL family has COMMENT ON ROLE.
	r.sink.RecordLostComment(renderdiag.RoleKind, node.Name, node.Comment)
	r.w.WriteLinef("CREATE ROLE %s;", escapeIdentifier(node.Name))
	return nil
}

// refuseServerLevelRoleAttributes refuses the declared attributes T-SQL has no
// database role form for, naming them in a fixed order so the sentence reads
// the same each run.
func refuseServerLevelRoleAttributes(operation string, node *ast.CreateRoleNode) error {
	declared := []struct {
		name string
		set  bool
	}{
		{"LOGIN", node.Login},
		{"a password", node.Password != ""},
		{"SUPERUSER", node.Superuser},
		{"CREATEDB", node.CreateDB},
		{"CREATEROLE", node.CreateRole},
		{"REPLICATION", node.Replication},
		{"NOINHERIT", !node.Inherit},
	}
	unhonored := make([]string, 0, len(declared))
	for _, attribute := range declared {
		if attribute.set {
			unhonored = append(unhonored, attribute.name)
		}
	}
	if len(unhonored) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%w: sqlserver: %s %s: declares %s, which a SQL Server database role does not have; "+
			"a principal that logs in is a server-level LOGIN, outside this schema",
		ptaherr.ErrUnsupportedFeature, operation, node.Name, strings.Join(unhonored, ", "))
}

// renderDropRole renders a T-SQL DROP ROLE. IF EXISTS is accepted.
func (r *Renderer) renderDropRole(node *ast.DropRoleNode) error {
	if r.refuses(capability.RoleManagement, "roles", node.Name) {
		return nil
	}
	parts := []string{"DROP ROLE"}
	if node.IfExists {
		parts = append(parts, "IF EXISTS")
	}
	parts = append(parts, escapeIdentifier(node.Name))
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// renderAlterRole refuses rather than emitting or commenting.
//
// `ALTER ROLE` exists in T-SQL, and it renames a role or moves members in and
// out of it. It does not change attributes, because a database role has none.
// An ALTER reaching here is asking for a PostgreSQL attribute transition, and
// a comment saying so would let the plan apply, report success, and leave the
// role exactly as it was.
func (r *Renderer) renderAlterRole(node *ast.AlterRoleNode) error {
	if !r.capabilities().Has(capability.RoleManagement) {
		r.notSupported("ALTER ROLE", node.Name)
		return nil
	}
	return fmt.Errorf(
		"%w: sqlserver: ALTER ROLE %s: a SQL Server database role carries no attributes to alter; "+
			"T-SQL's own ALTER ROLE renames it or moves its members instead",
		ptaherr.ErrUnsupportedFeature, node.Name)
}

// renderGrantPrivilege renders a T-SQL GRANT.
//
// Two measured facts shape it. A schema grant is spelled `ON SCHEMA::[name]`,
// and omitting the `::` does not fail safely: `GRANT SELECT ON [app]` looks for
// a TABLE called app, so a schema grant written without it silently targets a
// different object whenever a table of that name exists. And `USAGE` is
// `Incorrect syntax near 'USAGE'` -- PostgreSQL's schema-access privilege has
// no T-SQL counterpart, so it is reported rather than emitted.
func (r *Renderer) renderGrantPrivilege(node *ast.GrantPrivilegeNode) error {
	if err := grantrefusal.Path("sqlserver", "GRANT", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := grantrefusal.Routine("sqlserver", "GRANT", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := refuseColumnPermissions("GRANT", node.ObjectType, node.ObjectName, node.Privileges, node.Columns); err != nil {
		return err
	}
	if err := refuseSchemaAll("GRANT", node.ObjectType, node.ObjectName, node.Privileges); err != nil {
		return err
	}
	if r.refuses(capability.RoleManagement, "GRANT", node.Role) {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	privileges, unsupported := splitTSQLPrivileges(node.Privileges)
	if len(unsupported) > 0 {
		names := strings.Join(unsupported, ", ")
		grant := fmt.Sprintf("%s ON %s TO %s", names, grantTargetIdentifier(node.ObjectType, node.ObjectName), granteeIdentifier(node.Role))
		r.omitf(renderdiag.Omission{Kind: "grant", Name: grant},
			"grant to %q names %s, which T-SQL has no privilege for; schema access there is a permission on the schema's objects.",
			node.Role, names)
	}
	if len(privileges) == 0 {
		return nil
	}
	statement := fmt.Sprintf("GRANT %s ON %s TO %s",
		permissionList(privileges, node.Columns),
		grantTargetIdentifier(node.ObjectType, node.ObjectName),
		granteeIdentifier(node.Role))
	if node.WithOption {
		statement += " WITH GRANT OPTION"
	}
	r.w.WriteLinef("%s;", statement)
	return nil
}

// renderRevokePrivilege renders a T-SQL REVOKE.
//
// Revoking only the grant option is its own spelling, `REVOKE GRANT OPTION FOR
// ... CASCADE`, and the CASCADE is not optional in practice: the option let the
// grantee grant onward, so those grants have to go with it.
func (r *Renderer) renderRevokePrivilege(node *ast.RevokePrivilegeNode) error {
	if err := grantrefusal.Path("sqlserver", "REVOKE", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := grantrefusal.Routine("sqlserver", "REVOKE", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := refuseColumnPermissions("REVOKE", node.ObjectType, node.ObjectName, node.Privileges, node.Columns); err != nil {
		return err
	}
	if err := refuseSchemaAll("REVOKE", node.ObjectType, node.ObjectName, node.Privileges); err != nil {
		return err
	}
	if r.refuses(capability.RoleManagement, "REVOKE", node.Role) {
		return nil
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	privileges, unsupported := splitTSQLPrivileges(node.Privileges)
	if len(unsupported) > 0 {
		r.w.WriteLinef("-- SQLSERVER: revoke from %q names %s, which T-SQL has no privilege for; "+
			"nothing was granted under that name either.",
			node.Role, strings.Join(unsupported, ", "))
	}
	if len(privileges) == 0 {
		return nil
	}
	parts := []string{"REVOKE"}
	if node.GrantOptionFor {
		parts = append(parts, "GRANT OPTION FOR")
	}
	parts = append(parts, permissionList(privileges, node.Columns),
		"ON", grantTargetIdentifier(node.ObjectType, node.ObjectName),
		"FROM", granteeIdentifier(node.Role))
	if node.GrantOptionFor {
		parts = append(parts, "CASCADE")
	}
	if node.GrantedBy != "" {
		// A catalog name is decoded: even a surrounding bracket pair is part
		// of the principal's name, rather than SQL quoting to remove.
		parts = append(parts, "AS", "["+strings.ReplaceAll(node.GrantedBy, "]", "]]")+"]")
	}
	r.w.WriteLinef("%s;", strings.Join(parts, " "))
	return nil
}

// granteeIdentifier spells the grantee of a GRANT, a REVOKE or a DENY. PUBLIC,
// the name a schema file and a read give the fixed role public, is written
// [public]. Measured on SQL Server 2025, [public] and PUBLIC without brackets
// in any case reach the fixed role whatever the database's collation, while
// [PUBLIC] on a case-sensitive database reaches a role of that name, or
// nothing (Msg 15151).
func granteeIdentifier(role string) string {
	if role == "PUBLIC" {
		return "[public]"
	}
	return escapeIdentifier(role)
}

// renderDenyPrivilege renders a T-SQL DENY.
//
// A DENY names its target as a GRANT does, and CASCADE where the node asks for
// it: measured on SQL Server 2025, a DENY of a privilege the grantee holds
// WITH GRANT OPTION answers Msg 4611 without it. A privilege T-SQL has no name
// for is refused rather than written into a comment, since a comment in its
// place would leave the privilege held.
func (r *Renderer) renderDenyPrivilege(node *ast.DenyPrivilegeNode) error {
	if err := grantrefusal.Path("sqlserver", "DENY", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := grantrefusal.Routine("sqlserver", "DENY", node.ObjectType, node.ObjectName); err != nil {
		return err
	}
	if err := refuseColumnPermissions("DENY", node.ObjectType, node.ObjectName, node.Privileges, node.Columns); err != nil {
		return err
	}
	if err := refuseSchemaAll("DENY", node.ObjectType, node.ObjectName, node.Privileges); err != nil {
		return err
	}
	if r.refuses(capability.RoleManagement, "DENY", node.Role) {
		return nil
	}
	privileges, unsupported := splitTSQLPrivileges(node.Privileges)
	if len(unsupported) > 0 {
		return fmt.Errorf("%w: sqlserver: DENY %s ON %s TO %s: T-SQL has no permission of that name",
			ptaherr.ErrUnsupportedFeature, strings.Join(unsupported, ", "), node.ObjectName, node.Role)
	}
	if node.Comment != "" {
		r.w.WriteLinef("-- %s", node.Comment)
	}
	statement := fmt.Sprintf("DENY %s ON %s TO %s",
		permissionList(privileges, node.Columns),
		grantTargetIdentifier(node.ObjectType, node.ObjectName),
		granteeIdentifier(node.Role))
	if node.Cascade {
		statement += " CASCADE"
	}
	r.w.WriteLinef("%s;", statement)
	return nil
}

// columnPermissions are the permissions SQL Server grants on columns.
// Measured on SQL Server 2019, 2022 and 2025, any other permission with a
// column list is Msg 1020, "Sub-entity lists (such as column or security
// expressions) cannot be specified for entity-level permissions": `GRANT
// INSERT (id) ON t`. UNMASK takes a column list from SQL Server 2022 on.
var columnPermissions = map[string]bool{"SELECT": true, "UPDATE": true, "REFERENCES": true, "UNMASK": true}

// refuseColumnPermissions refuses a column list SQL Server cannot keep, by
// name, before the server sees it. A column permission is on a table or a
// view, which the reader names TABLE, and is one of [columnPermissions].
func refuseColumnPermissions(statement, objectType, objectName string, privileges, columns []string) error {
	if len(columns) == 0 {
		return nil
	}
	if kind := strings.ToUpper(strings.TrimSpace(objectType)); kind != "TABLE" && kind != "VIEW" {
		return fmt.Errorf("%w: %s (%s) ON %s %s: a column permission is on a table or a view",
			ptaherr.ErrUnsupportedFeature, statement, strings.Join(columns, ", "), kind, objectName)
	}
	for _, privilege := range privileges {
		normalized := strings.ToUpper(strings.TrimSpace(privilege))
		if !columnPermissions[normalized] {
			return fmt.Errorf("%w: %s %s (%s) ON %s: sqlserver grants only SELECT, UPDATE, REFERENCES and UNMASK on columns",
				ptaherr.ErrUnsupportedFeature, statement, normalized, strings.Join(columns, ", "), objectName)
		}
	}
	return nil
}

// refuseSchemaAll refuses ALL on a schema. SQL Server answers a GRANT, a
// REVOKE or a DENY of ALL, or of ALL PRIVILEGES, on SCHEMA:: with Msg 4623,
// measured on SQL Server 2025, so the statement would stop an apply where it
// runs. A schema's permissions are listed one by one instead.
func refuseSchemaAll(statement, objectType, objectName string, privileges []string) error {
	if !strings.EqualFold(strings.TrimSpace(objectType), grantObjectTypeSchema) {
		return nil
	}
	for _, privilege := range privileges {
		normalized := strings.Join(strings.Fields(strings.ToUpper(privilege)), " ")
		if normalized == "ALL" || normalized == "ALL PRIVILEGES" {
			return fmt.Errorf("%w: %s %s ON SCHEMA %s: sqlserver has no ALL permission on a schema (Msg 4623); "+
				"list the permissions instead, such as SELECT, INSERT, UPDATE, DELETE, EXECUTE, REFERENCES, "+
				"ALTER or VIEW DEFINITION",
				ptaherr.ErrUnsupportedFeature, statement, normalized, objectName)
		}
	}
	return nil
}

// permissionList spells the permissions of a GRANT or a REVOKE. With columns,
// each permission carries the list, `SELECT ([a], [b]), UPDATE ([a], [b])`, as
// the node limits every permission to them.
func permissionList(privileges, columns []string) string {
	if len(columns) == 0 {
		return strings.Join(privileges, ", ")
	}
	list := " (" + strings.Join(escapeIdentifierList(columns), ", ") + ")"
	spelled := make([]string, 0, len(privileges))
	for _, privilege := range privileges {
		spelled = append(spelled, privilege+list)
	}
	return strings.Join(spelled, ", ")
}

// tsqlAbsentPrivileges are the PostgreSQL privilege names T-SQL has no keyword
// for. USAGE is the one that matters: it is how a PostgreSQL schema grant is
// written, and `GRANT USAGE` is a syntax error here.
var tsqlAbsentPrivileges = map[string]bool{"USAGE": true, "TEMPORARY": true, "TEMP": true}

// splitTSQLPrivileges separates the privileges this target can grant from the
// ones it has no keyword for.
func splitTSQLPrivileges(privileges []string) (supported, unsupported []string) {
	supported = make([]string, 0, len(privileges))
	unsupported = make([]string, 0)
	for _, privilege := range privileges {
		normalized := strings.ToUpper(strings.TrimSpace(privilege))
		if normalized == "" {
			continue
		}
		if tsqlAbsentPrivileges[normalized] {
			unsupported = append(unsupported, normalized)
			continue
		}
		supported = append(supported, normalized)
	}
	return supported, unsupported
}

// grantTargetIdentifier renders a grant's target the way T-SQL names it.
//
// The SCHEMA:: prefix is the whole point. Without it the server resolves the
// name as an object, so a schema grant written bare lands on a table of the
// same name when one exists, and fails with `Cannot find the object` when it
// does not -- a wrong target either way.
func grantTargetIdentifier(objectType, objectName string) string {
	if strings.EqualFold(strings.TrimSpace(objectType), grantObjectTypeSchema) {
		return "SCHEMA::" + escapeIdentifier(objectName)
	}
	return escapeQualifiedIdentifier(objectName)
}

// grantObjectTypeSchema is the object type whose target is a schema rather than
// an object inside one.
const grantObjectTypeSchema = "SCHEMA"

func (r *Renderer) renderRawSQL(node *ast.RawSQLNode) error {
	sql := strings.TrimSpace(node.SQL)
	if !strings.HasSuffix(sql, ";") {
		sql += ";"
	}
	r.w.WriteLine(sql)
	return nil
}

// notSupported records that Ptah does not generate the named object for a SQL
// Server target.
//
// The sentence is about the generator, not about the engine, and that is the
// whole point of the wording. Reading "... is not supported" would be a claim
// about SQL Server, and on this renderer several of those claims are false:
// SQL Server has had CREATE SEQUENCE since 2012, it has database roles,
// it has scalar and table-valued functions, it has alias types (CREATE TYPE
// <name> FROM <base>), and it has row-level security through security policies.
// Ptah declines what it does not model for a reason that has nothing to do
// with the engine: a CREATE the reader never sees again and the planner never
// plans is a schema that cannot converge -- the same reason
// capability.MariaDB1011 keeps Sequences off for an engine that has had them
// since 10.3. Row-level security is modeled, by the security policy owner, and
// the shared policy nodes that describe PostgreSQL's model are skipped here
// for that reason.
//
// Getting that sentence right became load-bearing when the converter stopped
// gating emission by dialect name: before, these nodes were deleted before they
// reached this renderer, so a false diagnostic was invisible. Now every declared
// object arrives here (stokaro/ptah#929 item 5).
func (r *Renderer) notSupported(feature, name string) {
	omission := renderdiag.Omission{Kind: feature, Name: name}
	if name == "" {
		r.omitf(omission, "%s is not generated for this target; skipped.", feature)
		return
	}
	r.omitf(omission, "%s %q is not generated for this target; skipped.", feature, name)
}

// omitf writes a comment that says what the target does not hold, and records
// the omission, so that `schema validate --no-skipped` and the warnings of a
// plan name it as well. A comment alone reaches only the reader of the SQL.
func (r *Renderer) omitf(omission renderdiag.Omission, format string, args ...any) {
	r.w.WriteLinef("-- SQLSERVER: "+format, args...)
	omission.Reason, omission.Commented = renderdiag.ReasonUnsupported, true
	r.sink.Record(omission)
}

func renderColumn(column *ast.ColumnNode, tableKeyColumns []string) (string, error) {
	if column == nil {
		return "", fmt.Errorf("nil column")
	}
	if err := refusePrimaryKeyBesideUnique(column); err != nil {
		return "", err
	}
	if column.GeneratedExpression != "" {
		return renderGeneratedColumn(column, tableKeyColumns)
	}
	parts := []string{"  " + escapeIdentifier(column.Name), columnTypeFor(column)}
	collate, err := collateClause(column)
	if err != nil {
		return "", err
	}
	parts = append(parts, collate...)
	if column.AutoInc {
		parts = append(parts, renderIdentity(column))
	}
	if column.Primary {
		parts = append(parts, "PRIMARY KEY")
	} else {
		// A rowversion or sysname column is NOT NULL unless it says NULL, so
		// a nullable one says it; without it the server built the column NOT
		// NULL, and the next plan changed it back (stokaro/ptah#7460).
		switch {
		case !column.Nullable:
			parts = append(parts, "NOT NULL")
		case columnDeclaration(column).NotNullByDefault():
			parts = append(parts, "NULL")
		}
		if column.Unique {
			parts = append(parts, "UNIQUE")
		}
	}
	appendDefault(&parts, column)
	return withColumnRules(parts, column)
}

// withColumnRules joins parts, a column up to its default, with the CHECK and
// the foreign key the column declares.
func withColumnRules(parts []string, column *ast.ColumnNode) (string, error) {
	parts = appendColumnCheck(parts, column)
	if column.ForeignKey != nil {
		if err := refuseDeferrable(column.ForeignKey, column.Name); err != nil {
			return "", err
		}
		parts = append(parts, renderInlineForeignKey(column.ForeignKey))
	}
	return strings.Join(parts, " "), nil
}

func appendColumnCheck(parts []string, column *ast.ColumnNode) []string {
	if column.Check == "" {
		return parts
	}
	if column.CheckName != "" {
		parts = append(parts, "CONSTRAINT", escapeIdentifier(column.CheckName))
	}
	return append(parts, "CHECK", "("+column.Check+")")
}

// collateClause is the COLLATE clause of a column that declares a collation,
// none for one that declares none. A collation name is a word of letters,
// digits and underscores, such as Latin1_General_100_CI_AS_SC_UTF8; T-SQL does
// not quote it, so any other name is refused rather than written into the
// statement.
func collateClause(column *ast.ColumnNode) ([]string, error) {
	name := strings.TrimSpace(column.Collate)
	if name == "" {
		return nil, nil
	}
	if !sqlservertype.ValidCollationName(name) {
		return nil, unsupportedFeaturef("column %q declares collation %q, and a SQL Server collation name is a word of letters, digits and underscores", column.Name, column.Collate)
	}
	return []string{"COLLATE", name}, nil
}

// computedCollation is the collation a computed column declares, which the
// renderer cannot write: the column takes the collation of its expression.
func computedCollation(column *ast.ColumnNode) string {
	if column.GeneratedExpression == "" {
		return ""
	}
	return column.Collate
}

// refusePrimaryKeyBesideUnique refuses a column SQL Server will not accept.
//
// Measured on SQL Server 2022, `CREATE TABLE t (a INT PRIMARY KEY UNIQUE)`:
//
//	Msg 8151, Level 16, State 1
//	Both a PRIMARY KEY and UNIQUE constraint have been defined for column 'a',
//	table 't'. Only one is allowed.
//
// Other engines fold the two rather than refusing -- MySQL 8.4.11 builds a
// secondary unique index beside the key, PostgreSQL 18 keeps the key alone --
// so a renderer emitting the key alone reads as one of those foldings. It is
// not one. The statement is invalid here, so there is no rendering that
// reproduces the source, and dropping the author's UNIQUE produces a table
// nobody described at exit 0 (stokaro/ptah#2812).
//
// The refusal is narrow on purpose. `a INT UNIQUE, PRIMARY KEY (a)` is a
// different statement, SQL Server accepts it, and it reaches this renderer as a
// column carrying UNIQUE beside a table-level key -- not as one column carrying
// both. Measured on the same server, that spelling yields two indexes, one
// `is_primary_key` and one `is_unique_constraint`, and Ptah's rendering of it
// yields the same pair.
func refusePrimaryKeyBesideUnique(column *ast.ColumnNode) error {
	if !column.Primary || !column.Unique {
		return nil
	}
	return unsupportedFeaturef(
		"a column cannot be declared both PRIMARY KEY and UNIQUE; column %q declares both, "+
			"so write the key alone or declare the unique constraint over a different column",
		column.Name)
}

// refuseDeferrable refuses a foreign key SQL Server cannot host as written.
//
// Measured on 16.0.4265.3: `DEFERRABLE INITIALLY DEFERRED` on a foreign key is
// `Incorrect syntax near 'DEFERRABLE'`. Rendering the constraint without the
// clause would produce one that rejects exactly the writes the author deferred
// the check for, at apply time on data rather than here on a line of DDL
// (stokaro/ptah#1624).
func refuseDeferrable(ref *ast.ForeignKeyRef, name string) error {
	if !ref.Deferrable && ref.Initially == "" {
		return nil
	}
	return unsupportedFeaturef(
		"sqlserver does not support DEFERRABLE foreign keys; constraint %q declares one", name)
}

// renderColumnForAlter renders the column body of `ALTER TABLE ... ALTER COLUMN`.
//
// SQL Server makes a primary key column NOT NULL and will not let it go: an
// ALTER COLUMN that respells a key column as NULL is refused because the
// primary key constraint depends on it. ast.ColumnNode.Nullable does not carry
// "a key column is NOT NULL" for the AST, because SQLite does not have that
// rule (stokaro/ptah#1235), so this renderer applies it where the dialect is
// known -- the same branch renderColumn takes on the CREATE TABLE path.
// Measured live on PostgreSQL, whose ALTER path has the identical hole and
// plans an unappliable `DROP NOT NULL` without it; this dialect is guarded by
// inspection, with no live SQL Server to measure against.
func renderColumnForAlter(column *ast.ColumnNode) (string, error) {
	if column == nil {
		return "", fmt.Errorf("nil column")
	}
	parts := []string{escapeIdentifier(column.Name), columnTypeFor(column)}
	// An ALTER COLUMN that names no COLLATE gives the column the database's
	// default collation, so a column that declares one restates it.
	collate, err := collateClause(column)
	if err != nil {
		return "", err
	}
	parts = append(parts, collate...)
	if !column.Nullable || column.Primary {
		parts = append(parts, "NOT NULL")
	} else {
		parts = append(parts, "NULL")
	}
	return strings.Join(parts, " "), nil
}

func appendDefault(parts *[]string, column *ast.ColumnNode) {
	if value, ok := defaultSQL(column.Type, columnDeclaration(column), column.Default); ok {
		if name := column.Default.ConstraintName; name != "" {
			*parts = append(*parts, "CONSTRAINT", escapeIdentifier(name))
		}
		*parts = append(*parts, "DEFAULT", value)
	}
}

// defaultSQL spells a default of a column of columnType the way DEFAULT takes
// it, or reports false for none: a literal beside a number type as a number,
// where [sqlservertype.BareNumber] says it is one, and any other literal as
// the string constant [sqlservertype.Declaration.StringLiteral] writes for
// the column. CREATE TABLE and ADD DEFAULT ... FOR both write it through here,
// so a default set by a migration reads back the way one created with the
// table does. ADD DEFAULT carries no column type, so the planner hands it a
// number or a Unicode constant as an expression.
func defaultSQL(columnType string, declaration sqlservertype.Declaration, value *ast.DefaultValue) (string, bool) {
	switch {
	case value == nil:
		return "", false
	case value.HasLiteral() && sqlservertype.BareNumber(columnType, value.Value):
		return strings.TrimSpace(value.Value), true
	case value.HasLiteral():
		return declaration.StringLiteral(value.Value), true
	case value.Expression != "":
		return value.Expression, true
	default:
		return "", false
	}
}

func renderIdentity(column *ast.ColumnNode) string {
	start := strings.TrimSpace(column.IdentityStart)
	if start == "" {
		start = "1"
	}
	increment := strings.TrimSpace(column.IdentityIncrement)
	if increment == "" {
		increment = "1"
	}
	return fmt.Sprintf("IDENTITY(%s,%s)", start, increment)
}

// SQL Server allows UNIQUE on a virtual column. A primary key, CHECK or
// foreign key requires a persisted value, including a table-level primary key.
func validateVirtualColumn(column *ast.ColumnNode, tableKeyColumns []string) error {
	var rule string
	switch {
	case column.Primary || slices.Contains(tableKeyColumns, column.Name):
		rule = "a primary key"
	case column.Check != "":
		rule = "a CHECK"
	case column.ForeignKey != nil:
		rule = "a foreign key"
	default:
		return nil
	}
	return unsupportedFeaturef("computed column %q declares %s, which SQL Server takes on a PERSISTED computed column alone; "+
		"declare the column STORED", column.Name, rule)
}

// renderGeneratedColumn writes a computed column, which SQL Server either
// stores, as PERSISTED, or computes when it is read. STORED and PERSISTED are
// stored, and so is a column that names no kind, which is the default the
// SQL Server descriptor states as GeneratedColumnDefault; VIRTUAL is computed
// on read. Without PERSISTED a column declared STORED is computed on read,
// which sys.computed_columns reports as is_persisted = 0, and the next plan
// reads it as a column of another kind.
//
// Any other kind is refused: SQL Server has no clause for it, and writing the
// column either way would build another column than the one declared.
func renderGeneratedColumn(column *ast.ColumnNode, tableKeyColumns []string) (string, error) {
	parts := []string{"  " + escapeIdentifier(column.Name), "AS (" + column.GeneratedExpression + ")"}
	switch strings.ToUpper(strings.TrimSpace(column.GeneratedKind)) {
	case "", "STORED", "PERSISTED":
		parts = append(parts, "PERSISTED")
		if !column.Nullable && (column.Primary || slices.Contains(tableKeyColumns, column.Name)) {
			parts = append(parts, "NOT NULL")
		}
	case "VIRTUAL":
		if err := validateVirtualColumn(column, tableKeyColumns); err != nil {
			return "", err
		}
	default:
		return "", &ptaherr.CapabilityError{
			Dialect: platform.SQLServer,
			Feature: "generated column kind",
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf("column %s is generated as %s: SQL Server takes STORED or PERSISTED, "+
				"which it stores, and VIRTUAL, which it computes on read", column.Name, column.GeneratedKind),
		}
	}
	switch {
	case column.Primary:
		parts = append(parts, "PRIMARY KEY")
	case column.Unique:
		parts = append(parts, "UNIQUE")
	}
	return withColumnRules(parts, column)
}

// columnTypeFor writes a type the caller named for this target as it stands,
// and maps everything else.
//
// [sqlservertype.Map] exists for a PORTABLE declaration: VARCHAR there is the
// spelling a schema written for several engines uses, and PostgreSQL's and
// MySQL's varchar hold Unicode, so NVARCHAR is what preserves the meaning. The
// same conversion applied to a type somebody named for SQL Server ITSELF is a
// different column: varchar is one byte per character, nvarchar is two.
//
// Measured on SQL Server 2025, sql() came back converted:
//
//	column "a" { type = sql("VARCHAR(50)") }   ->   NVARCHAR(50)
//
// which is the one form whose whole purpose is to be written as it stands
// (stokaro/ptah#2147).
//
// The platform.sqlserver.type override has the same symptom and is NOT fixed
// here. It needs a fact of its own rather than this one: typeRawSQLSurvives in
// internal/schemaprep deliberately drops the marker across an override,
// because a writer emitting Atlas HCL would otherwise put sql() around text
// that never went through it. #2147 records what that needs.
//
// The SQLite renderer already answers this question the same way and for the
// same reason: canonicalizing is right for a declaration a person wrote and
// wrong for a description of a database that already has one
// (stokaro/ptah#2040).
//
// A bare VARCHAR is untouched by this and still becomes NVARCHAR. That is the
// portable case, and deciding it differently is a separate question about which
// #2147 has the measurements.
func columnTypeFor(column *ast.ColumnNode) string {
	return columnDeclaration(column).Rendered()
}

// columnDeclaration is the column's declared type, as columnTypeFor reads it.
func columnDeclaration(column *ast.ColumnNode) sqlservertype.Declaration {
	return sqlservertype.Declaration{Type: column.Type, Verbatim: column.TypeIsDeclaredText || column.TypeRawSQL}
}

func renderConstraint(constraint *ast.ConstraintNode) (string, error) {
	layout, err := mssqlkey.Layout(constraint.Facets)
	if err != nil {
		return "", err
	}
	if layout != "" {
		if constraint.Type != ast.PrimaryKeyConstraint && constraint.Type != ast.UniqueConstraint {
			return "", fmt.Errorf("SQL Server clustering is only available on a primary key or UNIQUE constraint")
		}
		layout = " " + layout
	}

	switch constraint.Type {
	case ast.PrimaryKeyConstraint:
		// The name, where one was given. SQL Server keeps it: a named key is
		// reported by sys.key_constraints under that name, and an unnamed one
		// gets a generated PK__t__3BD0198F. Measured on SQL Server 2025:
		//
		//	t -> c_pk                     CONSTRAINT c_pk PRIMARY KEY (b)
		//	u -> PK__u__3BD0198F3A610101  PRIMARY KEY (b)
		//
		// It is what a later ALTER TABLE ... DROP CONSTRAINT names, so writing
		// the key without it hands the operator a name they did not choose and
		// cannot predict (stokaro/ptah#2180).
		prefix := "  "
		if constraint.Name != "" {
			prefix += "CONSTRAINT " + escapeIdentifier(constraint.Name) + " "
		}
		return prefix + "PRIMARY KEY" + layout + " (" + renderConstraintColumns(constraint) + ")", nil
	case ast.UniqueConstraint:
		prefix := "  "
		if constraint.Name != "" {
			prefix += "CONSTRAINT " + escapeIdentifier(constraint.Name) + " "
		}
		return prefix + "UNIQUE" + layout + " (" + renderConstraintColumns(constraint) + ")", nil
	case ast.ForeignKeyConstraint:
		if constraint.Reference == nil {
			return "", fmt.Errorf("foreign key constraint missing reference")
		}
		if err := refuseDeferrable(constraint.Reference, constraint.Name); err != nil {
			return "", err
		}
		return "  " + renderNamedForeignKey(constraint.Name, constraint.Columns, constraint.Reference), nil
	case ast.CheckConstraint:
		prefix := "  "
		if constraint.Name != "" {
			prefix += "CONSTRAINT " + escapeIdentifier(constraint.Name) + " "
		}
		return prefix + "CHECK (" + constraint.Expression + ")", nil
	default:
		return "", fmt.Errorf("sqlserver: unsupported constraint type %v", constraint.Type)
	}
}

func renderConstraintColumns(constraint *ast.ConstraintNode) string {
	if len(constraint.ColumnParts) == 0 {
		return strings.Join(escapeIdentifierList(constraint.Columns), ", ")
	}
	parts := make([]string, 0, len(constraint.ColumnParts))
	for _, column := range constraint.ColumnParts {
		part := escapeIdentifier(column.Name)
		if column.Desc {
			part += " DESC"
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, ", ")
}

func renderInlineForeignKey(ref *ast.ForeignKeyRef) string {
	return "REFERENCES " + escapeQualifiedIdentifier(ref.Table) + " (" +
		strings.Join(escapeIdentifierList(ref.ReferencedColumns()), ", ") + ")" +
		renderReferentialActions(ref)
}

func renderNamedForeignKey(name string, columns []string, ref *ast.ForeignKeyRef) string {
	prefix := ""
	if name != "" {
		prefix = "CONSTRAINT " + escapeIdentifier(name) + " "
	}
	return prefix + "FOREIGN KEY (" + strings.Join(escapeIdentifierList(columns), ", ") + ") REFERENCES " +
		escapeQualifiedIdentifier(ref.Table) + " (" + strings.Join(escapeIdentifierList(ref.ReferencedColumns()), ", ") + ")" +
		renderReferentialActions(ref)
}

func renderReferentialActions(ref *ast.ForeignKeyRef) string {
	var parts []string
	if ref.OnDelete != "" {
		parts = append(parts, "ON DELETE "+ref.OnDelete)
	}
	if ref.OnUpdate != "" {
		parts = append(parts, "ON UPDATE "+ref.OnUpdate)
	}
	if len(parts) == 0 {
		return ""
	}
	return " " + strings.Join(parts, " ")
}

func renderIndexParts(parts []ast.IndexPart) []string {
	rendered := make([]string, 0, len(parts))
	for _, part := range parts {
		spec := escapeIdentifier(part.Name)
		if part.Expr != "" {
			spec = part.Expr
		}
		if part.Desc {
			spec += " DESC"
		}
		rendered = append(rendered, spec)
	}
	return rendered
}

// renderTriggerEvent builds the timing/event clause of a T-SQL trigger.
//
// SQL Server DML triggers are AFTER or INSTEAD OF; there is no BEFORE. A BEFORE
// trigger is refused rather than rewritten to AFTER, because the rewrite moves
// the body from running ahead of the write to running behind it — the two see
// different table state, and a BEFORE trigger that adjusts the row being
// written cannot do so at all once it is AFTER.
func renderTriggerEvent(node *ast.CreateTriggerNode) (string, error) {
	timing := strings.ToUpper(strings.TrimSpace(node.Timing))
	if timing == "" {
		timing = "AFTER"
	}
	if timing == "BEFORE" {
		return "", unsupportedFeaturef(
			"trigger %q: BEFORE triggers are not supported; SQL Server offers AFTER and INSTEAD OF", node.Name)
	}
	events := triggerdef.Events(node.Event)
	if len(events) == 0 {
		events = []triggerdef.Event{{Keyword: "INSERT"}}
	}
	// SQL Server separates several events with commas where PostgreSQL writes
	// OR, and has nothing for the rest of what a PostgreSQL trigger can say.
	switch {
	case triggerdef.Includes(events, "TRUNCATE"):
		return "", unsupportedFeaturef("trigger %q fires on TRUNCATE, which has no trigger on SQL Server", node.Name)
	case triggerdef.NamesColumns(events):
		return "", unsupportedFeaturef("trigger %q fires on an UPDATE of named columns; SQL Server fires on every UPDATE", node.Name)
	case strings.TrimSpace(node.When) != "":
		return "", unsupportedFeaturef("trigger %q has a PostgreSQL WHEN condition", node.Name)
	case node.OldTable != "" || node.NewTable != "":
		return "", unsupportedFeaturef("trigger %q declares transition tables; SQL Server names them inserted and deleted", node.Name)
	case node.StatesRowAliasesOrStatus():
		return "", unsupportedFeaturef("trigger %q names Oracle row aliases or a trigger status, which Ptah does not render for SQL Server", node.Name)
	}
	keywords := make([]string, len(events))
	for i, event := range events {
		keywords[i] = event.Keyword
	}
	return timing + " " + strings.Join(keywords, ", "), nil
}

// terminateStatement returns body with exactly one trailing semicolon. A body
// annotation is naturally spelled as a complete SQL statement ending in ";",
// and appending another one unconditionally produced ";;".
func terminateStatement(body string) string {
	trimmed := strings.TrimSpace(body)
	if strings.HasSuffix(trimmed, ";") {
		return trimmed
	}
	return trimmed + ";"
}

// escapeIdentifier brackets one stored name. A bracket or quote character the
// name holds is part of the name and is never removed.
func escapeIdentifier(identifier string) string {
	return sqlserverexec.QuoteName(identifier)
}

func escapeQualifiedIdentifier(identifier string) string {
	return sqlserverexec.QuoteQualifiedName(nameParts(identifier))
}

// nameParts splits a qualified name as [splitQualifiedIdentifier] does and
// removes the quotes of each part.
func nameParts(identifier string) []string {
	parts := splitQualifiedIdentifier(identifier)
	for i, part := range parts {
		parts[i] = unquoteIdentifier(part)
	}
	return parts
}

// schemaParts is the parts of a qualified table name before the table's own
// name: its schema, or none for a name written without one.
func schemaParts(identifier string) []string {
	parts := nameParts(identifier)
	return slices.Clone(parts[:max(len(parts)-1, 0)])
}

func escapeIdentifierList(identifiers []string) []string {
	escaped := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		escaped[i] = escapeIdentifier(identifier)
	}
	return escaped
}

func escapeQualifiedIdentifierList(identifiers []string) []string {
	escaped := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		escaped[i] = escapeQualifiedIdentifier(identifier)
	}
	return escaped
}

func unquoteIdentifier(identifier string) string {
	if len(identifier) >= 2 {
		switch {
		case identifier[0] == '[' && identifier[len(identifier)-1] == ']':
			return strings.ReplaceAll(identifier[1:len(identifier)-1], "]]", "]")
		case identifier[0] == '"' && identifier[len(identifier)-1] == '"':
			return strings.ReplaceAll(identifier[1:len(identifier)-1], `""`, `"`)
		case identifier[0] == '`' && identifier[len(identifier)-1] == '`':
			return strings.ReplaceAll(identifier[1:len(identifier)-1], "``", "`")
		}
	}
	return identifier
}

// splitQualifiedIdentifier splits on the dots that separate name parts while
// leaving dots inside a bracketed, double-quoted or backtick-quoted part alone.
// A doubled closing bracket is SQL Server's escape for a literal bracket and
// does not end the bracketed part.
//
// Each part is a SLICE of the input, never a character-by-character copy. The
// delimiters this scan recognizes are ASCII, and UTF-8 is self synchronizing --
// no byte of a multi-byte sequence is ever below 0x80 -- so a byte scan can
// find them without decoding, and slicing hands every other byte back exactly
// as it arrived. The previous form accumulated `string(character)` from a byte,
// which re-encodes each byte as its own code point: `Ä` (C3 84) came back out
// as `Ã` plus U+0084, renaming every non-ASCII object. See stokaro/ptah#1352.
//
// Decoding to runes would fix that case and introduce another: text that is not
// valid UTF-8 -- a Latin-1 schema file, say -- decodes to U+FFFD per bad byte
// and would be rewritten just as silently. A splitter owes its caller the bytes
// it was given.
func splitQualifiedIdentifier(identifier string) []string {
	var parts []string
	start := 0
	inBrackets := false
	inQuotes := false
	inBackticks := false
	for i := 0; i < len(identifier); i++ {
		switch identifier[i] {
		case '[':
			if !inQuotes && !inBackticks {
				inBrackets = true
			}
		case ']':
			if inBrackets && i+1 < len(identifier) && identifier[i+1] == ']' {
				i++
				continue
			}
			inBrackets = false
		case '"':
			if !inBrackets && !inBackticks {
				inQuotes = !inQuotes
			}
		case '`':
			if !inBrackets && !inQuotes {
				inBackticks = !inBackticks
			}
		case '.':
			if !inBrackets && !inQuotes && !inBackticks {
				parts = append(parts, identifier[start:i])
				start = i + 1
			}
		}
	}
	return append(parts, identifier[start:])
}

func unsupportedFeaturef(format string, args ...any) error {
	return fmt.Errorf("%w: sqlserver: %s", ptaherr.ErrUnsupportedFeature, fmt.Sprintf(format, args...))
}

// commentPropertyName is the extended property SQL Server keeps an object's
// description in.
//
// Ptah owns it: goschema refuses a declaration that names MS_Description as an
// extended property of its own, because the object's comment is already that
// property. This is the other half of that rule -- the place the comment is
// written to (stokaro/ptah#2168).
const commentPropertyName = "MS_Description"

// writeSetComment renders a comment transition the way SQL Server spells it: as
// one of three stored procedures on an extended property.
//
// This is the dialect the operation's HasCurrent exists for. PostgreSQL, Oracle
// and the MySQL family each have a single statement that sets, changes and
// clears a comment alike; here adding one that exists answers
// `Property cannot be added. Property already exists`, and updating or dropping
// one that does not answers `Property cannot be updated or deleted. Property
// does not exist`. Which procedure to call is a fact about the current state,
// not about the desired one.
func (r *Renderer) writeSetComment(table string, op *ast.SetCommentOperation) error {
	schemaName, tableName, bare := commentTarget(table)
	columnName := op.Column
	if strings.TrimSpace(columnName) == "" {
		columnName = ""
	}
	if bare {
		r.w.WriteLine(sqlserverexec.ResolvedTableComment{
			Table: tableName, Column: columnName, Value: op.Comment, Replace: op.HasCurrent,
		}.Statement())
		return nil
	}
	procedure := "sp_addextendedproperty"
	switch {
	case op.Comment == "":
		procedure = "sp_dropextendedproperty"
	case op.HasCurrent:
		procedure = "sp_updateextendedproperty"
	}
	// Every argument is a string literal. @level1name is a sysname, so
	// bracket quoting would address an object literally called `[docs]`.
	// The address stops where the comment's owner stops. A drop passes no
	// @value, which sp_dropextendedproperty refuses.
	arguments := []string{"@name = " + sqlserverexec.UnicodeLiteral(commentPropertyName)}
	if op.Comment != "" {
		arguments = append(arguments, "@value = "+sqlserverexec.UnicodeLiteral(op.Comment))
	}
	for _, level := range []struct{ number, kind, name string }{
		{"0", "SCHEMA", schemaName},
		{"1", "TABLE", tableName},
		{"2", "COLUMN", columnName},
	} {
		if strings.TrimSpace(level.name) == "" {
			break
		}
		arguments = append(arguments, "@level"+level.number+"type = N'"+level.kind+"'", "@level"+level.number+"name = "+sqlserverexec.UnicodeLiteral(level.name))
	}
	r.w.WriteLinef("EXEC %s %s;", procedure, strings.Join(arguments, ", "))
	return nil
}

// commentTarget splits a table reference into the schema and table an extended
// property is addressed by, and reports a reference written without a schema.
//
// The property's address is a list of string literals, so sp_addextendedproperty
// cannot resolve a name the way a statement does. For a bare reference the
// schema is read when the statement runs, from the table the name resolves to
// ([sqlserverexec.ResolvedSchemaCall]), so the comment lands on the table the
// statements beside it change. A literal dbo there would put it on dbo.u while
// ALTER TABLE [u] changes app.u for a login whose default schema is app.
func commentTarget(table string) (schemaName, tableName string, bare bool) {
	parts := splitQualifiedIdentifier(table)
	last := unquoteIdentifier(strings.TrimSpace(parts[len(parts)-1]))
	if len(parts) < 2 {
		return "", last, true
	}
	return sequenceSchemaOrDefault(unquoteIdentifier(parts[len(parts)-2])), last, false
}

// recordLostOperatorClasses names every operator class the index declares.
//
// A class is declared per index or per part, and the distinct values are
// recorded once each: two columns sharing a class lost one thing, not two.
func (r *Renderer) recordLostOperatorClasses(node *ast.IndexNode) {
	seen := make(map[string]struct{})
	for _, class := range append([]string{node.Operator}, partOperatorClasses(node)...) {
		if class == "" {
			continue
		}
		if _, repeated := seen[class]; repeated {
			continue
		}
		seen[class] = struct{}{}
		r.sink.RecordLostProperty(
			renderdiag.IndexKind, node.Name, renderdiag.OperatorClassProperty, class)
	}
}

// partOperatorClasses returns the class each declared part carries.
func partOperatorClasses(node *ast.IndexNode) []string {
	parts := node.EffectiveParts()
	classes := make([]string, 0, len(parts))
	for _, part := range parts {
		classes = append(classes, part.Operator)
	}
	return classes
}

// renderObjectComment sets a schema's comment, as one of the three stored
// procedures [Renderer.writeSetComment] chooses among. It names any other comment
// statement this dialect has no spelling of: COMMENT ON is the PostgreSQL family's,
// and only its planner emits those, so a caller that builds one for this target is
// told what was left out.
func (r *Renderer) renderObjectComment(node *ast.ObjectCommentNode) error {
	if node.Object != ast.CommentedSchema {
		r.notSupported("COMMENT ON "+string(node.Object), node.Name)
		return nil
	}
	procedure := "sp_addextendedproperty"
	switch {
	case node.Comment == "":
		procedure = "sp_dropextendedproperty"
	case node.HasCurrent:
		procedure = "sp_updateextendedproperty"
	}
	r.w.WriteLinef("EXEC %s %s;", procedure, schemaCommentArguments(node.Name, node.Comment))
	return nil
}

// recordColumnOmissions applies the same checks to CREATE TABLE and ADD COLUMN.
func (r *Renderer) recordColumnOmissions(table string, column *ast.ColumnNode) {
	// IDENTITY(start, increment) carries the two values. T-SQL has no
	// ALWAYS or BY DEFAULT and no raw option list, so those two are lost.
	r.sink.RecordLostIdentity(renderdiag.ColumnName(table, column.Name), renderdiag.Identity{
		Generation: column.IdentityGeneration,
		Options:    column.IdentityOptions,
	})
	// UNIQUE, IDENTITY and COLLATE are written; the rest is not. A
	// computed column takes the collation of its expression and has no
	// COLLATE of its own.
	r.sink.RecordLostColumnProperties(
		renderdiag.ColumnName(table, column.Name),
		renderdiag.ColumnProperties{
			Collate:               computedCollation(column),
			NotNullConstraintName: column.NotNullConstraintName,
		},
	)
}
