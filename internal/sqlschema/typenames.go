package sqlschema

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/sqlservertype"
)

// TypeNames is what the column types of a SQL document mean on an engine
// whose renderer writes a portable type name as a type of its own, SQL Server
// today ([descriptor.Comparison.MapsPortableTypes]). On any other engine the
// choice changes nothing. Under both readings a name the engine's descriptor
// lists in Preparation.OwnTypeNames, such as ClickHouse's JSON, is the engine's
// own type, because no portable reading of the document could name it.
//
// The two command trees read such a document differently, so the caller
// selects the reading; this package holds both rather than either tree
// holding one.
type TypeNames int

const (
	// PortableTypeNames reads a type name the way a schema written for
	// several engines means it, as the native ptah reads its SQL schema
	// files: varchar(20) is Unicode text, which SQL Server holds as
	// NVARCHAR(20), timestamp is DATETIME2 and boolean is BIT.
	PortableTypeNames TypeNames = iota
	// EngineTypeNames reads a type name the way the engine reads it, as the
	// server would if the document ran on it, which is how ptah-compat reads
	// a SQL schema file: on SQL Server varchar(20) is the single-byte
	// varchar, text is TEXT and timestamp is a rowversion. A portable name
	// the engine has no type of, such as boolean or serial, is refused, as
	// the server refuses it.
	EngineTypeNames
)

// takeOwnTypeNames marks each column type statements declare under a name the
// engine has a type of its own by ([schemaprep.NamesOwnType]), so it is written
// and compared as it stands ([ast.ColumnNode.TypeIsDeclaredText]). Read as a
// portable name, the JSON of a ClickHouse schema file is a String, and a file
// exported from a database plans to rewrite the column it was read from
// (stokaro/ptah#7605).
func takeOwnTypeNames(statements *ast.StatementList, dialect string) {
	for _, statement := range statements.Statements {
		for _, column := range declaredColumns(statement) {
			if column != nil && schemaprep.NamesOwnType(dialect, column.Type) {
				column.TypeIsDeclaredText = true
			}
		}
	}
}

// takeEngineTypeNames marks each column type statements declare as a type of
// the engine's own, written and compared as it stands
// ([ast.ColumnNode.TypeIsDeclaredText]), where typeNames reads them so and
// the dialect's renderer would otherwise map them. A name the engine has no
// type of is refused at the position of the type, before any of the document
// is converted.
func takeEngineTypeNames(statements *ast.StatementList, notes parseNotes, dialect string, typeNames TypeNames) error {
	takeOwnTypeNames(statements, dialect)
	if typeNames != EngineTypeNames || !factsOf(dialect).typesNamedForEngine {
		return nil
	}
	for _, statement := range statements.Statements {
		for _, column := range declaredColumns(statement) {
			if err := takeEngineTypeName(column); err != nil {
				if start, found := notes.ColumnTypeStart(column); found {
					return &positionedRefusal{start: start, err: err}
				}
				if start, found := notes.StatementStart(statement); found {
					return &positionedRefusal{start: start, err: err}
				}
				return err
			}
		}
	}
	return nil
}

// declaredColumns are the column definitions statement writes: a table's
// columns, and the columns an ALTER TABLE adds or restates.
func declaredColumns(statement ast.Node) []*ast.ColumnNode {
	switch node := statement.(type) {
	case *ast.CreateTableNode:
		return node.Columns
	case *ast.AlterTableNode:
		var columns []*ast.ColumnNode
		for _, operation := range node.Operations {
			switch operation := operation.(type) {
			case *ast.AddColumnOperation:
				columns = append(columns, operation.Column)
			case *ast.ModifyColumnOperation:
				columns = append(columns, operation.Column)
			}
		}
		return columns
	default:
		return nil
	}
}

// takeEngineTypeName marks column's type as one of the engine's own, or
// refuses a portable name the engine has no type of.
func takeEngineTypeName(column *ast.ColumnNode) error {
	if column == nil || column.Type == "" {
		return nil
	}
	if written, foreign := sqlservertype.Foreign(column.Type); foreign {
		return fmt.Errorf("%w: column %q declares type %q, which SQL Server does not have; "+
			"this command reads a SQL schema file in SQL Server's own types, so declare %s",
			ptaherr.ErrUnsupportedFeature, column.Name, column.Type, written)
	}
	column.TypeIsDeclaredText = true
	return nil
}
