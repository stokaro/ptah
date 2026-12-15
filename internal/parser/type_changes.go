package parser

import "ptah.run/core/ast"

// ColumnTypeChange is the target of a parsed ALTER TABLE type conversion.
// Table and Column keep their source quoting. Type is the complete type
// spelling, including precision, scale and modifiers.
type ColumnTypeChange struct {
	Table  string
	Column string
	Type   string
	// Collation is the written COLLATE clause, empty when omitted.
	Collation string
}

// ReadColumnTypeChanges reads explicit column type conversions from SQL text, in source order.
// Other operations contribute no entry. Invalid or unsupported syntax returns
// an error and no changes, and empty text returns an empty slice.
//
// This read returns types alone, never a schema or executable AST. It can read
// the explicit type in MODIFY on a dialect whose MODIFY keeps omitted column
// properties, such as ClickHouse. Normal schema parsing refuses that form
// because treating it as a whole replacement would clear those properties.
func ReadColumnTypeChanges(text string, options ...Option) ([]ColumnTypeChange, error) {
	p := NewParser(text, options...)
	p.columnTypesOnly = true
	parsed, err := p.Parse()
	if err != nil {
		return nil, err
	}
	var changes []ColumnTypeChange
	for _, statement := range parsed.Statements {
		table, ok := statement.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range table.Operations {
			change := operationType(operation)
			if change.Type != "" {
				change.Table = table.Name
				changes = append(changes, change)
			}
		}
	}
	return changes, nil
}

func operationType(operation ast.AlterOperation) ColumnTypeChange {
	switch operation := operation.(type) {
	case *ast.ModifyColumnOperation:
		if operation.Column != nil {
			return ColumnTypeChange{Column: operation.Column.Name, Type: operation.Column.Type, Collation: operation.Column.Collate}
		}
	case *ast.AlterColumnOperation:
		if operation.Action == ast.AlterColumnSetType {
			return ColumnTypeChange{Column: operation.ColumnName, Type: operation.Type}
		}
	}
	return ColumnTypeChange{}
}
