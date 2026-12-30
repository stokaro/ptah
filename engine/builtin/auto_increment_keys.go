package builtin

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/autoincrement"
	"ptah.run/internal/schemaprep"
)

// validateDeclaredSerialColumns refuses a serial column the target cannot
// write as its auto-increment form.
//
// MySQL, MariaDB and SQL Server write a serial type as an auto-increment
// integer ([schemaprep.SerialWritesAutoIncrement]), and each server
// refuses some tables of them. A table holds at most one auto-increment
// column on all three: MySQL and MariaDB answer a second with ERROR 1075, and
// SQL Server answers a second IDENTITY with Msg 2744. MySQL and MariaDB also
// refuse an AUTO_INCREMENT column that no key starts with, ERROR 1075 again,
// measured on MySQL 26.7 and MariaDB 12.3 for both
// `CREATE TABLE z (id INT PRIMARY KEY, seq INT AUTO_INCREMENT)` and, on MySQL,
// `PRIMARY KEY (a, seq)`. So such a SERIAL is refused by name before any
// statement exists, rather than failing at apply.
//
// Only a column the serial type makes auto-increment is held to this. A
// column declared auto-increment outright keeps the target's own answer.
func validateDeclaredSerialColumns(dialect string, database *schemamodel.Database) error {
	normalized := platform.NormalizeDialect(dialect)
	if normalized != platform.MySQL && normalized != platform.MariaDB && normalized != platform.SQLServer {
		return nil
	}
	byStruct := make(map[string][]schemamodel.Field, len(database.Tables))
	for _, field := range database.Fields {
		byStruct[field.StructName] = append(byStruct[field.StructName], field)
	}
	leading := keyLeadingColumns(database)
	for _, table := range database.Tables {
		fields := byStruct[table.StructName]
		if err := validateTableSerialColumns(normalized, table, fields, leading[table.QualifiedName()]); err != nil {
			return err
		}
	}
	return nil
}

func validateTableSerialColumns(
	dialect string,
	table schemamodel.Table,
	fields []schemamodel.Field,
	leading map[string]bool,
) error {
	var automatic []string
	serial := ""
	for _, field := range fields {
		if !autoincrement.DeclaredOn(field, dialect) {
			continue
		}
		automatic = append(automatic, field.Name)
		if serial == "" && schemaprep.SerialWritesAutoIncrement(field, dialect) && !autoincrement.Declared(field) {
			serial = field.Name
		}
	}
	if serial == "" {
		return nil
	}
	if len(automatic) > 1 {
		return &ptaherr.RenderError{
			Dialect: dialect,
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf("table %s declares %d auto-increment columns (%s); a serial type is written as one here, "+
				"and %s allows a table one: declare the others as plain integers",
				table.Name, len(automatic), strings.Join(automatic, ", "), dialect),
		}
	}
	primary := tablePrimaryKeyColumns(table, fields)
	if dialect == platform.SQLServer || len(primary) > 0 && strings.EqualFold(primary[0], serial) || leading[strings.ToLower(serial)] {
		return nil
	}
	for _, field := range fields {
		if field.Unique && strings.EqualFold(field.Name, serial) {
			return nil
		}
	}
	return &ptaherr.RenderError{
		Dialect: dialect,
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf("column %s.%s is a serial type, which %s writes as AUTO_INCREMENT, and no key of the table "+
			"starts with it; %s refuses an AUTO_INCREMENT column that is not the first column of a key: make it the "+
			"primary key, or declare a unique or plain index that starts with it", table.Name, serial, dialect, dialect),
	}
}

// keyLeadingColumns names, in lower case, the columns some key of table
// starts with: its primary key, a unique column, a PRIMARY KEY or UNIQUE
// constraint, or an index.
func keyLeadingColumns(database *schemamodel.Database) map[string]map[string]bool {
	owners := make(map[string]string, len(database.Tables))
	for _, table := range database.Tables {
		owners[table.StructName] = table.QualifiedName()
	}
	leading := make(map[string]map[string]bool)
	add := func(table, column string) {
		if leading[table] == nil {
			leading[table] = make(map[string]bool)
		}
		leading[table][strings.ToLower(column)] = true
	}
	for _, constraint := range database.Constraints {
		if len(constraint.Columns) == 0 || (!strings.EqualFold(constraint.Type, "PRIMARY KEY") && !strings.EqualFold(constraint.Type, "UNIQUE")) {
			continue
		}
		owner := constraint.Table
		if owner == "" {
			owner = owners[constraint.StructName]
		}
		add(owner, constraint.Columns[0])
	}
	for position, owner := range schemamodel.ResolveIndexTableNames(database.Indexes, database.Tables) {
		if parts := schemaprep.IndexKeyParts(database.Indexes[position]); len(parts) > 0 {
			add(owner, strings.TrimSpace(parts[0]))
		}
	}
	return leading
}

// tablePrimaryKeyColumns lists the table's primary key in key order,
// falling back to primary fields in declaration order.
func tablePrimaryKeyColumns(table schemamodel.Table, fields []schemamodel.Field) []string {
	var columns []string
	for _, part := range table.PrimaryKeyParts {
		if name := strings.TrimSpace(part.Name); name != "" {
			columns = append(columns, name)
		}
	}
	if len(columns) > 0 {
		return columns
	}
	if len(table.PrimaryKey) > 0 {
		return table.PrimaryKey
	}
	for _, field := range fields {
		if field.Primary {
			columns = append(columns, field.Name)
		}
	}
	return columns
}
