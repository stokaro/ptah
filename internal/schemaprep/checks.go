package schemaprep

import (
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/pgname"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
)

// ColumnCheckNames answers the name of the CHECK each column of table carries
// on dialect, keyed by column name. fields may hold the columns of every table;
// the ones table owns are read in order, and a column without a CHECK is
// absent.
//
// A name the field gives is kept. A CHECK the field leaves unnamed is rendered
// without a name, so the server names it, and the answer is the name the server
// gives, so a comparison looks for the constraint the database holds:
//
//   - PostgreSQL: [pgname.Check] over the table's columns, numbered past the
//     names the table declares and the names of the columns before it.
//     Measured on 18.6, `a int CHECK (a IS NULL OR b IS NOT NULL)` on `e` is
//     `e_check`, not `e_a_check` (stokaro/ptah#3750).
//   - MySQL: `<table>_chk_<n>`, see [mysqlname.Check], numbered from 1 in
//     column order among the unnamed CHECKs. The renderer writes the columns
//     first and each column's CHECK on it, so the server numbers them before
//     any CHECK on the table, and a named one does not move the count.
//   - MariaDB: the column's own name.
//   - CockroachDB: [pgname.CockroachCheck], `check_<column>` for each column
//     the condition references, numbered past the names taken so far.
//     Measured on v26.4.1, `qty int8 CHECK (is_pos(qty))` on `orders` is
//     `check_qty` (stokaro/ptah#6897).
//   - SQL Server, whose server names an unnamed CHECK with a hash no file can
//     know ([descriptor.ConstraintNamingServerHash]): Ptah writes the name,
//     `<table>_<column>_check`, numbered `<table>_<column>_check1` and on past
//     names compared without case, so a second unnamed CHECK on n, written on
//     the table, does not take the name of the one written on n
//     (stokaro/ptah#7382).
//     [AssignDefaultCheckNames] writes it on the field, numbered past every
//     name of the schema, and the field's name is the answer. A declaration
//     not yet prepared, as the SQL reader holds one while it names the table
//     CHECKs it reads, is numbered past the names the table declares and the
//     names of the columns before it; the preparation then numbers each
//     column's CHECK past the names the reader gave.
//
// Measured on MySQL 8.4.11 and MariaDB 11.8.9, a table whose columns `a` and
// `b` each carry an unnamed CHECK holds `e_chk_1` and `e_chk_2` on MySQL and
// `a` and `b` on MariaDB (stokaro/ptah#3792). Every other target keeps
// `<table>_<column>_check`. A JSON column MariaDB holds as text carries the CHECK its type
// implies ([WithJSONCheck]), so it has a name here too.
//
// A name the table declares for a constraint written after the columns is
// claimed although the server has not seen it yet, so the two can disagree
// only where the server refuses the table: it names the column's CHECK first
// and then answers that the declared constraint already exists.
func ColumnCheckNames(
	table schemamodel.Table,
	fields []schemamodel.Field,
	declared []schemamodel.Constraint,
	dialect string,
) map[string]string {
	leaf := tableLeaf(table.Name)
	var own []schemamodel.Field
	var columns []string
	taken := declaredConstraintNames(table, declared)
	for _, field := range fields {
		if field.StructName != table.StructName {
			continue
		}
		field = WithJSONCheck(field, dialect)
		own = append(own, field)
		columns = append(columns, field.Name)
		if field.Check != "" && field.CheckName != "" {
			taken[field.CheckName] = struct{}{}
		}
	}
	target := describe(dialect)
	names := make(map[string]string)
	number := uint32(1)
	for _, field := range own {
		switch {
		case field.Check == "":
			continue
		case field.CheckName != "":
			names[field.Name] = field.CheckName
		case target.checkNaming == descriptor.CheckNamingTableNumbered:
			names[field.Name] = mysqlname.Check(leaf, number)
			number++
		case target.checkNaming == descriptor.CheckNamingColumnOrConstraint:
			names[field.Name] = field.Name
		case target.checkNaming == descriptor.CheckNamingReferencedColumns:
			name := pgname.CockroachCheck(leaf, field.Check, columns, func(candidate string) bool {
				_, used := taken[candidate]
				return used
			})
			taken[name] = struct{}{}
			names[field.Name] = name
		case target.constraintNaming == descriptor.ConstraintNamingServerHash:
			// Without case, as [takenNames] compares names on this server.
			name := numberedName(DefaultCheckName(table.Name, field.Name), dialect, func(candidate string) bool {
				return heldWithoutCase(taken, candidate)
			})
			taken[name] = struct{}{}
			names[field.Name] = name
		case target.constraintNaming == descriptor.ConstraintNamingTableColumnsSuffix:
			name := pgname.Check(leaf, field.Check, columns, func(candidate string) bool {
				_, used := taken[candidate]
				return used
			})
			taken[name] = struct{}{}
			names[field.Name] = name
		default:
			name := numberedName(DefaultCheckName(table.Name, field.Name), dialect, func(candidate string) bool {
				_, used := taken[candidate]
				return used
			})
			taken[name] = struct{}{}
			names[field.Name] = name
		}
	}
	return names
}

// heldWithoutCase reports whether taken holds name in any case.
func heldWithoutCase(taken map[string]struct{}, name string) bool {
	for held := range taken {
		if strings.EqualFold(held, name) {
			return true
		}
	}
	return false
}

// WrittenColumnCheckNames answers, by column name, the names Ptah writes for
// the CHECKs the columns of table declare without one, on a server that would
// otherwise name each with a hash that differs from one database to the next
// ([descriptor.ConstraintNamingServerHash]). They are the names
// [ColumnCheckNames] gives, so the statement that creates a CHECK and the
// comparison that looks for it agree. Every other dialect answers nil, because
// its server names the CHECK the way the comparison predicts.
func WrittenColumnCheckNames(
	table schemamodel.Table,
	fields []schemamodel.Field,
	declared []schemamodel.Constraint,
	dialect string,
) map[string]string {
	if !writesHashedCheckNames(dialect) {
		return nil
	}
	return ColumnCheckNames(table, fields, declared, dialect)
}

// TableCheckConstraints returns the model constraints declared by a table's
// checks list. An entry names no CHECK, so each name is marked
// [schemamodel.Constraint.NameDerived]: a CHECK the server named satisfies it
// as it satisfies an unnamed declaration, rather than being renamed to it. An
// explicit CHECK with the same expression supersedes the list entry. The names
// the table declares and the names its columns' CHECKs take on
// dialect -- see [ColumnCheckNames] -- are taken, so an entry is numbered past
// them: the server creates a column's CHECK first, and an entry under the same
// name is refused with `check constraint "e_check" already exists`.
func TableCheckConstraints(
	table schemamodel.Table,
	fields []schemamodel.Field,
	declared []schemamodel.Constraint,
	dialect string,
) []schemamodel.Constraint {
	if len(table.Checks) == 0 {
		return nil
	}
	spelled := declaredCheckExpressions(table, declared)
	taken := declaredConstraintNames(table, declared)
	for _, name := range ColumnCheckNames(table, fields, declared, dialect) {
		taken[name] = struct{}{}
	}
	constraints := make([]schemamodel.Constraint, 0, len(table.Checks))
	ordinal := 0
	for _, check := range table.Checks {
		expression := strings.TrimSpace(check)
		if expression == "" {
			continue
		}
		if _, superseded := spelled[expression]; superseded {
			continue
		}
		name := tableCheckConstraintName(table.Name, ordinal, dialect)
		for {
			if _, used := taken[name]; !used {
				break
			}
			ordinal++
			name = tableCheckConstraintName(table.Name, ordinal, dialect)
		}
		taken[name] = struct{}{}
		ordinal++
		constraints = append(constraints, schemamodel.Constraint{
			StructName: table.StructName,
			Name:       name,
			// An entry of the list names no CHECK, so the name is Ptah's
			// ([schemamodel.Constraint.NameDerived]).
			NameDerived:     true,
			Type:            "CHECK",
			Table:           table.QualifiedName(),
			CheckExpression: expression,
		})
	}
	return constraints
}

func declaredConstraintNames(table schemamodel.Table, declared []schemamodel.Constraint) map[string]struct{} {
	taken := make(map[string]struct{}, len(declared))
	for _, constraint := range declared {
		if !ConstraintBelongsToTable(constraint, table) {
			continue
		}
		if name := strings.TrimSpace(constraint.Name); name != "" {
			taken[name] = struct{}{}
		}
	}
	return taken
}

func declaredCheckExpressions(table schemamodel.Table, declared []schemamodel.Constraint) map[string]struct{} {
	spelled := make(map[string]struct{}, len(declared))
	for _, constraint := range declared {
		if strings.EqualFold(constraint.Type, "CHECK") && ConstraintBelongsToTable(constraint, table) {
			spelled[strings.TrimSpace(constraint.CheckExpression)] = struct{}{}
		}
	}
	return spelled
}

func tableCheckConstraintName(tableName string, ordinal int, dialect string) string {
	suffix := ""
	if ordinal > 0 {
		suffix = strconv.Itoa(ordinal)
	}
	return FitCheckName(tableLeaf(tableName)+"_check", suffix, dialect)
}

// FitCheckName reserves space for the number before truncating a derived
// CHECK name. The first entry keeps the server's own truncation, so it
// still matches a constraint PostgreSQL stored under that spelling.
func FitCheckName(base, suffix, dialect string) string {
	return identifierWithSuffix(base, suffix, dialect)
}

// numberedName answers base, or base followed by 1, 2 and on, the first that
// taken answers false for.
func numberedName(base, dialect string, taken func(string) bool) string {
	name := FitCheckName(base, "", dialect)
	for number := 1; taken(name); number++ {
		name = FitCheckName(base, strconv.Itoa(number), dialect)
	}
	return name
}

// DefaultCheckName is the name a column's unnamed CHECK takes on a target that
// names it <table>_<column>_check. Each part is the name the catalog stores,
// so a column spelled `"Status"` of a table spelled `"Cust"`, as a read or a
// quoted SQL name on Oracle gives them, names its CHECK Cust_Status_check,
// which is what the renderer creates. Kept quoted, the name would hold the
// quotes themselves and match nothing the catalog reports.
func DefaultCheckName(table, column string) string {
	return tableLeaf(table) + "_" + sqlident.UnquoteDoubleQuoted(strings.TrimSpace(column)) + "_check"
}

// tableLeaf is the bare name of a table name that may carry its schema.
func tableLeaf(tableName string) string {
	if ref, ok := tableref.Parse(tableName); ok {
		return ref.Name
	}
	return tableName
}

// ConstraintBelongsToTable reports whether constraint is owned by table under
// either the normalized explicit table identity or the struct identity.
// Normalize table-scoped names against the complete table set first: a bare
// name for the default-schema table must not also match a scoped namesake.
func ConstraintBelongsToTable(constraint schemamodel.Constraint, table schemamodel.Table) bool {
	if constraint.Table != "" {
		return constraint.Table == table.QualifiedName()
	}
	return constraint.StructName == table.StructName
}

// IsForeignKeyConstraint reports whether constraint declares a foreign key.
func IsForeignKeyConstraint(constraint schemamodel.Constraint) bool {
	return strings.EqualFold(constraint.Type, "FOREIGN KEY")
}

// ConstraintsByTable groups declarations by the same rule as ConstraintBelongsToTable.
// A namespace pass only needs each table's names. Scanning every constraint
// again for every table makes a sequence of ALTER TABLE statements cubic.
func ConstraintsByTable(declared []schemamodel.Constraint) func(schemamodel.Table) []schemamodel.Constraint {
	byTable := make(map[string][]schemamodel.Constraint)
	byStruct := make(map[string][]schemamodel.Constraint)
	for _, constraint := range declared {
		if constraint.Table != "" {
			byTable[constraint.Table] = append(byTable[constraint.Table], constraint)
		} else {
			byStruct[constraint.StructName] = append(byStruct[constraint.StructName], constraint)
		}
	}
	return func(table schemamodel.Table) []schemamodel.Constraint {
		named := byTable[table.QualifiedName()]
		members := byStruct[table.StructName]
		if len(named) == 0 {
			return members
		}
		return append(slices.Clip(named), members...)
	}
}
