package schemaprep

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
)

// primaryKeyNameRule is what a dialect's descriptor states about the name of a
// primary key.
type primaryKeyNameRule struct {
	unnamed bool
	name    string
}

var primaryKeyNameRules = descriptortable.New(func(described descriptor.Dialect) primaryKeyNameRule {
	return primaryKeyNameRule{unnamed: described.Comparison.PrimaryKeyUnnamed, name: described.Comparison.PrimaryKeyName}
})

// ErrPrimaryKeyNameLost is the class of a primary key name the engine cannot
// give the key, so creating the key would drop the name without a word.
var ErrPrimaryKeyNameLost = errors.New("the engine cannot give the primary key that name")

// PrimaryKeyNameRefusal says why dialect cannot give a primary key the name
// name, and returns "" where it can, or where dialect has no descriptor. The
// engine cannot where its server keeps no name for a primary key
// ([descriptor.Comparison.PrimaryKeyUnnamed]), as ClickHouse's key is a clause
// of the table, and where it gives every primary key a name of its own
// ([descriptor.Comparison.PrimaryKeyName]), as MySQL and MariaDB call each one
// PRIMARY whatever the statement wrote. A name the server compares equal to
// its own, as it compares two index names, asks for nothing it loses: on
// MySQL and MariaDB that is PRIMARY in any ASCII letter case.
//
// The HCL reader refuses a primary_key label by it, and
// [ValidatePrimaryKeyNames] a name in any other format.
func PrimaryKeyNameRefusal(dialect, name string) string {
	rule := primaryKeyNameRules.Get(dialect)
	switch {
	case name == "":
		return ""
	case rule.unnamed:
		return unnamedPrimaryKeyReason(dialect)
	case rule.name == "":
		return ""
	}
	semantics := identifier.ForDialect(dialect)
	if semantics.IndexIdentityKey(name) == semantics.IndexIdentityKey(rule.name) {
		return ""
	}
	return fmt.Sprintf("%s names every primary key %s", dialect, rule.name)
}

// ValidatePrimaryKeyNames refuses the first table of database, in declaration
// order, whose primary key carries a name dialect cannot give it
// ([PrimaryKeyNameRefusal]): any name where the grammar has no named primary
// key, as on ClickHouse, and any name but the server's own where the server
// names every key itself, as MySQL and MariaDB name it PRIMARY. A key is named
// on its table ([schemamodel.Table.PrimaryKeyName]), as a SQL or DBML file
// names it, or by a PRIMARY KEY constraint of the table, as a YAML file or a
// Go annotation names it. The error wraps [ErrPrimaryKeyNameLost].
//
// A schema file load that names its dialect, the render for each target and
// the comparison against each server call it, so a name is refused whichever
// way the desired state arrives. MySQL and MariaDB accept CONSTRAINT items_pk
// PRIMARY KEY (id) and keep the key as PRIMARY, so a file that named it would
// load, plan and apply, and the name would be gone from the database.
func ValidatePrimaryKeyNames(database *schemamodel.Database, dialect string) error {
	if database == nil {
		return nil
	}
	for _, table := range database.Tables {
		names := []string{table.PrimaryKeyName}
		for _, constraint := range database.Constraints {
			if strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") && ConstraintBelongsToTable(constraint, table) {
				names = append(names, constraint.Name)
			}
		}
		for _, name := range names {
			if reason := PrimaryKeyNameRefusal(dialect, name); reason != "" {
				return fmt.Errorf("%w: table %q declares primary key %q, and %s, so the key cannot carry the name; remove the name",
					ErrPrimaryKeyNameLost, table.QualifiedName(), name, reason)
			}
		}
	}
	return nil
}

// unnamedPrimaryKeyReason is the reason a dialect whose primary key has no
// name ([descriptor.Comparison.PrimaryKeyUnnamed]) refuses every name for it.
func unnamedPrimaryKeyReason(dialect string) string {
	return dialect + " keeps no name for a primary key, which is a clause of the table"
}
