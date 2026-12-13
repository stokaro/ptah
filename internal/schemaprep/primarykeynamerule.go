package schemaprep

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

// ErrPrimaryKeyNameLost is the class of a primary key name the engine cannot
// give the key, so creating the key would drop the name without a word.
var ErrPrimaryKeyNameLost = errors.New("the engine cannot give the primary key that name")

// PrimaryKeyNameRefusal says why dialect cannot give a primary key the name
// name, and returns "" where it can, or where dialect has no descriptor. The
// engine cannot where its server keeps no name for a primary key
// ([descriptor.Comparison.PrimaryKeyUnnamed]), as ClickHouse's key is a clause
// of the table, and where it gives every primary key a name of its own
// ([descriptor.Comparison.PrimaryKeyName]), as MySQL and MariaDB call each one
// PRIMARY whatever the statement wrote. A name spelling the server's own asks
// for nothing it loses.
//
// The HCL reader refuses a primary_key label by it. A schema file in another
// format is refused by the narrower [ValidatePrimaryKeyNames], and both read
// the first case through [unnamedPrimaryKeyReason].
func PrimaryKeyNameRefusal(dialect, name string) string {
	described, ok := platform.Lookup(dialect)
	switch {
	case !ok || name == "":
		return ""
	case described.Comparison.PrimaryKeyUnnamed:
		return unnamedPrimaryKeyReason(dialect)
	case described.Comparison.PrimaryKeyName == "" || strings.EqualFold(name, described.Comparison.PrimaryKeyName):
		return ""
	}
	return fmt.Sprintf("%s names every primary key %s", dialect, described.Comparison.PrimaryKeyName)
}

// ValidatePrimaryKeyNames refuses the first table of database, in declaration
// order, whose primary key carries a name where dialect's grammar has no named
// primary key ([descriptor.Comparison.PrimaryKeyUnnamed]), as on ClickHouse.
// The error wraps [ErrPrimaryKeyNameLost].
//
// A schema file load that names its dialect, the render for each target and
// the comparison against each server call it, so a name is refused whichever
// way the desired state arrives.
//
// It follows the engine's grammar, as a SQL file is read in it. MySQL and
// MariaDB accept CONSTRAINT items_pk PRIMARY KEY (id) and name the key
// PRIMARY, so a SQL or DBML file naming the key there loads, as the statement
// runs on the server. The HCL reader refuses that name too
// ([PrimaryKeyNameRefusal]).
func ValidatePrimaryKeyNames(database *schemamodel.Database, dialect string) error {
	described, ok := platform.Lookup(dialect)
	if database == nil || !ok || !described.Comparison.PrimaryKeyUnnamed {
		return nil
	}
	for _, table := range database.Tables {
		if table.PrimaryKeyName != "" {
			return fmt.Errorf("%w: table %q declares primary key %q, and %s, so the key cannot carry the name; remove the name",
				ErrPrimaryKeyNameLost, table.QualifiedName(), table.PrimaryKeyName, unnamedPrimaryKeyReason(dialect))
		}
	}
	return nil
}

// unnamedPrimaryKeyReason is the reason a dialect whose primary key has no
// name ([descriptor.Comparison.PrimaryKeyUnnamed]) refuses every name for it.
func unnamedPrimaryKeyReason(dialect string) string {
	return dialect + " keeps no name for a primary key, which is a clause of the table"
}
