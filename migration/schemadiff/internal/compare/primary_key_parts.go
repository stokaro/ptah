package compare

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
)

// KeptPrimaryKey is a primary key the database holds with a sort direction or a
// prefix length on a column, where the desired table states none for the key. The
// comparison keeps it as it is.
type KeptPrimaryKey struct {
	// Table is the table as the desired schema names it.
	Table string
	// Key is the key the database holds, the way a schema file declares it.
	Key string
}

// CheckPrimaryKeyParts refuses an in-place key change when either key has
// part options the ALTER PRIMARY KEY planner cannot carry in both directions,
// on a target that reads them ([descriptor.Comparison.PrimaryKeyParts]).
// Creating the table and comparing a key with its own description are supported.
//
// A source that lists the parts of a key ([schemamodel.Table.PrimaryKeyParts])
// states the direction of each: an SQL table key and an HCL primary_key block,
// where a column written without one is ascending, and a read of a database. A Go
// annotation, a YAML file and an SQL key written on its column list no parts and
// have no word for a direction or a prefix length. Their key is the one the
// database holds over the same columns, so it is no difference, and it is answered
// among the kept keys for a caller to say so. Refused there, a database with one
// such key could not be compared with a Go or a YAML schema at all.
func CheckPrimaryKeyParts(
	desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics,
) ([]KeptPrimaryKey, error) {
	target, _ := platform.Lookup(dialect)
	if !target.Comparison.PrimaryKeyParts {
		return nil, nil
	}
	live := make(map[tableIdentity]catalog.Constraint, len(current.Tables))
	for _, table := range current.Tables {
		live[newQualifiedTableIdentity(table.QualifiedName(), semantics)] = catalog.Constraint{}
	}
	for _, key := range current.Constraints {
		if strings.EqualFold(key.Type, "PRIMARY KEY") {
			live[newQualifiedTableIdentity(key.QualifiedTableName(), semantics)] = key
		}
	}
	replaced := make(map[tableIdentity]bool)
	for _, key := range diff.ConstraintsRemoved {
		if strings.EqualFold(key.Type, "PRIMARY KEY") {
			replaced[newQualifiedTableIdentity(key.TableName, semantics)] = true
		}
	}
	// A key renamed in place is the key it was, parts included.
	for _, key := range diff.ConstraintsAdded {
		if constraintscope.PrimaryKeyRename(key) {
			delete(replaced, newQualifiedTableIdentity(key.TableName, semantics))
		}
	}
	var kept []KeptPrimaryKey
	for _, table := range desired.Tables {
		ref := newQualifiedTableIdentity(table.QualifiedName(), semantics)
		key, exists := live[ref]
		if !exists {
			continue
		}
		parts := key.PrimaryKeyParts
		if len(parts) == 0 && !slices.ContainsFunc(table.PrimaryKeyParts, func(part schemamodel.PrimaryKeyPart) bool {
			return part.Prefix != "" || part.Desc
		}) {
			continue
		}
		if !replaced[ref] && len(table.PrimaryKeyParts) == 0 {
			kept = append(kept, KeptPrimaryKey{Table: table.QualifiedName(), Key: heldPrimaryKey(key)})
			continue
		}
		if !replaced[ref] && slices.EqualFunc(table.PrimaryKeyParts, parts, func(declared schemamodel.PrimaryKeyPart, observed catalog.IndexPart) bool {
			return declared.Prefix == observed.Prefix && declared.Desc == observed.Desc &&
				semantics.ColumnIdentityKey(declared.Name) == semantics.ColumnIdentityKey(observed.Name)
		}) {
			continue
		}
		return nil, fmt.Errorf("%w: changing the primary key of %q with a prefix length or sort direction is unsupported; "+
			"the database holds %s, so declare that key, or replace it in a migration of its own",
			ptaherr.ErrUnsupportedFeature, table.QualifiedName(), heldPrimaryKey(key))
	}
	return kept, nil
}

// heldPrimaryKey spells the key the database holds the way a schema file
// declares it.
func heldPrimaryKey(key catalog.Constraint) string {
	columns := slices.Clone(key.ColumnNamesOrDefault())
	if len(columns) == 0 {
		return "no primary key"
	}
	if len(key.PrimaryKeyParts) > 0 {
		columns = columns[:0]
	}
	for _, part := range key.PrimaryKeyParts {
		column := part.Name
		if part.Prefix != "" {
			column += "(" + part.Prefix + ")"
		}
		if part.Desc {
			column += " DESC"
		}
		columns = append(columns, column)
	}
	return "PRIMARY KEY (" + strings.Join(columns, ", ") + ")"
}
