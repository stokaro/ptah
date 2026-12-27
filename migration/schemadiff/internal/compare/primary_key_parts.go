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
)

// CheckPrimaryKeyParts refuses an in-place key change when either key has
// part options the ALTER PRIMARY KEY planner cannot carry in both directions.
// Creating the table and comparing a key with its own description are supported.
func CheckPrimaryKeyParts(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) error {
	target, _ := platform.Lookup(dialect)
	if !target.Grammar.Keys.Options {
		return nil
	}
	live := make(map[tableIdentity][]catalog.IndexPart, len(current.Tables))
	for _, table := range current.Tables {
		live[newQualifiedTableIdentity(table.QualifiedName(), semantics)] = nil
	}
	for _, key := range current.Constraints {
		if strings.EqualFold(key.Type, "PRIMARY KEY") {
			live[newQualifiedTableIdentity(key.QualifiedTableName(), semantics)] = key.PrimaryKeyParts
		}
	}
	replaced := make(map[tableIdentity]bool)
	for _, key := range diff.ConstraintsRemoved {
		if strings.EqualFold(key.Type, "PRIMARY KEY") {
			replaced[newQualifiedTableIdentity(key.TableName, semantics)] = true
		}
	}
	for _, table := range desired.Tables {
		ref := newQualifiedTableIdentity(table.QualifiedName(), semantics)
		parts, exists := live[ref]
		if !exists {
			continue
		}
		if len(parts) == 0 && !slices.ContainsFunc(table.PrimaryKeyParts, func(part schemamodel.PrimaryKeyPart) bool {
			return part.Prefix != "" || part.Desc
		}) {
			continue
		}
		if !replaced[ref] && slices.EqualFunc(table.PrimaryKeyParts, parts, func(declared schemamodel.PrimaryKeyPart, observed catalog.IndexPart) bool {
			return declared.Prefix == observed.Prefix && declared.Desc == observed.Desc &&
				semantics.ColumnIdentityKey(declared.Name) == semantics.ColumnIdentityKey(observed.Name)
		}) {
			continue
		}
		return fmt.Errorf("%w: changing the primary key of %q with a prefix length or sort direction is unsupported",
			ptaherr.ErrUnsupportedFeature, table.QualifiedName())
	}
	return nil
}
