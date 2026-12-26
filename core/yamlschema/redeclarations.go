package yamlschema

import (
	"fmt"
	"slices"

	"ptah.run/core/schemamodel"
)

// declarationNames tracks the document entries behind a resolved identity.
// The common model folds declarations while finalizing. By then the keys
// that would help the author resolve a collision are gone.
type declarationNames[K comparable] map[K]string

func (d declarationNames[K]) add(identity K, object, entry string) error {
	if first, exists := d[identity]; exists {
		return fmt.Errorf("parse YAML schema: %s is declared by both %s and %s", object, first, entry)
	}
	d[identity] = entry
	return nil
}

type enumDeclaration struct {
	values []string
	entry  string
}

type enumDeclarations map[string]enumDeclaration

func (d enumDeclarations) add(db *schemamodel.Database, enum schemamodel.Enum, entry string) error {
	if first, exists := d[enum.Name]; exists {
		if !slices.Equal(first.values, enum.Values) {
			return fmt.Errorf("parse YAML schema: enum %q has conflicting values in %s and %s. Declare a distinct named enum under enums", enum.Name, first.entry, entry)
		}
		return nil
	}
	d[enum.Name] = enumDeclaration{values: enum.Values, entry: entry}
	db.Enums = append(db.Enums, enum)
	return nil
}

func checkIndexNames(db *schemamodel.Database, entries []string) error {
	type indexIdentity struct{ owner, name string }
	declared := make(declarationNames[indexIdentity], len(entries))
	for i, owner := range db.IndexOwners() {
		index := db.Indexes[i]
		owner = firstNonEmpty(owner, index.TableName, index.StructName)
		identity := indexIdentity{owner: owner, name: index.Name}
		if err := declared.add(identity, fmt.Sprintf("index %q on %q", index.Name, owner), entries[i]); err != nil {
			return err
		}
	}
	return nil
}
