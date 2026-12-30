package introspect

import (
	"fmt"
	"io"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgobjects"
	"ptah.run/internal/pgsettings"
)

// omitPostgresDeclarations runs on the private conversion for Go output.
// Go annotations cannot express these SQL and HCL declarations.
func omitPostgresDeclarations(db *schemamodel.Database, w io.Writer) error {
	for _, ref := range db.FeatureObjects.Refs() {
		if string(ref.Kind) != string(pgobjects.Kind) {
			continue
		}
		obj, _, err := db.FeatureObjects.Get(ref)
		if err != nil {
			return err
		}
		d, ok := obj.Value.(*pgobjects.Definition)
		if !ok {
			return fmt.Errorf("unexpected PostgreSQL declaration %T", obj.Value)
		}
		fmt.Fprintf(w, "note: Go annotations cannot declare %s %q. Use ptah db read for its SQL declaration.\n", d.Class, d.Name)
		db.FeatureObjects = db.FeatureObjects.Without(ref)
	}
	for i := range db.Tables {
		table := &db.Tables[i]
		for _, class := range pgsettings.Classes() {
			kind := pgsettings.Kind(class)
			_, has, err := table.Facets.Get(kind)
			if err != nil {
				return err
			}
			if has {
				fmt.Fprintf(w, "note: Go annotations cannot declare %s on table %q. Use ptah db read for its SQL declaration.\n", class, table.QualifiedName())
				table.Facets = table.Facets.Without(kind)
			}
		}
	}
	return nil
}
