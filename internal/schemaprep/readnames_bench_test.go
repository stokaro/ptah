package schemaprep_test

import (
	"fmt"
	"testing"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

func BenchmarkRespellReadNamesManyTables(b *testing.B) {
	db := new(schemamodel.Database)
	for i := range 400 {
		db.Tables = append(db.Tables, schemamodel.Table{Name: fmt.Sprintf("t%d", i), Schema: "app"})
	}
	names := schemaprep.DeclaredNamesOf(db, "app", "mysql")
	for b.Loop() {
		if _, err := schemaprep.RespellReadNames(db, names, catalog.NameFoldingUnknown); err != nil {
			b.Fatal(err)
		}
	}
}
