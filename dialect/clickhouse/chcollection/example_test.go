package chcollection_test

import (
	"fmt"

	"ptah.run/dialect/clickhouse/chcollection"
)

// ExampleNewItem declares one value in the schema and one in an environment
// variable. A statement names a variable for both, so neither value stands in a
// plan or a migration file.
func ExampleNewItem() {
	items := []chcollection.Item{
		chcollection.NewItem("user", "reader"),
		chcollection.NewItem("password", "$PTAH_SECRET_WAREHOUSE"),
	}

	fmt.Println(chcollection.FormatItems("warehouse", items))
	fmt.Println(items[0].Declared())

	// Output:
	// user = $PTAH_SECRET_COLLECTION_WAREHOUSE_USER, password = $PTAH_SECRET_WAREHOUSE
	// [secret]
}
