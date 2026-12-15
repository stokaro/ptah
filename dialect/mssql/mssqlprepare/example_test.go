package mssqlprepare_test

import (
	"context"
	"fmt"

	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/dialect/mssql/mssqlprepare"
)

// ExampleService_PrepareTables resolves the collation a column that names
// none takes from the database the read connected to; a column that names
// its own keeps it.
func ExampleService_PrepareTables() {
	request := schemapreparation.Request{
		Target: "sqlserver",
		Tables: []schemapreparation.Table{{Desired: schemacapture.TableDeclaration{
			Table: schemamodel.Table{Name: "t"},
			Fields: []schemamodel.Field{
				{Name: "plain", Type: "nvarchar(20)"},
				{Name: "named", Type: "nvarchar(20)", Collate: "Latin1_General_BIN"},
			},
		}}},
		DatabaseCollation: "SQL_Latin1_General_CP1_CI_AS",
	}
	result, err := mssqlprepare.Service{}.PrepareTables(context.Background(), request)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(result.Tables[0].InheritedCollations)
	// Output:
	// map[plain:SQL_Latin1_General_CP1_CI_AS]
}
