// Package mysqlengine reads the storage engine of a MySQL or MariaDB table. A
// declaration states it in a common field, an `engine` every target reads, or
// among the options the MySQL owner keeps for the table
// ([mysqlschema.DesiredTable]), and the server reports it under one name of
// several it accepts. The comparison, the prediction of a created table and the
// lowering of a declaration share these answers.
package mysqlengine

import (
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mysql/mysqlschema"
)

// Default is the engine a server gives a table whose CREATE TABLE names none,
// unless default_storage_engine says otherwise.
const Default = "InnoDB"

// aliases are the second names the servers accept for an engine, each with the
// name information_schema.TABLES.ENGINE then reports. Measured on MySQL
// 8.4.13 and MariaDB 12.3.3, which writes MRG_MyISAM. MARIA is a name of
// MariaDB alone, and MySQL refuses it as an unknown engine.
var aliases = map[string]string{
	"HEAP":     "MEMORY",
	"INNOBASE": "InnoDB",
	"MARIA":    "Aria",
	"MERGE":    "MRG_MYISAM",
}

// Stored returns the name the server reports for a table created with engine:
// the engine an alias stands for, and any other name as it is written.
func Stored(engine string) string {
	engine = strings.TrimSpace(engine)
	if name, found := aliases[strings.ToUpper(engine)]; found {
		return name
	}
	return engine
}

// Same reports whether two names are one engine. The server reads them without
// regard to case.
func Same(left, right string) bool {
	return strings.EqualFold(Stored(left), Stored(right))
}

// Declared returns the options table declares, with the common engine where
// they name none, and nil where the table declares neither. An engine among the
// options is stated for the target, so it goes before the common one, as it
// does in CREATE TABLE. The properties of the target must be decoded.
func Declared(table schemamodel.Table) (*mysqlschema.DesiredTable, error) {
	options, _, err := schemaext.FacetAs[*mysqlschema.DesiredTable](table.Facets, mysqlschema.TableKind)
	if err != nil {
		return nil, err
	}
	engine := strings.TrimSpace(table.Engine)
	if engine == "" || (options != nil && options.Engine != "") {
		return options, nil
	}
	if options == nil {
		options = &mysqlschema.DesiredTable{}
	}
	options.Engine = engine
	return options, mysqlschema.ValidateDesiredTable(options)
}
