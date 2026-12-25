package builtindialects

// The tables below state each engine's type for the names a migration tool
// offers for any database, for descriptor.Conversion.PortableTypes.
//
// A name the engine or its renderer reads as the same type stays: the renderer
// writes a declared type in the engine's own spelling, as it does for every
// other source. Another name becomes the type Liquibase 5.0.4 writes for the
// engine, which is the type a history run by Liquibase holds, except that a
// length Liquibase puts on a large-object type is left out. A name Liquibase
// writes unchanged although the engine has no such type is absent, so an import
// refuses it.

// postgresFamilyPortableTypes is measured on PostgreSQL 18 and CockroachDB
// v26.4.3. An integer type takes no display width there, and `mediumint` is a
// type of neither. Liquibase stores a `blob` as the OID of a large object and
// every other binary type as BYTEA.
func postgresFamilyPortableTypes() map[string]string {
	return map[string]string{
		"bigint": "bigint", "int": "int", "smallint": "smallint", "tinyint": "smallint",
		"decimal": "decimal{args}", "numeric": "numeric{args}", "currency": "decimal", "smallmoney": "decimal",
		"double": "double precision", "float": "float{args}", "real": "real",
		"boolean": "boolean", "bit": "bit{args}", "bit string": "bit{args}",
		"char": "char{length}", "nchar": "nchar{length}", "varchar": "varchar{length}", "nvarchar": "varchar{length}",
		"text": "text", "tinytext": "text", "mediumtext": "text", "clob": "text", "nclob": "text",
		"blob": "oid", "tinyblob": "bytea", "mediumblob": "bytea", "longblob": "bytea", "binary": "bytea", "varbinary": "bytea",
		"date": "date", "time": "time{args}", "timetz": "time{args} with time zone",
		"datetime": "timestamp{args}", "datetime2": "timestamp{args}", "smalldatetime": "timestamp{args}",
		"timestamp": "timestamp{args}", "timestamptz": "timestamp{args} with time zone",
		"uuid": "uuid", "xml": "xml", "geometry": "geometry{args}", "geography": "geography{args}",
	}
}

// cockroachPortableTypes differs from the family where CockroachDB does: it
// has no NCHAR and no XML, and its own BLOB is BYTES, while it stores no large
// objects an OID could name.
func cockroachPortableTypes() map[string]string {
	types := postgresFamilyPortableTypes()
	types["nchar"] = "char{length}"
	types["blob"] = "blob"
	delete(types, "xml")
	return types
}

// mysqlPortableTypes is measured on MySQL 26.10. TINYINT(1) is the type
// Liquibase gives one bit, as it does a boolean. A DATETIME keeps six digits of a
// second, and Liquibase writes a longer precision as six.
func mysqlPortableTypes() map[string]string {
	return map[string]string{
		"bigint": "bigint{args}", "int": "int{args}", "mediumint": "mediumint{args}",
		"smallint": "smallint{args}", "tinyint": "tinyint{args}", "unsigned": "unsigned",
		"decimal": "decimal{args}", "numeric": "numeric{args}", "currency": "decimal", "smallmoney": "decimal",
		"double": "double{args}", "float": "float{args}", "real": "real{args}",
		"boolean": "boolean", "bit": "tinyint(1)", "bit string": "bit{args}",
		"char": "char{length}", "nchar": "nchar{length}", "varchar": "varchar{length!}", "nvarchar": "nvarchar{length!}",
		"text": "text", "tinytext": "tinytext", "mediumtext": "mediumtext", "clob": "longtext",
		"nclob": "longtext character set utf8",
		"blob":  "blob", "tinyblob": "tinyblob", "mediumblob": "mediumblob", "longblob": "longblob",
		"binary": "binary{args}", "varbinary": "varbinary{args!}",
		"date": "date", "time": "time{args}", "timetz": "time{args}",
		"datetime": "datetime{fraction}", "datetime2": "datetime{fraction}", "smalldatetime": "datetime{fraction}",
		"timestamp": "timestamp{args}", "timestamptz": "timestamp{args}",
		"uuid": "char(36)", "xml": "longtext", "geometry": "geometry{args}",
	}
}

// mariadbPortableTypes differs from MySQL's where Liquibase does: MariaDB has
// a UUID type, and Liquibase keeps its BIT. Measured on MariaDB 12.3.
func mariadbPortableTypes() map[string]string {
	types := mysqlPortableTypes()
	types["bit"] = "bit{args}"
	types["uuid"] = "uuid"
	return types
}

// clickhousePortableTypes is measured on ClickHouse 26.12. It has no type for
// a string of bits, for a time of day with a zone, or for XML, and its reader
// refuses a time of day.
func clickhousePortableTypes() map[string]string {
	types := map[string]string{
		"bigint": "bigint", "int": "int", "mediumint": "int", "smallint": "smallint", "tinyint": "Int8",
		"decimal": "decimal{args}", "numeric": "numeric{args}", "currency": "decimal", "smallmoney": "decimal",
		"double": "double", "float": "float", "real": "real", "boolean": "boolean", "bit": "boolean",
		"date": "date", "datetime": "datetime", "datetime2": "datetime", "smalldatetime": "datetime",
		"timestamp": "timestamp", "timestamptz": "timestamptz", "uuid": "uuid",
	}
	for _, name := range []string{"char", "nchar", "varchar", "nvarchar", "text", "tinytext", "mediumtext", "clob", "nclob"} {
		types[name] = "text"
	}
	for _, name := range []string{"blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary"} {
		types[name] = "blob"
	}
	return types
}

// sqlitePortableTypes follows Liquibase throughout. SQLite accepts any type
// name and takes the column's affinity from it, so a name kept for its
// spelling would change how a value is stored: under the name `uuid` a value
// made of digits alone becomes a number.
func sqlitePortableTypes() map[string]string {
	types := map[string]string{
		"bigint": "bigint{args}", "int": "integer", "mediumint": "mediumint{args}",
		"smallint": "smallint{args}", "tinyint": "tinyint{args}", "unsigned": "unsigned",
		"decimal": "decimal{args}", "numeric": "numeric{args}", "currency": "real", "smallmoney": "real",
		"double": "double{args}", "float": "float{args}", "real": "real",
		"boolean": "boolean", "bit": "boolean", "bit string": "boolean{args}",
		"char": "char{args}", "nchar": "nchar{args}", "varchar": "varchar{args}", "nvarchar": "nvarchar{args}",
		"date": "date", "time": "time", "timetz": "time", "uuid": "text", "xml": "text",
		"geometry": "geometry{args}", "geography": "geography{args}",
	}
	for _, name := range []string{
		"text", "tinytext", "mediumtext", "clob", "nclob",
		"datetime", "datetime2", "smalldatetime", "timestamp", "timestamptz", "timestampltz",
	} {
		types[name] = "text"
	}
	for _, name := range []string{"blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary"} {
		types[name] = "blob"
	}
	return types
}

// sqlserverPortableTypes is measured on SQL Server 2022. An integer type takes
// no display width there, and Liquibase writes a string of bits as one bit,
// which loses the rest of it. A GEOMETRY column takes no shape and no spatial
// reference: each value carries its own.
func sqlserverPortableTypes() map[string]string {
	types := map[string]string{
		"bigint": "bigint", "int": "int", "mediumint": "int", "smallint": "smallint", "tinyint": "tinyint",
		"decimal": "decimal{args}", "numeric": "numeric{args}", "currency": "money", "smallmoney": "smallmoney",
		"double": "double precision", "float": "float{args}", "real": "real", "boolean": "bit", "bit": "bit",
		"char": "char{length}", "nchar": "nchar{length}", "varchar": "varchar{length}", "nvarchar": "nvarchar{length}",
		"binary": "binary{args}", "varbinary": "varbinary{args}",
		"date": "date", "time": "time{args}", "timetz": "time{args}",
		"datetime": "datetime", "datetime2": "datetime2{args}", "smalldatetime": "smalldatetime",
		"timestamp": "timestamp{args}", "timestamptz": "timestamp{args} with time zone", "timestampltz": "datetime2{args}",
		"uuid": "uniqueidentifier", "xml": "xml", "geometry": "geometry", "geography": "geography",
	}
	for _, name := range []string{"text", "tinytext", "mediumtext", "clob", "nclob"} {
		types[name] = "text"
	}
	for _, name := range []string{"blob", "tinyblob", "mediumblob", "longblob"} {
		types[name] = "blob"
	}
	return types
}

// oraclePortableTypes is measured on Oracle 23.26. Liquibase stores a time of
// day in a DATE there. A RAW needs a length, so a binary column declared without
// one is a BLOB. Liquibase writes NUMBER(38, 0) for an unsigned integer.
func oraclePortableTypes() map[string]string {
	types := map[string]string{
		"bigint": "bigint", "int": "int", "mediumint": "int", "smallint": "smallint", "tinyint": "number(3)",
		"decimal": "decimal{args}", "numeric": "number{args}", "currency": "number(15,2)", "smallmoney": "number(15,2)",
		"double": "double precision", "float": "float{args}", "real": "real", "boolean": "boolean", "bit": "boolean",
		"char": "char{args}", "nchar": "nchar{args}", "varchar": "varchar{args}", "nvarchar": "nvarchar2{args!}",
		"nclob": "nclob", "binary": "raw{args!}|blob", "varbinary": "raw{args!}|blob",
		"date": "date", "time": "date", "timetz": "date",
		"datetime": "timestamp{args}", "datetime2": "timestamp{args}", "smalldatetime": "timestamp{args}",
		"timestamp": "timestamp{args}", "timestamptz": "timestamp{args} with time zone",
		"timestampltz": "timestamp{args} with local time zone",
		"uuid":         "raw(16)", "xml": "xmltype", "geometry": "geometry{args}", "geography": "geography{args}",
		"unsigned integer": "number(38)",
	}
	for _, name := range []string{"text", "tinytext", "mediumtext", "clob"} {
		types[name] = "clob"
	}
	for _, name := range []string{"blob", "tinyblob", "mediumblob", "longblob"} {
		types[name] = "blob"
	}
	return types
}
