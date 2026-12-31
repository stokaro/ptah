package atlasfilter

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexbacking"
)

// LiveKeys are the primary keys a read of the database holds, by table. The
// comparison pairs a declared primary key with the database's key on the same
// table whatever either is named, so the desired side names a declared key by
// the name of that key, and one selector leaves out the same key on both
// sides. A declaration predicts the name of a key it leaves unnamed, and the
// server may hold the key under another name: one an author gave it, or one a
// renamed table kept. A UNIQUE is paired by its name, so the name the
// declaration predicts is the one to name it by, and LiveKeys holds none.
//
// They also hold the schema of each installed extension, the kind of each
// relation, and the enums. A declaration can leave the schema of an extension
// out, name an existing relation without declaring it, or write the schema and
// the name of an enum in one text.
//
// The zero value holds no read, and the desired side then names a key by the
// name it predicts. LiveKeys is comparable, and two values are equal when they
// hold the same read.
type LiveKeys struct {
	read *liveRead
}

// liveRead holds the names [LiveKeys] takes from a read.
type liveRead struct {
	tables     []livePrimaryKey
	extensions map[string]string
	relations  []objectName
	enums      []objectName
}

// livePrimaryKey is the primary key of one table: its name, its columns, and
// whether the table holds one.
type livePrimaryKey struct {
	schema, table string
	name          string
	columns       []string
	held          bool
}

// KeysOf returns the primary keys db holds: each constraint row, and each key
// the read reports through its index alone, as MariaDB does for an account that
// sees no constraint row. A nil db holds no read.
func KeysOf(db *catalog.Database) LiveKeys {
	if db == nil {
		return LiveKeys{}
	}
	read := &liveRead{
		tables: make([]livePrimaryKey, 0, len(db.Tables)), extensions: installedExtensions(db.FeatureObjects),
		relations: readRelations(db),
	}
	for _, enum := range db.Enums {
		read.enums = append(read.enums, objectName{kind: "enum", schema: enum.Schema, name: enum.Name})
	}
	for _, view := range db.UnreadViews {
		read.relations = append(read.relations, objectName{kind: "view", schema: view.Schema, name: view.Name})
	}
	for _, table := range db.UnreadTables {
		read.relations = append(read.relations, objectName{kind: "table", schema: table.Identity.Schema.Authored(), name: table.Identity.Name.Source})
	}
	for _, table := range db.Tables {
		read.tables = append(read.tables, livePrimaryKey{schema: table.Schema, table: table.Name})
	}
	at := func(schema, table string) *livePrimaryKey {
		for i := range read.tables {
			if read.tables[i].schema == schema && read.tables[i].table == table {
				return &read.tables[i]
			}
		}
		return nil
	}
	for _, constraint := range db.Constraints {
		if key := at(constraint.Schema, constraint.TableName); key != nil && indexbacking.KindOf(constraint.Type) == indexbacking.PrimaryKey {
			key.name, key.columns, key.held = constraint.Name, slices.Clone(constraint.ColumnNamesOrDefault()), true
		}
	}
	for _, index := range db.Indexes {
		if key := at(index.Schema, index.TableName); key != nil && index.IsPrimary && !key.held {
			key.name, key.columns, key.held = index.Name, slices.Clone(index.Columns), true
		}
	}
	return LiveKeys{read: read}
}

// installedExtensions maps each extension of a read to its schema. A read holds
// its own values, so one that cannot be copied is left to the filter of the read
// to report.
func installedExtensions(objects schemaext.Objects) map[string]string {
	owned, err := ownedExtensions(objects)
	if err != nil {
		return nil
	}
	installed := make(map[string]string, len(owned))
	for _, extension := range owned {
		installed[extension.name] = extension.schema
	}
	return installed
}

// extensionSchema returns the schema the database has the extension name in,
// and whether it has one.
func (k LiveKeys) extensionSchema(name string) (string, bool) {
	if k.read == nil {
		return "", false
	}
	schema, held := k.read.extensions[name]
	return schema, held
}

// primary returns the name of the database's primary key on the declared
// table, in the schema each one resolves to, and whether the database holds
// one there.
func (k LiveKeys) primary(s *exclusionState, table schemamodel.Table) (string, bool) {
	key, held := k.primaryKey(s, table)
	return key.name, held
}

// primaryColumns returns the columns of the database's primary key on the
// declared table, or none where the database holds no key there.
func (k LiveKeys) primaryColumns(s *exclusionState, table schemamodel.Table) []string {
	key, _ := k.primaryKey(s, table)
	return key.columns
}

func (k LiveKeys) primaryKey(s *exclusionState, table schemamodel.Table) (livePrimaryKey, bool) {
	if k.read == nil {
		return livePrimaryKey{}, false
	}
	schema := s.effectiveSchema(table.Schema)
	for _, key := range k.read.tables {
		if key.held && key.table == table.Name && s.effectiveSchema(key.schema) == schema {
			return key, true
		}
	}
	return livePrimaryKey{}, false
}

// enumWrittenAs returns the enum of the read that a declaration writes as text,
// its name alone or behind its schema. Of two such enums, app.mood is the type
// mood of the schema app, as the comparison reads it.
func (k LiveKeys) enumWrittenAs(s *exclusionState, text string) (objectName, bool) {
	if k.read == nil {
		return objectName{}, false
	}
	var whole objectName
	found := false
	for _, held := range k.read.enums {
		schema := s.effectiveSchema(held.schema)
		if schema+"."+held.name == text {
			return held, true
		}
		if held.name == text && schema == s.defaultSchema {
			whole, found = held, true
		}
	}
	return whole, found
}
