package sqlschema

import (
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
)

// releaseKeyIndexes takes out of the table the indexes the server built for
// foreign keys that an index over covering begins with, which the server drops
// when it builds that index; see [keyIndex]. It runs before the added index is
// named, because the server frees the name first: measured, `FOREIGN KEY (a)
// ...` followed by `ALTER TABLE c ADD UNIQUE (a)` leaves one index, `a`.
func (t alterTarget) releaseKeyIndexes(covering candidateKey) {
	naming, ok := namingFor(t.sourcePlatform)
	if !ok {
		return
	}
	for _, released := range t.keys.releaseCoveredBy(t.qualified, covering, naming) {
		t.removeModelIndex(released.name)
	}
}

// releaseKeyIndexes is [alterTarget.releaseKeyIndexes] for the index a CREATE
// INDEX of its own builds on the table holder names.
func (d *Document) releaseKeyIndexes(databases []*schemamodel.Database, holder indexRelation, index schemamodel.Index, sourcePlatform string) {
	target := alterTarget{
		qualified: holder.qualified, table: holder.table, structName: holder.table.StructName,
		databases: databases, sourcePlatform: sourcePlatform, document: d, keys: &d.keys,
	}
	whole := len(index.Parts)
	if at := slices.IndexFunc(index.Parts, func(part schemamodel.IndexPart) bool { return part.Prefix != "" || part.Name == "" }); at >= 0 {
		whole = at
	}
	target.releaseKeyIndexes(indexCandidate(index).leading(whole))
}

// releaseForPrimaryKey is [alterTarget.releaseKeyIndexes] for the table's
// primary key, which an operation just added. Measured on MariaDB 12.3.3 and
// MySQL 26.10.0, a key over the first characters of a column stands in for no
// key's index.
func (t alterTarget) releaseForPrimaryKey() {
	key := ascending(t.table.PrimaryKey)
	for i, part := range t.table.PrimaryKeyParts {
		if part.Prefix != "" {
			t.releaseKeyIndexes(key.leading(i))
			return
		}
		if i < len(key.descending) {
			key.descending[i] = part.Desc
		}
	}
	t.releaseKeyIndexes(key)
}

// buildKeyIndex records the index the server builds for a foreign key an ALTER
// TABLE adds, by the rule [keyIndex] states: none where an index the table
// declares covers the key, none where a built index over more columns begins
// with the key's, and otherwise one that replaces every built index the key's
// columns begin with. derived is whether the reader derived the key's name
// rather than reading one the statement wrote.
//
// The index takes the name a MySQL `ADD FOREIGN KEY name (columns)` clause
// gives it, the key's own name when the statement wrote one, and otherwise its
// first column's, `_2` and on when that is taken. Measured on MySQL 8.4.11 and
// 26.7.0 and MariaDB 11.8.9 and 12.3.3:
//
//	the table holds          ALTER TABLE c ...                        indexes of c
//	CONSTRAINT fk FK (a)     ADD CONSTRAINT fk2 FK (a)                fk2 (a)
//	CONSTRAINT fk FK (a, b)  ADD CONSTRAINT fk2 FK (a)                fk (a, b)
//	CONSTRAINT fk FK (a)     ADD CONSTRAINT fk2 FK (a, b)             fk2 (a, b)
//	KEY a (b)                ADD FOREIGN KEY (a) ...                  a (b), a_2 (a)
//	nothing                  ADD FOREIGN KEY idx (a) ..., on MySQL    idx (a)
func (t alterTarget) buildKeyIndex(key string, derived bool, columns []string) {
	naming, ok := namingFor(t.sourcePlatform)
	clause := t.statement.clause
	t.statement.clause = nil
	if !ok || len(columns) == 0 {
		return
	}
	exclude := ""
	if clause != nil {
		exclude = clause.Name
	}
	if t.declaredCoverage(exclude).covers(columns, naming) || t.keys.reusable(t.qualified, columns, naming) {
		if clause != nil {
			t.removeModelIndex(clause.Name)
		}
		return
	}
	for _, released := range t.keys.releaseCoveredBy(t.qualified, ascending(columns), naming) {
		t.removeModelIndex(released.name)
	}
	built := keyIndex{table: t.qualified, name: key, columns: columns, owner: key}
	switch {
	case clause != nil:
		built.name, built.declared = clause.Name, true
	case derived:
		built.name = firstFree(heldIndexNames(t), columns[0], naming)
	}
	t.keys.add(built)
}

// buildColumnKeyIndexes records the index the server builds for each key a
// column added by ALTER TABLE ... ADD COLUMN declares with REFERENCES.
func (t alterTarget) buildColumnKeyIndexes(fields []schemamodel.Field) {
	for _, field := range fields {
		if field.Foreign == "" {
			continue
		}
		t.buildKeyIndex(field.ForeignKeyName, true, []string{field.Name})
	}
}

// declaredCoverage is every access path the table declares, the indexes the
// server built for keys left out: its primary key, its columns' own keys, its
// indexes and its UNIQUEs. exclude names one more index to leave out.
func (t alterTarget) declaredCoverage(exclude string) coverage {
	covered := coverage{ascending(t.table.PrimaryKey)}
	for _, database := range t.databases {
		for _, field := range database.Fields {
			if field.StructName == t.structName && (field.Primary || field.Unique) {
				covered = append(covered, ascending([]string{field.Name}))
			}
		}
		for _, index := range database.Indexes {
			if !t.ownsIndex(index) || strings.EqualFold(index.Name, exclude) ||
				t.keys.isDeclaredKeyIndex(t.qualified, index.Name) {
				continue
			}
			covered = append(covered, indexCandidate(index))
		}
		for _, constraint := range database.Constraints {
			if constraint.Table == t.qualified && strings.EqualFold(constraint.Type, "UNIQUE") {
				covered = append(covered, ascending(constraint.Columns))
			}
		}
	}
	return covered
}

// removeModelIndex takes the table's index called name out of the model.
func (t alterTarget) removeModelIndex(name string) {
	for _, database := range t.databases {
		database.Indexes = slices.DeleteFunc(database.Indexes, func(index schemamodel.Index) bool {
			return t.ownsIndex(index) && strings.EqualFold(index.Name, name)
		})
	}
}

// dropForeignKeyReached drops the foreign key [alterTarget.foreignKeyReached]
// finds for name, where a statement that selects kind can drop one, and reports
// whether there was one.
func (t alterTarget) dropForeignKeyReached(name, kind string) bool {
	key := t.foreignKeyReached(name)
	if key == "" || kind != "" && kind != "FOREIGN KEY" {
		return false
	}
	t.rememberDropped(key, kind)
	t.removeForeignKey(key)
	t.keepKeyIndexes(key)
	return true
}

// foreignKeyReached is the name of the table's foreign key that name reaches by
// the rule [resolveDeclaredName] gives, or "". Measured on MySQL 26.10.0, MariaDB
// 12.3.3 and SQL Server 2022 under its default collation, `DROP CONSTRAINT FK`
// drops the key `fk`; found by its exact name alone, `DROP CONSTRAINT IF EXISTS
// FK` leaves the key in the model without a word.
func (t alterTarget) foreignKeyReached(name string) string {
	var keys []string
	for _, database := range t.databases {
		for _, constraint := range database.Constraints {
			if isForeignKey(constraint) && constraint.StructName == t.structName {
				keys = append(keys, constraint.Name)
			}
		}
		for _, field := range database.Fields {
			if field.StructName == t.structName && field.Foreign != "" {
				keys = append(keys, field.ForeignKeyName)
			}
		}
	}
	if at := resolveDeclaredName(t.sourcePlatform, name, keys); at >= 0 {
		return keys[at]
	}
	return ""
}

// holdsForeignKey reports whether the table holds a foreign key called name,
// declared on the table or on one of its columns.
func (t alterTarget) holdsForeignKey(name string) bool {
	for _, database := range t.databases {
		for _, constraint := range database.Constraints {
			if isForeignKey(constraint) && constraint.StructName == t.structName && constraint.Name == name {
				return true
			}
		}
		for _, field := range database.Fields {
			if field.StructName == t.structName && field.Foreign != "" && field.ForeignKeyName == name {
				return true
			}
		}
	}
	return false
}

// removeForeignKey takes the table's foreign key called name out of the model
// and reports whether there was one. Only the key: an index of the same name
// stays, as the server keeps it. Measured on MySQL 8.4.11 and 26.7.0 and
// MariaDB 11.8.9 and 12.3.3, `KEY fk (a), CONSTRAINT fk FOREIGN KEY (a) ...`
// followed by `ALTER TABLE c DROP FOREIGN KEY fk` leaves the index `fk (a)`.
func (t alterTarget) removeForeignKey(name string) bool {
	for _, database := range t.databases {
		before := len(database.Constraints)
		database.Constraints = slices.DeleteFunc(database.Constraints, func(constraint schemamodel.Constraint) bool {
			return isForeignKey(constraint) && constraint.StructName == t.structName && constraint.Name == name
		})
		if len(database.Constraints) != before {
			return true
		}
		for i := range database.Fields {
			field := &database.Fields[i]
			if field.StructName == t.structName && field.Foreign != "" && field.ForeignKeyName == name {
				field.Foreign, field.ForeignKeyName, field.OnDelete, field.OnUpdate = "", "", "", ""
				field.Deferrable, field.Initially = false, ""
				field.ForeignKeyMatch, field.ForeignKeyNotEnforced = "", false
				return true
			}
		}
	}
	return false
}

// keepKeyIndexes declares in the model the indexes the server built for the
// foreign key called name, which a statement just dropped. The server keeps
// them: measured, `CONSTRAINT fk FOREIGN KEY (a) ...` followed by `DROP
// FOREIGN KEY fk` leaves the index `fk (a)`, and an unnamed key leaves the one
// named after its column. Left out of the model, the comparison plans to drop
// an index the database the file built holds (stokaro/ptah#3763).
func (t alterTarget) keepKeyIndexes(name string) {
	for _, orphan := range t.keys.disown(t.qualified, name) {
		t.declareKeyIndex(orphan)
	}
}

// declareKeyIndex declares in the model an index the server built for a key.
func (t alterTarget) declareKeyIndex(built keyIndex) {
	t.databases[0].Indexes = append(t.databases[0].Indexes, schemamodel.Index{
		StructName: t.structName,
		Name:       built.name,
		Fields:     built.columns,
		TableName:  t.qualified,
	})
}

// dropFromKeyIndexes takes a dropped column out of the indexes the server built
// for foreign keys that an earlier statement dropped, and out of the model's
// declarations of them. Measured on MariaDB 10.11.20 and 12.3.3 and MySQL
// 26.10.0, DROP COLUMN a leaves nothing of the index `fk (a)`, and makes `fk (a,
// b)` the index `fk (b)`, which then takes or gives the place of another one;
// see [alterTarget.settleKeyIndexes].
func (t alterTarget) dropFromKeyIndexes(column string) {
	shortened := false
	for i := range t.keys.entries {
		entry := &t.keys.entries[i]
		if entry.table != t.qualified || !slices.Contains(entry.columns, column) {
			continue
		}
		entry.columns = slices.DeleteFunc(slices.Clone(entry.columns), func(name string) bool { return name == column })
		shortened = true
		if len(entry.columns) == 0 {
			t.removeModelIndex(entry.name)
			continue
		}
		t.updateKeyIndex(*entry)
	}
	t.keys.entries = slices.DeleteFunc(t.keys.entries, func(entry keyIndex) bool {
		return entry.table == t.qualified && len(entry.columns) == 0
	})
	if shortened {
		t.settleKeyIndexes()
	}
}

// settleKeyIndexes takes out the indexes the server built for the table's
// foreign keys that another index stands in for, as the server does when it
// builds the table anew without a column. Each index meets the earlier ones by
// the rule [alterTarget.buildKeyIndex] states: it gives way to an index the table
// declares and to a longer one that begins with its columns, and otherwise it
// replaces every one its own columns begin with. Measured on MySQL 26.10.0 and
// MariaDB 12.3.3, with `fab (a, b)` left by a dropped key before DROP COLUMN a:
//
//	beside fab (a, b)               indexes of c afterward
//	FOREIGN KEY ixb (b), earlier    fab (b)
//	FOREIGN KEY ixb (b), later      ixb (b)
//	FOREIGN KEY ixb (b, z)          ixb (b, z)
//	KEY kb (b)                      kb (b)
func (t alterTarget) settleKeyIndexes() {
	naming, ok := namingFor(t.sourcePlatform)
	if !ok {
		return
	}
	declared, built := t.declaredCoverage(""), t.keys.onTable(t.qualified)
	t.keys.forgetTable(t.qualified)
	for _, entry := range built {
		if declared.covers(entry.columns, naming) || t.keys.reusable(t.qualified, entry.columns, naming) {
			t.removeKeyIndex(entry)
			continue
		}
		for _, released := range t.keys.releaseCoveredBy(t.qualified, ascending(entry.columns), naming) {
			t.removeModelIndex(released.name)
		}
		t.keys.add(entry)
	}
}

// removeKeyIndex takes built out of the model where the model declares it.
func (t alterTarget) removeKeyIndex(built keyIndex) {
	if built.declared {
		t.removeModelIndex(built.name)
	}
}

// updateKeyIndex gives the model's declaration of built the columns built has.
func (t alterTarget) updateKeyIndex(built keyIndex) {
	for _, database := range t.databases {
		for at := range database.Indexes {
			if index := &database.Indexes[at]; t.ownsIndex(*index) && strings.EqualFold(index.Name, built.name) {
				index.Fields, index.Parts = slices.Clone(built.columns), nil
			}
		}
	}
}

// renameInKeyIndexes gives a renamed column's new name to the indexes the
// server built for the table's foreign keys, and declares in the model each
// one that was not declared there.
//
// Such an index follows the column and keeps its own name. Measured on MariaDB
// 10.11.20 and 12.3.3, `a INT REFERENCES p(id)` followed by `RENAME COLUMN a TO
// b` leaves the key's index as `a (b)`. Left out of the model, that name is
// lost: the comparison expects an index named after the column, and replaces
// the one the server holds.
func (t alterTarget) renameInKeyIndexes(oldName, newName string) {
	for i := range t.keys.entries {
		entry := &t.keys.entries[i]
		if entry.table != t.qualified || !slices.Contains(entry.columns, oldName) {
			continue
		}
		columns := slices.Clone(entry.columns)
		for at, column := range columns {
			if column == oldName {
				columns[at] = newName
			}
		}
		entry.columns = columns
		if !entry.declared {
			entry.declared = true
			t.declareKeyIndex(*entry)
			continue
		}
		t.updateKeyIndex(*entry)
	}
}
