// Package referencedkey holds the referenced-key rule of a foreign key: which
// columns of the referenced table a target accepts as the key the foreign key
// references. The target's capabilities name the policy: a declared unique
// key, the leftmost prefix of an index, or any columns where the server builds
// the index itself.
//
// The built-in renderer's schema validation and the schema-diff check of each
// document side both ask [Check], so the rule they apply cannot drift apart.
package referencedkey

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tablelookup"
)

// Keys holds the candidate keys for one validation pass. The schema and
// materialized fields must stay unchanged while the pass runs.
type Keys struct {
	original       *Keys
	originalTables map[string]schemamodel.Table
	tables         []schemamodel.Table
	fields         map[string][]*schemamodel.Field
	constraints    map[string][]*schemamodel.Constraint
	indexes        map[string][]*schemamodel.Index
}

// New indexes the fields expanded by the caller, before it adds inherited
// columns. A partition's parent is checked separately under the unique-key
// policy. A materialized column can exist without its source struct.
func New(db schemamodel.Database, fields []schemamodel.Field) *Keys {
	keys := &Keys{
		tables:      db.Tables,
		fields:      make(map[string][]*schemamodel.Field),
		constraints: make(map[string][]*schemamodel.Constraint),
		indexes:     make(map[string][]*schemamodel.Index),
	}
	for i := range fields {
		name := fields[i].StructName
		keys.fields[name] = append(keys.fields[name], &fields[i])
	}
	for i := range db.Constraints {
		constraint := &db.Constraints[i]
		if !strings.EqualFold(constraint.Type, "PRIMARY KEY") && !strings.EqualFold(constraint.Type, "UNIQUE") {
			continue
		}
		if owner := constraintOwnerTable(db.Tables, *constraint); owner != nil {
			name := owner.QualifiedName()
			keys.constraints[name] = append(keys.constraints[name], constraint)
		}
	}
	for i, name := range schemamodel.ResolveIndexTableNames(db.Indexes, db.Tables) {
		keys.indexes[name] = append(keys.indexes[name], &db.Indexes[i])
	}
	if original := db.ReferenceKeys; original != nil {
		keys.original = New(schemamodel.Database{Tables: original.Tables, Constraints: original.Constraints, Indexes: original.Indexes}, original.Fields)
		keys.originalTables = make(map[string]schemamodel.Table, len(original.Tables))
		for _, table := range original.Tables {
			keys.originalTables[table.StructName] = table
		}
	}
	return keys
}

// Check refuses a foreign key that references columns of target the policy in
// caps does not accept as a key, with a [ptaherr.CapabilityError] that
// satisfies errors.Is(err, ptaherr.ErrUnsupportedFeature). database is the
// schema target belongs to, read for its keys and indexes. Under the
// unique-key policy a key of a partition's declared parent serves a reference
// to the partition, and a partition whose parent the schema does not declare
// is accepted, since only the server can say what keys that parent holds.
func (k *Keys) Check(
	dialect string,
	caps capability.Capabilities,
	target schemamodel.Table,
	columns []string,
) error {
	// A schema placement can qualify a table after selection. The struct
	// identity follows it through placement and keeps namesakes separate.
	if original, ok := k.originalTables[target.StructName]; ok && original.Name == target.Name && (original.Schema == "" || original.Schema == target.Schema) {
		if err := k.original.Check(dialect, caps, original, columns); err == nil {
			return nil
		}
	}
	switch {
	case caps.Has(capability.ForeignKeysRequireUniqueReference):
		// A partition holds a copy of each key of its parent, so a key declared
		// there serves a reference to the partition. Above a parent no table
		// declares, only the server can say.
		ancestors, complete := schemamodel.FacetAncestors(k.tables, target)
		if !complete || tableHasUniqueKey(k, dialect, target, columns) || slices.ContainsFunc(ancestors, func(ancestor schemamodel.Table) bool {
			return tableHasUniqueKey(k, dialect, ancestor, columns)
		}) {
			return nil
		}
		return uniqueReferenceError(k, dialect, target, columns)
	case caps.Has(capability.ForeignKeysRequireIndexedReference):
		if !tableHasIndexedKey(k, dialect, target, columns) {
			return indexedReferenceError(dialect, target, columns)
		}
	case caps.Has(capability.ForeignKeysCreateBackingIndex):
		return nil
	}
	return nil
}

func tableHasUniqueKey(database *Keys, dialect string, table schemamodel.Table, columns []string) bool {
	same := referencedKeyMatcher(dialect)
	target, _ := platform.Lookup(dialect)
	rules := target.Comparison
	primary := !rules.ForeignKeyRequiresImmediateKey || !table.PrimaryKeyDeferrable
	return (primary && tablePrimaryKeyEquals(table, columns, same)) ||
		tableFieldsHaveUniqueKey(database.fields[table.StructName], columns, same, primary) ||
		slices.ContainsFunc(database.constraints[table.QualifiedName()], func(constraint *schemamodel.Constraint) bool {
			return (!rules.ForeignKeyRequiresImmediateKey || !constraint.Deferrable) && same(constraint.Columns, columns)
		}) ||
		(!rules.ForeignKeyRequiresConstraint && tableIndexesHaveUniqueKey(database, table, columns, same))
}

// referencedKeyMatcher answers whether a key's columns are the ones a foreign key
// references on dialect: in the same order, or in any order on a server that takes
// that; see [ptah.run/core/platform/descriptor.Comparison.ForeignKeyMatchesKeyInAnyOrder].
// In any order the two lists must hold the same columns as many times each, so
// (a, a) does not match a key on (a, b): SQLite answers it with "foreign key
// mismatch".
func referencedKeyMatcher(dialect string) func(key, referenced []string) bool {
	if !matchesKeyInAnyOrder(dialect) {
		key := identifier.ForDialect(dialect).ColumnIdentityKey
		return func(declared, referenced []string) bool {
			return slices.EqualFunc(declared, referenced, func(a, b string) bool { return key(a) == key(b) })
		}
	}
	return func(key, referenced []string) bool {
		return slices.Equal(slices.Sorted(slices.Values(key)), slices.Sorted(slices.Values(referenced)))
	}
}

func matchesKeyInAnyOrder(dialect string) bool {
	described, found := platform.Lookup(dialect)
	return found && described.Comparison.ForeignKeyMatchesKeyInAnyOrder
}

func tablePrimaryKeyEquals(table schemamodel.Table, columns []string, same func(key, referenced []string) bool) bool {
	return same(table.PrimaryKey, columns) ||
		(primaryKeyPartsAreFullColumns(table.PrimaryKeyParts) &&
			same(primaryKeyPartNames(table.PrimaryKeyParts), columns))
}

func tableFieldsHaveUniqueKey(fields []*schemamodel.Field, columns []string, same func(key, referenced []string) bool, primary bool) bool {
	var primaryFields []string
	for _, field := range fields {
		if field.Primary {
			primaryFields = append(primaryFields, field.Name)
		}
		if field.Unique && same([]string{field.Name}, columns) {
			return true
		}
	}
	return primary && same(primaryFields, columns)
}

func tableIndexesHaveUniqueKey(
	database *Keys,
	table schemamodel.Table,
	columns []string,
	same func(key, referenced []string) bool,
) bool {
	// A key held as a bare column name carries no collation of its own, so the
	// index compares the column under the collation the column declares. That is
	// the collation SQLite requires of the index a foreign key uses; any other one
	// fails the first write with "foreign key mismatch". A document and a
	// SQLite read both keep a per-key COLLATE as the key's text, `code COLLATE
	// NOCASE`, which names no column, so such a key is refused even where the
	// collation is the column's own.
	for _, index := range database.indexes[table.QualifiedName()] {
		indexColumns, valid := fullIndexColumnNames(*index)
		if index.Unique && valid && strings.TrimSpace(index.Condition) == "" &&
			same(indexColumns, columns) {
			return true
		}
	}
	return false
}

func tableHasIndexedKey(database *Keys, dialect string, table schemamodel.Table, columns []string) bool {
	fields := database.fields[table.StructName]
	constraints := database.constraints[table.QualifiedName()]
	primary := indexedReferencePrimaryKey(table, fields, constraints)
	key := identifier.ForDialect(dialect).ColumnIdentityKey
	same := func(a, b string) bool { return key(a) == key(b) }
	serves := func(parts []string) bool {
		if len(parts) == 0 || len(columns) == 0 {
			return false
		}
		// InnoDB appends the primary columns missing from a secondary index
		// in key order. Only the indexed-reference policy can use this suffix.
		if len(parts) < len(columns) {
			parts = slices.Clone(parts)
			for _, column := range primary {
				if !slices.ContainsFunc(parts, func(part string) bool { return same(part, column) }) {
					parts = append(parts, column)
				}
			}
		}
		return len(parts) >= len(columns) && slices.EqualFunc(parts[:len(columns)], columns, same)
	}
	if serves(primary) {
		return true
	}
	for _, field := range fields {
		if field.Unique && serves([]string{field.Name}) {
			return true
		}
	}
	for _, constraint := range constraints {
		if serves(constraint.Columns) {
			return true
		}
	}
	for _, index := range database.indexes[table.QualifiedName()] {
		if indexHasFullColumnPrefix(*index, dialect, len(columns), serves) {
			return true
		}
	}
	return false
}

func primaryKeyPartsAreFullColumns(parts []schemamodel.PrimaryKeyPart) bool {
	if len(parts) == 0 {
		return false
	}
	for _, part := range parts {
		if strings.TrimSpace(part.Name) == "" || strings.TrimSpace(part.Prefix) != "" {
			return false
		}
	}
	return true
}

func primaryKeyPartNames(parts []schemamodel.PrimaryKeyPart) []string {
	names := make([]string, 0, len(parts))
	for _, part := range parts {
		names = append(names, part.Name)
	}
	return names
}

func fullIndexColumnNames(index schemamodel.Index) ([]string, bool) {
	if len(index.Parts) == 0 {
		return index.Fields, len(index.Fields) > 0
	}
	names := make([]string, 0, len(index.Parts))
	for _, part := range index.Parts {
		if strings.TrimSpace(part.Name) == "" || strings.TrimSpace(part.Expr) != "" ||
			strings.TrimSpace(part.Prefix) != "" || strings.TrimSpace(part.Operator) != "" {
			return nil, false
		}
		names = append(names, part.Name)
	}
	return names, true
}

func indexHasFullColumnPrefix(index schemamodel.Index, dialect string, count int, serves func([]string) bool) bool {
	if strings.TrimSpace(index.Condition) != "" || indexServesNoForeignKey(index) {
		return false
	}
	method := strings.ToUpper(strings.TrimSpace(index.Type))
	// A foreign key needs InnoDB tables, so the index is the one that engine
	// builds: MySQL makes a declared HASH a BTREE there.
	if method != "" && method != "BTREE" && (method != "HASH" || !mysqlindex.MethodSatisfiedBy(dialect, "InnoDB", method, "BTREE")) {
		return false
	}
	if len(index.Parts) > count {
		index.Parts = index.Parts[:count]
	}
	names, valid := fullIndexColumnNames(index)
	return valid && serves(names)
}

func uniqueReferenceError(database *Keys, dialect string, table schemamodel.Table, columns []string) error {
	order := ""
	if !matchesKeyInAnyOrder(dialect) {
		order = " in that order"
	}
	target, _ := platform.Lookup(dialect)
	keys := "a primary key, UNIQUE constraint or unique index"
	if target.Comparison.ForeignKeyRequiresConstraint {
		keys = "a primary key or UNIQUE constraint"
	}
	var message strings.Builder
	fmt.Fprintf(&message,
		"%s requires referenced columns %s on table %q to be declared unique: "+
			"%s must key exactly those columns%s",
		platform.NormalizeDialect(dialect),
		strings.Join(columns, ", "),
		table.QualifiedName(),
		keys, order,
	)
	if target.Comparison.ForeignKeyRequiresImmediateKey && (table.PrimaryKeyDeferrable || slices.ContainsFunc(database.constraints[table.QualifiedName()], func(key *schemamodel.Constraint) bool {
		return key.Deferrable && referencedKeyMatcher(dialect)(key.Columns, columns)
	})) {
		message.WriteString("; a DEFERRABLE key cannot serve as a foreign key target")
	}
	for _, refused := range refusedUniqueIndexes(database, table, columns, referencedKeyMatcher(dialect)) {
		message.WriteString("; " + refused)
	}
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "foreign key referenced key uniqueness",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: message.String(),
	}
}

// refusedUniqueIndexes describes, in declaration order, each unique index of
// table the unique-key policy refuses although its keys could be the
// referenced columns: it has as many keys as there are columns, each key is
// one of the columns or names one in a key that is not a bare column, and the
// bare ones alone match the columns where no other key stands beside them. An
// index keying anything else is not described, since nothing about it is near
// the request.
func refusedUniqueIndexes(
	database *Keys,
	table schemamodel.Table,
	columns []string,
	same func(key, referenced []string) bool,
) []string {
	tableColumns := make(map[string]bool)
	for _, field := range database.fields[table.StructName] {
		tableColumns[field.Name] = true
	}
	var refused []string
	for _, index := range database.indexes[table.QualifiedName()] {
		if !index.Unique {
			continue
		}
		bare, other, near := indexKeys(*index, columns, tableColumns)
		if !near || len(bare)+len(other) != len(columns) || (len(other) == 0 && !same(bare, columns)) {
			continue
		}
		var reasons []string
		if strings.TrimSpace(index.Condition) != "" {
			reasons = append(reasons, "has a WHERE clause")
		}
		for _, key := range other {
			reasons = append(reasons, "keys "+key+" rather than a column")
		}
		if len(reasons) > 0 {
			refused = append(refused, fmt.Sprintf("unique index %q %s", index.Name, strings.Join(reasons, " and ")))
		}
	}
	return refused
}

// indexKeys splits the keys of index into bare columns and the text of every
// other key. near is false where a key names no referenced column, or a bare
// key names a column of table that is not one of columns.
func indexKeys(index schemamodel.Index, columns []string, tableColumns map[string]bool) (bare, other []string, near bool) {
	if len(index.Parts) == 0 {
		for _, field := range index.Fields {
			switch {
			case slices.Contains(columns, field):
				bare = append(bare, field)
			case tableColumns[field] || !mentionsAny(field, columns):
				return nil, nil, false
			default:
				other = append(other, field)
			}
		}
		return bare, other, true
	}
	for _, part := range index.Parts {
		switch {
		case strings.TrimSpace(part.Expr) != "":
			if !mentionsAny(part.Expr, columns) {
				return nil, nil, false
			}
			other = append(other, part.Expr)
		case !slices.Contains(columns, part.Name):
			return nil, nil, false
		case strings.TrimSpace(part.Prefix) != "":
			other = append(other, part.Name+"("+part.Prefix+")")
		case strings.TrimSpace(part.Operator) != "":
			other = append(other, part.Name+" "+part.Operator)
		default:
			bare = append(bare, part.Name)
		}
	}
	return bare, other, true
}

// mentionsAny reports that key text names one of columns as a word of its
// own, quoted or not: `k COLLATE NOCASE` and `lower("k")` name k, and
// `lower(kk)` does not.
func mentionsAny(key string, columns []string) bool {
	words := strings.FieldsFunc(key, func(r rune) bool {
		return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	return slices.ContainsFunc(words, func(word string) bool {
		return slices.ContainsFunc(columns, func(column string) bool { return strings.EqualFold(word, column) })
	})
}

func indexedReferenceError(dialect string, table schemamodel.Table, columns []string) error {
	return &ptaherr.CapabilityError{
		Dialect: dialect,
		Feature: "foreign key referenced key index",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: fmt.Sprintf(
			"%s requires referenced columns %s on table %q to be the full leftmost prefix of an index",
			platform.NormalizeDialect(dialect),
			strings.Join(columns, ", "),
			table.QualifiedName(),
		),
	}
}

// foreignKeyRefusal is an index option whose owner says the index cannot be
// the one a foreign key's referenced columns use, such as a MySQL FULLTEXT
// parser. The owner answers, so this package names no dialect.
type foreignKeyRefusal interface {
	ServesNoForeignKey() bool
}

// indexServesNoForeignKey reports that an option of index refuses it as a
// referenced key. Options that cannot be read refuse nothing.
func indexServesNoForeignKey(index schemamodel.Index) bool {
	options, err := index.Facets.Values()
	if err != nil {
		return false
	}
	return slices.ContainsFunc(options, func(option schemaext.Value) bool {
		refusal, ok := option.(foreignKeyRefusal)
		return ok && refusal.ServesNoForeignKey()
	})
}

// Problems reports, in declaration order, every foreign key of database whose
// referenced columns [Check] refuses: the keys columns declare, then the
// FOREIGN KEY constraints. A key whose owner or referenced table database does
// not declare is left out; reporting those is another rule's work.
func Problems(database schemamodel.Database, dialect string, caps capability.Capabilities) []error {
	fields := schemaprep.FieldsWithEmbeddedMaterializations(&database)
	keys := New(database, fields)
	var problems []error
	for _, field := range schemamodel.WithParentColumns(database.Tables, fields) {
		if field.Foreign == "" {
			continue
		}
		owner := tableByStructName(database.Tables, field.StructName)
		if owner == nil {
			continue
		}
		reference := schemaprep.ParseForeignKeyReference(field.Foreign)
		target := referencedTable(database.Tables, *owner, reference.Table, tablelookup.ScopeOf(dialect, ""))
		if target == nil {
			continue
		}
		if err := keys.Check(dialect, caps, *target, reference.ReferencedColumns()); err != nil {
			problems = append(problems, err)
		}
	}
	for _, constraint := range database.Constraints {
		if !strings.EqualFold(strings.TrimSpace(constraint.Type), "FOREIGN KEY") {
			continue
		}
		owner := constraintOwnerTable(database.Tables, constraint)
		if owner == nil {
			continue
		}
		target := referencedTable(database.Tables, *owner, constraint.ForeignTable, tablelookup.ScopeOf(dialect, ""))
		if target == nil {
			continue
		}
		if err := keys.Check(dialect, caps, *target, constraint.ForeignColumnsOrDefault()); err != nil {
			problems = append(problems, err)
		}
	}
	return problems
}

func tableByStructName(tables []schemamodel.Table, structName string) *schemamodel.Table {
	for i := range tables {
		if tables[i].StructName == structName {
			return &tables[i]
		}
	}
	return nil
}

func constraintOwnerTable(tables []schemamodel.Table, constraint schemamodel.Constraint) *schemamodel.Table {
	for i := range tables {
		if schemaprep.ConstraintBelongsToTable(constraint, tables[i]) {
			return &tables[i]
		}
	}
	return nil
}

// referencedTable finds the declared table reference names from owner, as
// the target reads it under scope ([tablelookup.ResolveReference]).
func referencedTable(tables []schemamodel.Table, owner schemamodel.Table, reference string, scope tablelookup.Scope) *schemamodel.Table {
	resolved := tablelookup.ResolveReference(tables, owner, reference, scope)
	for i := range tables {
		if tables[i].QualifiedName() == resolved {
			return &tables[i]
		}
	}
	return nil
}

func indexedReferencePrimaryKey(table schemamodel.Table, fields []*schemamodel.Field, constraints []*schemamodel.Constraint) []string {
	if primaryKeyPartsAreFullColumns(table.PrimaryKeyParts) {
		return primaryKeyPartNames(table.PrimaryKeyParts)
	}
	if len(table.PrimaryKey) > 0 {
		return table.PrimaryKey
	}
	for _, constraint := range constraints {
		if strings.EqualFold(constraint.Type, "PRIMARY KEY") {
			return constraint.Columns
		}
	}
	var primary []string
	for _, field := range fields {
		if field.Primary {
			primary = append(primary, field.Name)
		}
	}
	return primary
}
