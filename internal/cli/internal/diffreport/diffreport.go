// Package diffreport turns a schema diff into the list of change categories it
// carries, for the CLI commands that report a comparison to an operator.
//
// The categories are discovered by reflecting over the fields of
// [difftypes.SchemaDiff] rather than read from a list maintained by hand. A hand-written
// list is what let "ptah schema compare" report nothing for row-level security
// changes the comparator had recorded (stokaro/ptah#1284): the field existed,
// the comparator filled it, and no reporting path ever read it. Reflection
// removes the second edit, so a category added to the diff model is reported
// by every command built on this package without one.
package diffreport

import (
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
)

// maxObjectNameParts bounds how many string fields of one changed object are
// joined into its printed name. Small object references (an index and its
// table, a grant's role/privilege/object) fit inside the bound; the widest
// element type, a constraint definition, would otherwise print its whole
// definition — check expression, referenced columns, referential actions — on
// a line meant to identify it.
const maxObjectNameParts = 4

// Category is one non-empty change category of a schema diff.
type Category struct {
	// Name joins the JSON field names with underscores, e.g. "fulltext_indexes_added".
	Name string

	// Objects names the changed objects, in the order the comparator recorded
	// them (the comparator sorts every category for deterministic output).
	Objects []string

	// Values says what moved inside those objects, one line for each column whose
	// old and new values the comparison recorded. Only tables_modified has any: it
	// names the tables, and a table's name does not say what changed in it.
	Values []string
}

// Count returns how many objects the category carries.
func (c Category) Count() int {
	return len(c.Objects)
}

// Categories returns every non-empty change category of diff, in the field
// order of the diff struct. A nil diff has no categories.
//
// The result is empty exactly when the diff carries no changes, so a caller
// can report "no differences" from len(Categories(diff)) == 0 without a second
// opinion about what counts as a change.
func Categories(diff *difftypes.SchemaDiff) []Category {
	return categories(diff, asCarried)
}

// categories is [Categories] with each name the diff carries written by
// spell.
func categories(diff *difftypes.SchemaDiff, spell func(string) string) []Category {
	if diff == nil {
		return nil
	}

	value := reflect.ValueOf(*diff)
	return appendCategories(make([]Category, 0, value.NumField()), value, "", spell)
}

// Full-text changes group their lists to preserve drop and create order.
// Prefix each list with the name of its parent on the wire.
func appendCategories(categories []Category, value reflect.Value, prefix string, spell func(string) string) []Category {
	structType := value.Type()
	for index := range structType.NumField() {
		field := structType.Field(index)
		if field.Type == reflect.TypeFor[*difftypes.FullTextChanges]() {
			if group := value.Field(index); !group.IsNil() {
				categories = appendCategories(categories, group.Elem(), categoryName(field)+"_", spell)
			}
			continue
		}
		if !IsChangeCategory(field) {
			continue
		}
		list := value.Field(index)
		if list.Len() == 0 {
			continue
		}
		categories = append(categories, Category{
			Name:    prefix + categoryName(field),
			Objects: respell(describeAll(list), spell),
			Values:  columnValues(list, spell),
		})
	}
	return categories
}

// CategoriesFor is [Categories] with each object named the way dialect
// stores it.
//
// On an engine whose descriptor states an UnquotedFold, the diff carries a name
// stored outside the fold as the model spells it, `"orders"`, and a qualified
// reference quotes that spelling once more, `APP."""orders"""`, because a part
// holding a quote character is quoted. Such an engine allows no quote
// character inside a name, so every tripled quote in a name is that second
// quoting, and the report writes it once: `APP."orders"`, the spelling a
// refusal and a DROP name the table by. Only names are rewritten: the old and
// new values a [Category.Values] line reports, such as a default or a CHECK
// condition, are kept as the diff carries them, since a string literal may hold
// quote characters on any engine. On every other engine the report keeps the
// diff's names too: there a stored name may hold quote characters, and the
// doubled quote is how SQL writes one.
func CategoriesFor(diff *difftypes.SchemaDiff, dialect string) []Category {
	if diff == nil || diff.EffectiveIdentifierSemantics(dialect).UnquotedFold == "" {
		return Categories(diff)
	}
	return categories(diff, storedSpelling)
}

// asCarried returns name as the diff carries it.
func asCarried(name string) string {
	return name
}

// tripledQuotes matches a name part quoted twice: `"""orders"""`.
var tripledQuotes = regexp.MustCompile(`"""([^"]*)"""`)

// storedSpelling writes each part of name that is quoted twice with one pair
// of quotes.
func storedSpelling(name string) string {
	return tripledQuotes.ReplaceAllString(name, `"$1"`)
}

// respell writes each of names by spell, in place.
func respell(names []string, spell func(string) string) []string {
	for i, name := range names {
		names[i] = spell(name)
	}
	return names
}

// Names returns the category names, for a caller that needs the shape of a
// report rather than its contents.
func Names(categories []Category) []string {
	names := make([]string, 0, len(categories))
	for _, category := range categories {
		names = append(names, category.Name)
	}
	return names
}

// IsChangeCategory reports whether field carries schema changes.
//
// Only slice fields do. Every category of the diff is a list of changed
// objects; the fields that are not lists record how the diff was produced
// rather than what differs — the live catalog identifier rules, for one — and
// reporting them as changes would make a synced schema look modified.
//
// A list the wire does not carry is not one either. `json:"-"` is how the diff
// says a field is an INPUT the planner reads rather than an observation about
// the two schemas: the declaration's tables, resolved so a foreign key can name
// the table it points at, and the policy identity collisions the planner
// refuses on. Both are populated on an ordinary comparison of two schemas that
// agree, so reporting them printed `DeclaredTables (2): ...` for a converged
// database and `ptah schema compare` answered that a synced schema differs
// (stokaro/ptah#2315).
//
// The test is the same one [categoryName] applies, and deliberately so: a field
// with a name on the wire is reported under that name, and a field with none is
// not reported at all.
//
// A list the diff declares a supplement is not one either, and that exclusion
// is read off the declaration rather than decided here. A supplement qualifies
// another list -- naming the removals a UNIQUE constraint backs, or the columns
// a foreign-key drop must be ordered by -- so every object it holds is already
// printed under the list it qualifies, and printing it again tells an operator
// that two changes happened where one did. It stays on the wire, where a machine
// needs the qualifier; see [difftypes.SupplementLists].
//
// It is exported because the guard that asserts every category reaches a report
// has to ask the same question this does. A guard with its own copy of the
// predicate is a guard that can agree with itself while the report diverges,
// which is what stokaro/ptah#2476 measured.
func IsChangeCategory(field reflect.StructField) bool {
	if !field.IsExported() || field.Type.Kind() != reflect.Slice {
		return false
	}
	if _, supplement := difftypes.SupplementLists()[categoryName(field)]; supplement {
		return false
	}
	tag, ok := field.Tag.Lookup("json")
	if !ok {
		// No tag at all still serializes, under the Go field name.
		return true
	}
	name, _, _ := strings.Cut(tag, ",")
	return name != "-"
}

// categoryName prefers the field's JSON name so reports and serialized diffs
// use one spelling, and falls back to the Go field name for a field that
// carries no JSON tag.
func categoryName(field reflect.StructField) string {
	tag, ok := field.Tag.Lookup("json")
	if !ok {
		return field.Name
	}
	name, _, _ := strings.Cut(tag, ",")
	if name == "" || name == "-" {
		return field.Name
	}
	return name
}

// columnValues lists the old and new values of the columns a list of modified
// tables changes, with the table and column named by spell. A table with only
// added or removed columns has no such line: the statements say all there is
// about those.
func columnValues(list reflect.Value, spell func(string) string) []string {
	tables, ok := reflect.TypeAssert[[]difftypes.TableDiff](list)
	if !ok {
		return nil
	}
	var lines []string
	for _, table := range tables {
		for _, column := range table.ColumnsModified {
			if changes := columnTransitions(column); len(changes) > 0 {
				lines = append(lines, spell(table.TableName)+"."+spell(column.ColumnName)+": "+strings.Join(changes, ", "))
			}
		}
	}
	return lines
}

// columnTransitions writes each change of column as `kind: old -> new`, in the order
// of the kinds' names so a report does not depend on a map's order. A comment and a
// constraint name are fields of their own on the diff, and an empty value is not the
// absence of one, so those two are quoted.
func columnTransitions(column difftypes.ColumnDiff) []string {
	changes := make([]string, 0, len(column.Changes)+2)
	for _, kind := range slices.Sorted(maps.Keys(column.Changes)) {
		changes = append(changes, kind+": "+column.Changes[kind])
	}
	if change := column.CommentChange; change != nil {
		changes = append(changes, fmt.Sprintf("comment: %q -> %q", change.Current, change.Desired))
	}
	if change := column.NotNullConstraintNameChange; change != nil {
		changes = append(changes, fmt.Sprintf("not_null_constraint_name: %q -> %q", change.Current, change.Desired))
	}
	return changes
}

func describeAll(list reflect.Value) []string {
	objects := make([]string, 0, list.Len())
	for index := range list.Len() {
		objects = append(objects, describe(list.Index(index)))
	}
	return objects
}

// describe names one changed object.
//
// A category of plain names is its own description. A category of object
// references or per-object diffs is described by the string fields it sends on
// the wire, joined in declaration order, which puts the object's own name first
// and its qualifying context — the owning table, the granted privilege — after
// it. Anything else
// falls back to the value's default formatting, so a category is never dropped
// from a report because its element type is new.
func describe(element reflect.Value) string {
	element = dereference(element)
	if !element.IsValid() {
		return "<nil>"
	}
	if element.Kind() == reflect.String {
		return element.String()
	}
	if element.Kind() != reflect.Struct {
		return fmt.Sprint(element.Interface())
	}
	// An element that knows how to name itself says so. stringFields reads
	// TOP-LEVEL string fields, so an element carrying its object inside a
	// nested declaration -- an index addition, for one -- would be reported by
	// its context alone, without the name of the thing
	// that changed.
	if named, ok := reflect.TypeAssert[fmt.Stringer](element); ok {
		return named.String()
	}
	// A change record names its object by its subject, an identity that names
	// itself, and adds what changed where its payload describes itself, as a
	// default privilege's rights do. A payload that does not, such as a
	// provider's value, would otherwise print as a pointer.
	if subject := element.FieldByName("Subject"); subject.IsValid() {
		if named, ok := reflect.TypeAssert[fmt.Stringer](subject); ok {
			return withPayload(named.String(), element.FieldByName("Value"))
		}
	}

	parts := stringFields(element)
	if len(parts) == 0 {
		return fmt.Sprint(element.Interface())
	}
	return strings.Join(parts, " ")
}

// withPayload is name followed by the description of payload, when payload is
// set and describes itself, and name alone otherwise.
func withPayload(name string, payload reflect.Value) string {
	if !payload.IsValid() || (payload.Kind() == reflect.Interface && payload.IsNil()) {
		return name
	}
	if described, ok := reflect.TypeAssert[fmt.Stringer](payload); ok {
		if text := described.String(); text != "" {
			return name + ": " + text
		}
	}
	return name
}

func stringFields(element reflect.Value) []string {
	structType := element.Type()
	parts := make([]string, 0, maxObjectNameParts)
	for index := range structType.NumField() {
		if len(parts) == maxObjectNameParts {
			break
		}
		// A field kept off the wire is a planner's operand, such as the body
		// or the owner a view has before the change, and names nothing.
		if !structType.Field(index).IsExported() || structType.Field(index).Tag.Get("json") == "-" {
			continue
		}
		field := element.Field(index)
		if field.Kind() != reflect.String || field.String() == "" {
			continue
		}
		parts = append(parts, field.String())
	}
	return parts
}

func dereference(value reflect.Value) reflect.Value {
	for value.IsValid() && value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return reflect.Value{}
		}
		value = value.Elem()
	}
	return value
}
