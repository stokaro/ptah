package generator

// White-box testing required: this is a census over the reverse*Diffs builders,
// which are package-local, and it reads this package's own source to find them.

import (
	"reflect"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
)

// nestedCoverageExempt names the element fields no reversal builder mentions,
// with the reason. An entry here is a decision; an omission is a field silently
// dropped.
var nestedCoverageExempt = map[string]string{
	// Nothing populates these. A constraint change is recorded in the
	// TOP-LEVEL ConstraintsAdded/ConstraintsRemoved and their WithTables
	// siblings; measured, a real constraint removal fills the top-level list
	// and leaves these empty (stokaro/ptah#2315).
	"TableDiff.ConstraintsAdded":   "no producer writes it",
	"TableDiff.ConstraintsRemoved": "no producer writes it",

	// Filling it would ADD a copy rather than restore a missing one. A
	// self-reference declared as a table-level constraint is already emitted
	// twice on the FORWARD path -- once from the table's constraints and once
	// from this list -- and a composite one's second copy quotes the whole
	// column list as a single identifier, naming a column that does not exist.
	// Measured on postgres against master, and identical at cf84d08d7^, so it
	// predates the constraint carry (stokaro/ptah#2583).
	//
	// The reverse path fills DependsOn, which emits nothing of its own and
	// only feeds InDependencyOrder(). This one waits for #2583 to decide who
	// owns the emission and how a composite key is represented.
	"TableCreation.SelfReferencingForeignKeys": "already emitted twice on the forward path; stokaro/ptah#2583",

	// The down direction adds the removed index back ahead of removing this
	// addition, so the addition is standing when its removal runs and nothing
	// has to happen in one statement. TestMigrationsKeptForeignKeyIndexE2E
	// reads the rollback back on the server.
	"IndexChange.Replaces": "a rollback adds the removed index ahead of this removal, so no statement has to carry both",
	"IndexChange.Note":     "a rollback removes the index the note explains, and a removal needs no reason the declaration does not show",
	// The same holds for a UNIQUE or PRIMARY KEY addition, whose removal the down
	// direction writes after it adds the removed index back.
	// TestForeignKeyIndexOrderE2E_AKeyThePlanAddsTakesOverABuiltIndex reads that
	// rollback back.
	"ConstraintAdditionInfo.Replaces": "a rollback adds the removed index ahead of this removal, so no statement has to carry both",
	// Set only on the read's partial revokes, which a rollback carries as the
	// forward diff holds them: it runs against the same database.
	"GrantRef.DatabasePattern": "reversal swaps whole grant references, including the exact database pattern (TestReverseSchemaDiff_GrantDatabasePatterns)",
	"GrantRef.Denied":          "the read's partial revokes reach a rollback as they are, marker included",
	// The holders of the name a CHECK the server named comes back under are
	// read only for such a CHECK. A rollback adds the CHECK back unnamed, so
	// the server names it again, or under the name the server gave it before,
	// and asks no holder either way.
	// A rollback converts the columns of an enum as type changes of their
	// tables, which withRollbackConversions merges into the forward diff before
	// anything of it is reversed.
	"EnumDiff.Conversions":       "the converted columns reach a rollback as type changes of their tables",
	"TableDiff.CheckNameHolders": "a rollback adds no CHECK under a name another constraint can hold",
	// The twins a removal's lookup also finds are counted where the
	// comparison reads the database. A rollback's removal drops the
	// constraint the forward addition created, for which no read counted
	// twins, so its lookup expects to find one, as a removal with no twins
	// does.
	"ConstraintRemovalInfo.Twins":     "a rollback's removal drops what the forward addition created, for which no read counted twins",
	"ConstraintRemovalInfo.TwinsKept": "a rollback's removal drops what the forward addition created, for which no read counted twins",
}

// TestReverseSchemaDiff_NamesEveryFieldOfEveryDiffElement is the half of the
// census the top-level one structurally cannot see.
//
// TestReverseSchemaDiff_AccountsForEverySchemaDiffField zeroes whole
// collections, so a collection that survives satisfies it even when its
// ELEMENTS lose fields on the way through. Measured before this test existed:
// reverseTableDiffs named four of TableDiff's nine fields, and a migration that
// changed a table's comment rolled back to "No rollback operations needed"
// while the top-level census stayed green (stokaro/ptah#2418).
//
// The property is a source one rather than a behavioral one, deliberately. A
// behavioral probe -- zero the field, expect the plan to change -- cannot tell
// a field the builder DROPS from one it OVERWRITES, and the direction-dependent
// operands are all overwritten (stokaro/ptah#2315). Reading the builder answers
// both: a field it neither reads nor assigns is not carried, whatever the
// runtime shows.
func TestReverseSchemaDiff_NamesEveryFieldOfEveryDiffElement(t *testing.T) {
	c := qt.New(t)

	named := fieldsNamedByReversalBuilders(c)
	c.Assert(len(named) > 0, qt.IsTrue,
		qt.Commentf("the source scan found no reversal builder; the gate would pass vacuously"))

	elements := reversedDiffElementTypes(c, named)
	c.Assert(len(elements) > 0, qt.IsTrue,
		qt.Commentf("reflection found no element types; the gate would pass vacuously"))

	for _, element := range elements {
		for field := range element.Fields() {
			name := element.Name() + "." + field.Name
			t.Run(name, func(t *testing.T) {
				c := qt.New(t)
				c.Assert(namedOrExempt(named, name), qt.IsTrue, qt.Commentf(
					"no reachable reversal builder names %s, so the down direction drops it. "+
						"Carry it through the reversal -- swapping the pair where the field is "+
						"a Desired/Current one -- or give it an entry in nestedCoverageExempt "+
						"saying why the down direction cannot.", name))
			})
		}
	}
}

// reversedDiffElementTypes is every diff element type a reversal builds, found
// by reflection over SchemaDiff rather than listed: a hand-written list is what
// rotted in the gate this one accompanies.
//
// A collection whose element type no builder mentions at all is skipped here
// and covered by the top-level census instead, which asks whether the whole
// collection reaches the plan.
func reversedDiffElementTypes(c *qt.C, named map[string]bool) []reflect.Type {
	diffType := reflect.TypeFor[difftypes.SchemaDiff]()
	var elements []reflect.Type
	seen := make(map[reflect.Type]struct{})
	for field := range diffType.Fields() {
		if field.Type.Kind() != reflect.Slice {
			continue
		}
		element := field.Type.Elem()
		if element.Kind() != reflect.Struct || element.NumField() == 0 {
			continue
		}
		if _, already := seen[element]; already {
			continue
		}
		// Only the element types a builder actually constructs. The others are
		// carried whole -- `RolesAdded: diff.RolesRemoved` -- and a whole-slice
		// carry cannot lose a field.
		if !elementTypeIsRebuilt(named, element) {
			continue
		}
		seen[element] = struct{}{}
		elements = append(elements, element)
	}
	return elements
}

// elementTypeIsRebuilt reports whether some builder constructs this element
// field by field, which is the only way a field can go missing.
func elementTypeIsRebuilt(named map[string]bool, element reflect.Type) bool {
	return named["type:"+element.Name()]
}

// namedOrExempt reports whether a reversal builder names this field, or whether
// the tree records a reason it cannot.
func namedOrExempt(named map[string]bool, name string) bool {
	_, exempt := nestedCoverageExempt[name]
	return named[name] || exempt
}
