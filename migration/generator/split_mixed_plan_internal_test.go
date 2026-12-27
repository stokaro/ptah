package generator

// White-box testing required: splitEnumValueAdditionDiff decides what travels
// into the leading no_transaction file, and what an entry carries there is not
// visible in the published migrations until a rollback fails on a server.

import (
	"reflect"
	"regexp"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
)

// TestSplitEnumValueAdditionDiff_MovesOnlyTheAdditions is the control for the
// half of the split that decides what travels: an enum that only gains values,
// with everything its change carries.
//
// An enum that also loses a value or is asked to change its order stays whole. The plan
// creates such a type again with every declared value, so a file that added a
// value to it first would change a type the next file replaces.
func TestSplitEnumValueAdditionDiff_MovesOnlyTheAdditions(t *testing.T) {
	c := qt.New(t)
	columns := []difftypes.TableDiff{{TableName: "users", ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "s"}}}}
	added := difftypes.EnumDiff{EnumName: "color", ValuesAdded: []string{"blue"}, HeldValues: []string{"red"},
		DeclaredValues: []string{"red", "blue"}, Conversions: columns}
	mixed := difftypes.EnumDiff{EnumName: "status", ValuesAdded: []string{"archived"}, ValuesRemoved: []string{"draft"}, Conversions: columns}
	reordered := difftypes.EnumDiff{EnumName: "level", ValuesAdded: []string{"none"}, Reordered: true, RebuildForOrder: true}
	diff := &difftypes.SchemaDiff{
		TablesAdded:   difftypes.TableChanges{{Name: "users"}},
		EnumsModified: []difftypes.EnumDiff{added, mixed, reordered},
	}

	groups := splitEnumValueAdditionDiff(diff)

	c.Assert(groups.noTransaction.EnumsModified, qt.DeepEquals, []difftypes.EnumDiff{added})
	c.Assert(groups.noTransaction.TablesAdded, qt.IsNil)
	c.Assert(groups.transactional.EnumsModified, qt.DeepEquals, []difftypes.EnumDiff{mixed, reordered})
	c.Assert(groups.transactional.TablesAdded.Names(), qt.DeepEquals, []string{"users"})
	c.Assert(diff.EnumsModified, qt.HasLen, 3, qt.Commentf("the input is left as it was"))
}

// TestSplitEnumValueAdditionDiff_KeepsWhatTheReadReported holds that the leading
// file knows the database as well as the diff it came from. Its rollback creates
// views again, and a fact it does not have is access that a view loses or gains.
func TestSplitEnumValueAdditionDiff_KeepsWhatTheReadReported(t *testing.T) {
	diff := reverseCoverageDiff()
	leading := reflect.ValueOf(splitEnumValueAdditionDiff(diff).noTransaction).Elem()
	names := regexp.MustCompile(`^(Connected|Current|RolesNotInherited)`)
	reported := slices.DeleteFunc(reflect.VisibleFields(leading.Type()), func(field reflect.StructField) bool { return !names.MatchString(field.Name) })
	qt.New(t).Assert(len(reported) > 10, qt.IsTrue)
	for _, field := range reported {
		t.Run(field.Name, func(t *testing.T) {
			c := qt.New(t)
			want := reflect.ValueOf(diff).Elem().FieldByIndex(field.Index)

			c.Assert(want.IsZero(), qt.IsFalse, qt.Commentf("the fixture leaves the field empty"))
			c.Assert(reflect.DeepEqual(leading.FieldByIndex(field.Index).Interface(), want.Interface()), qt.IsTrue)
		})
	}
}

// TestSplitConstraintValidationDiff_MovesOnlyTheValidations is the control for
// the validation split: the validations travel to the file that follows, and
// every other change, a table addition here, stays in the transactional diff.
func TestSplitConstraintValidationDiff_MovesOnlyTheValidations(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableChanges{{Name: "users"}},
		ConstraintsValidated: []difftypes.ConstraintValidation{
			{TableName: "ledger", Name: "fk_a"},
			{TableName: "ledger", Name: "fk_b"},
		},
	}

	groups := splitConstraintValidationDiff(diff)

	c.Assert(groups.transactional.TablesAdded, qt.HasLen, 1)
	c.Assert(groups.transactional.ConstraintsValidated, qt.HasLen, 0)
	c.Assert(groups.noTransaction.TablesAdded, qt.HasLen, 0)
	c.Assert(groups.noTransaction.ConstraintsValidated, qt.DeepEquals, diff.ConstraintsValidated)
	c.Assert(diff.ConstraintsValidated, qt.HasLen, 2, qt.Commentf("the input is left as it was"))
}
