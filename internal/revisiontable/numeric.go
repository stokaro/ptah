package revisiontable

import (
	"strconv"
	"strings"
)

// NumericTableRefuses reports whether Ptah's revision table, which records
// versions as numbers, cannot keep an Atlas migration whose revision version
// is version.
//
// repeatable marks R__<name>.sql, which the Atlas format runs once as the
// version R, under the key above every numbered file. positioned says the
// directory's migrations run under their positions in execution order, as
// migrationfile.AtlasKeyedByPosition reports. Where either holds, every
// version that is not a decimal number above zero is refused. A position moves
// when a file is added before it, so the row the table keeps would name
// another file the next run; and no file spells the key the table would keep
// for R, so the next status reads R as pending and the key as a migration with
// no file. Elsewhere the table keeps the number the name spells.
//
// The migrator refuses a run over a directory holding such a migration, and
// migration lint reports the file. Both ask this one predicate, because two
// lists of the refused files would agree when the second was written and stop
// agreeing when the first was extended.
func NumericTableRefuses(version string, repeatable, positioned bool) bool {
	return (repeatable || positioned) && !decimalAboveZero(version)
}

// decimalAboveZero reports whether version is a decimal number above zero,
// spelled with digits alone, which a numeric revision column keeps.
func decimalAboveZero(version string) bool {
	_, err := strconv.ParseInt(version, 10, 64)
	return err == nil && strings.Trim(version, "0123456789") == "" && strings.Trim(version, "0") != ""
}

// PositionedVersion returns the first of the versions an Atlas revision table
// records that its number does not name, and whether there is one. A directory
// with a file of such a version runs its files under their positions, so the
// answer over the whole table is the one migrationfile.AtlasKeyedByPosition
// gives over the files that wrote it: a version that is neither a decimal
// number above zero nor a repeatable, such as v1 or 00, and a repeatable such
// as 1R beside version 1.
func PositionedVersion(versions []string) (version string, found bool) {
	numbered := make(map[int64]bool, len(versions))
	for _, version := range versions {
		if number, err := strconv.ParseInt(version, 10, 64); err == nil && decimalAboveZero(version) {
			numbered[number] = true
		}
	}
	for _, version := range versions {
		if decimalAboveZero(version) {
			continue
		}
		digits, repeatable := strings.CutSuffix(version, "R")
		if !repeatable || strings.Trim(digits, "0123456789") != "" {
			return version, true
		}
		if number, err := strconv.ParseInt(digits, 10, 64); err == nil && numbered[number] {
			return version, true
		}
	}
	return "", false
}
