package atlasmigrateimport

import (
	"cmp"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"

	"ptah.run/internal/migrationversion"
	"ptah.run/migration/migrationfile"
)

// NextVersions returns the versions of count new migrations in fsys, a directory
// in the layout format, as their file names spell them. stamp is the version the
// current time gives a file.
//
// A new migration has to run after the ones the directory holds, for the tool that
// owns the layout and for `migrate apply`. The first compares versions as numbers
// and the second compares names as text, so a new version has to be last both ways.
//
// A timestamp is, in a directory of timestamps and behind 1_a.sql. Behind 3_c.sql
// it is not, because 2026 sorts in front of 3, and the version is then the highest
// one plus one, with as many digits as that one has. Behind 9_i.sql neither works:
// 10_ sorts in front of 9_. NextVersions refuses then, so a command does not write
// a file that the next one refuses.
//
// The community binary v1.4.0 writes the timestamp in every case, and refuses it
// on the next `migrate apply` as added out of order.
func NextVersions(fsys fs.FS, format Format, stamp int64, count int) ([]string, error) {
	existing, err := versionedNames(fsys, format)
	if err != nil {
		return nil, err
	}
	base, err := migrationversion.WritableRun(stamp, count, migrationfile.DirFormatAtlas)
	if err != nil {
		return nil, err
	}
	order := orderOf(format)
	versions := versionRun(base, 0, count)
	if len(existing) == 0 || order.runsLast(versions, existing) {
		return versions, nil
	}
	tried := versions[0]
	highest := slices.MaxFunc(existing, func(a, b versionedName) int { return order.compare(a.version, b.version) })
	if versions, ok := successors(highest.version, count); ok {
		if order.runsLast(versions, existing) {
			return versions, nil
		}
		tried += " and " + versions[0]
	}
	last := slices.MaxFunc(existing, func(a, b versionedName) int { return cmp.Compare(a.text, b.text) })
	return nil, fmt.Errorf("no version for a new migration comes after %s both as a number and in the order of the "+
		"file names (tried %s); give every version the same number of digits, or convert the directory with "+
		"`migrate import`, which does so", last.name, tried)
}

// versionedName is a file whose name carries a version.
type versionedName struct {
	name string
	// version is the version as the name spells it, and text is what `migrate apply`
	// orders the file by; see [versionOrder].
	version, text string
}

// versionOrder is how a layout orders its files.
type versionOrder struct {
	// compare is the order of the tool that owns the layout, by the version.
	compare func(a, b string) int
	// text returns what `migrate apply` orders a new file by: the start of its
	// name. In a Flyway directory it compares the versions alone.
	text func(version string) string
}

func orderOf(format Format) versionOrder {
	if format == FormatFlyway {
		return versionOrder{
			compare: func(a, b string) int {
				return compareFlywaySumVersions(parseFlywaySumVersion(a), parseFlywaySumVersion(b))
			},
			text: func(version string) string { return version },
		}
	}
	return versionOrder{compare: compareDecimals, text: func(version string) string { return version + "_" }}
}

// runsLast reports whether the versions come after every existing one and in the
// order of the slice, both by compare and by text.
func (o versionOrder) runsLast(versions []string, existing []versionedName) bool {
	existing = slices.Clone(existing)
	for _, version := range versions {
		added := versionedName{version: version, text: o.text(version)}
		if slices.ContainsFunc(existing, func(name versionedName) bool {
			return o.compare(version, name.version) <= 0 || added.text <= name.text
		}) {
			return false
		}
		existing = append(existing, added)
	}
	return true
}

// versionedNames lists the files of the directory that carry a version, rollback
// files included, so that a new migration does not take the version of one.
//
// It leaves out the repeatable files of Flyway. `migrate apply` refuses every
// versioned file added behind an applied one, so no version would run last there.
func versionedNames(fsys fs.FS, format Format) ([]versionedName, error) {
	if format == FormatFlyway {
		names, err := treeNames(fsys, skipHiddenDir)
		if err != nil {
			return nil, err
		}
		var versioned []versionedName
		for _, name := range names {
			if file, ok := parseFlywaySumFile(name); ok && file.kind != flywaySumRepeatable {
				versioned = append(versioned, versionedName{name: name, version: file.version, text: file.version})
			}
		}
		return versioned, nil
	}
	names, err := topLevelNames(fsys)
	if err != nil {
		return nil, err
	}
	var versioned []versionedName
	for _, name := range filterSuffix(names, ".sql") {
		if version := leadingDigits(name); version != "" {
			versioned = append(versioned, versionedName{name: name, version: version, text: name})
		}
	}
	return versioned, nil
}

func leadingDigits(name string) string {
	base := path.Base(name)
	return base[:len(base)-len(strings.TrimLeft(base, "0123456789"))]
}

// successors returns the count versions after version, with as many digits. The
// next version after the Flyway version 3.1 is 4. It reports false for a version
// that does not start with a number an int64 holds.
func successors(version string, count int) ([]string, bool) {
	digits := leadingDigits(version)
	number, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return nil, false
	}
	next := number + 1
	if migrationversion.IsStamp(number) {
		// The second after 235959 is 000000 of the next day.
		if next, err = migrationversion.WritableRun(next, count, migrationfile.DirFormatAtlas); err != nil {
			return nil, false
		}
	}
	return versionRun(next, len(digits), count), true
}

func versionRun(first int64, width, count int) []string {
	versions := make([]string, count)
	for i := range versions {
		versions[i] = fmt.Sprintf("%0*d", width, first+int64(i))
	}
	return versions
}
