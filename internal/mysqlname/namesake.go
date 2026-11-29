package mysqlname

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// FoldedNamesakeError refuses a run that covers two names a server that folds
// database and table names holds apart, while it reads both as one name.
//
// A MySQL or MariaDB server started with lower_case_table_names 1 or 2 stores
// and looks up every database and table name lowered ([Lowered]), so it
// creates no second name the fold reads as the first. It holds two only when
// the setting was raised after both were created: MariaDB starts on such a
// data directory, and MySQL refuses to start with `Different
// lower_case_table_names settings for server ('1') and data dictionary ('0')`.
// The server then reaches the lowered name by either spelling. Measured on
// MariaDB 12.3.3 restarted with lower_case_table_names=1 over the databases
// NM2 and nm2:
//
//   - SHOW DATABASES lists both, `SELECT * FROM NM2.keep` reads nm2.keep, and
//     a session on a URL naming NM2 answers nm2 for DATABASE();
//   - a whole-server apply for a file that declares nm2 planned `DROP TABLE
//     NM2.keep` and `DROP DATABASE NM2`, which drop nm2.keep and nm2, and an
//     apply on a URL naming NM2 for a file that declares keep alone dropped
//     nm2.other;
//   - information_schema answers a lookup of either name with the rows of
//     nm2, and a scan with the rows of both, so a read of nm2 described the
//     primary key of keep as (id, id).
//
// No selection can keep one of the two and change the other, since every
// statement reaches one of them only, and no read can describe them apart, so
// a run that covers both is refused before anything is planned.
type FoldedNamesakeError struct {
	// Selector is the selector that meets both names, as written: a
	// --schemas name, or an --include or --exclude pattern.
	Selector string
	// URLDatabase is the database a URL that selects one database names, as
	// written, where the server holds that database beside a namesake.
	URLDatabase string
	// Names are the names, as the server holds them, in order. A table is
	// qualified with its database.
	Names []string
}

// Error names what meets the names, the names, the name the server reaches by
// either spelling, and the way out. With neither Selector nor URLDatabase set,
// the names are what a read covers.
func (e *FoldedNamesakeError) Error() string {
	quoted := make([]string, 0, len(e.Names))
	for _, name := range e.Names {
		quoted = append(quoted, strconv.Quote(name))
	}
	names := strings.Join(quoted, " and ")
	subject := "the read covers " + names
	remedy := "leave their database out of the run"
	switch {
	case e.URLDatabase != "":
		subject = fmt.Sprintf("database %q in the URL meets %s", e.URLDatabase, names)
		remedy = "name another database in the URL"
	case e.Selector != "":
		subject = fmt.Sprintf("selector %q meets %s", e.Selector, names)
		remedy = "select neither with --schemas or --include"
	}
	var reached string
	if len(e.Names) > 0 {
		reached = strconv.Quote(Lowered(e.Names[0]))
	}
	return fmt.Sprintf("%s, which the server holds as separate names although it folds names and reads them all "+
		"as %s: a server started with lower_case_table_names 1 or 2 holds such names only when the setting was raised "+
		"after they were created, and a statement that names any of them reaches %s, so the run is refused; "+
		"drop or rename all but one of them under the setting they were created with, or %s",
		subject, reached, reached, remedy)
}

// HeldNamesakes is the first group of names in held, in byte order of the
// name the fold reads them as, that a server folding names holds apart and
// reads as one, sorted; nil where held holds no such group.
func HeldNamesakes(held []string) []string {
	byFolded := make(map[string]map[string]struct{})
	for _, name := range held {
		folded := Lowered(name)
		if byFolded[folded] == nil {
			byFolded[folded] = make(map[string]struct{})
		}
		byFolded[folded][name] = struct{}{}
	}
	for _, folded := range slices.Sorted(maps.Keys(byFolded)) {
		if group := byFolded[folded]; len(group) > 1 {
			return slices.Sorted(maps.Keys(group))
		}
	}
	return nil
}

// NamesakeDatabasesQuery is the statement that lists, in byte order, every
// database the server holds whose name it lowers to the name it lowers the
// session's database to: the database alone, or that database and its
// namesakes on a server that holds them ([FoldedNamesakeError]). The server
// lowers both names, as [SameDatabase] has it lower them, and they are
// compared as bytes, so neither Go's case rules nor the accent-insensitive
// collation of information_schema decide the answer. It binds nothing.
func NamesakeDatabasesQuery() string {
	return "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE " +
		loweredBytes("SCHEMA_NAME") + " = " + loweredBytes("DATABASE()") +
		" ORDER BY CAST(SCHEMA_NAME AS BINARY)"
}
