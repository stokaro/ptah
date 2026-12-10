package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A MergeTree table's settings can give it storage outside the dev database
// with no ENGINE clause that says so. Measured on 26.11 and 24.10:
//
//   - `SETTINGS disk = disk(type = 's3', endpoint = ...)` defines a disk in the
//     statement, and the server contacts the endpoint while it creates the
//     table; a `local` disk names a directory, and `web` and
//     `s3_plain_rewritable` disks name endpoints too;
//   - remote_fs_zero_copy_zookeeper_path names a Keeper path, which CREATE
//     TABLE and ALTER TABLE ... MODIFY SETTING take; a session holds a setting
//     of the same name with the merge_tree_ prefix, and the guard refuses that
//     spelling too rather than measure which tables it reaches;
//   - table_disk, on 26.11, puts a table at the root of its disk rather than
//     under the table's own path.
//
// A disk or a storage policy the server's configuration declares is not
// refused: `disk = 'name'`, `storage_policy = 'name'` and TTL ... TO DISK or
// TO VOLUME keep each table's parts under store/<uuid>/ on the disk, and on an
// S3 disk the objects get keys of their own. Measured on 26.11 with a local
// and an S3 disk: DROP DATABASE ... SYNC of a database with three such tables
// removed its 36 objects and left a table of another database on the same
// disk with its 12 objects and its rows.

// externalStorageSetting names the setting of tokens that gives a table
// storage outside the dev database, as the note above lists them, or returns
// "" when none does. A setting is read where a statement assigns one
// ([settingListStarts]): by the name before the equals sign, bare or quoted,
// with or without the merge_tree_ prefix a session spells it with, and by a
// disk(...) call as the value. A column of the same name, in an UPDATE or a
// WHERE clause, is not a setting, and the rows of an INSERT are data.
func externalStorageSetting(tokens []lexer.Token) string {
	tokens = sqlTokens(tokens)
	for _, start := range settingListStarts(tokens) {
		assignments, _ := settingAssignments(tokens, start)
		for _, assignment := range assignments {
			if isInlineDisk(tokens, assignment.value) {
				return "inline disk definition"
			}
			name := strings.TrimPrefix(strings.ToLower(tokenText(tokens[assignment.name])), "merge_tree_")
			if name == "remote_fs_zero_copy_zookeeper_path" || name == "table_disk" {
				return name + " setting"
			}
		}
	}
	return ""
}

// settingListStarts returns the index of the first name of each list of
// settings tokens assign: the assignments of a SET statement, of MODIFY
// SETTING, and after each SETTINGS keyword, which a table, a view's inner
// engine, a database, a dictionary and a query take, its list parenthesized
// or not.
func settingListStarts(tokens []lexer.Token) []int {
	var starts []int
	if clickHouseKeywordSequenceAt(tokens, 0, "SET") {
		starts = append(starts, 1)
	}
	for index := range tokens {
		switch {
		case clickHouseKeywordSequenceAt(tokens, index, "SETTINGS"):
			start := index + 1
			if start < len(tokens) && tokens[start].MatchOperatorValue("(") {
				start++
			}
			starts = append(starts, start)
		case clickHouseKeywordSequenceAt(tokens, index, "MODIFY", "SETTING"):
			starts = append(starts, index+2)
		}
	}
	return starts
}

// isInlineDisk reports a disk(...) call at index, the value that defines a
// disk in the statement, its name bare or quoted.
func isInlineDisk(tokens []lexer.Token, index int) bool {
	return index+1 < len(tokens) && strings.EqualFold(tokenText(tokens[index]), "disk") &&
		tokens[index+1].MatchOperatorValue("(")
}

// refuseExternalStorageSetting refuses a statement whose settings give a
// table storage outside the dev database; see [externalStorageSetting].
func refuseExternalStorageSetting(tokens []lexer.Token) error {
	setting := externalStorageSetting(tokens)
	if setting == "" {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: setting,
		Reason: "it gives a table storage the server reaches outside the dev database, a disk the statement " +
			"defines, a Keeper path or a disk's root, which the cleanup does not remove",
		Remedy: "name a disk or a storage policy the server's configuration declares, or leave the setting out",
	}
}

// embeddedRocksDBDirectory reports an EmbeddedRocksDB engine clause, at
// index, with a second argument: the directory the table keeps its data in.
// Measured on 24.10, EmbeddedRocksDB(0, '/tmp/x') writes to /tmp/x; 26.11
// takes a directory under user_files. On both, DROP DATABASE ... SYNC leaves
// the directory behind, and two tables that name one directory share it.
func embeddedRocksDBDirectory(tokens []lexer.Token, index int) bool {
	open := index + 1
	if replay.NormalizedIdentifier(tokens[index]) != "EMBEDDEDROCKSDB" ||
		open >= len(tokens) || !tokens[open].MatchOperatorValue("(") {
		return false
	}
	closing := closingGroup(tokens, open)
	depth := 0
	for _, token := range tokens[open+1 : closing] {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && token.MatchOperatorValue(","):
			return true
		}
	}
	return false
}
