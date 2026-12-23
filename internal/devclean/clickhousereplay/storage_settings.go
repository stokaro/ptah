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
// "" when none does. It does not read where a list of settings begins or ends.
// It scans every token of the statement but the rows of an INSERT
// ([sqlTokens]) for a disk(...) call and for a setting's name, read as the
// server reads it, bare, in backticks or in double quotes, with escapes
// decoded, and with or without the merge_tree_ prefix a session spells it
// with ([isStorageSettingName]). A string literal is a value: measured on both
// lines, the server takes neither a setting's name nor the disk call in single
// quotes.
//
// A name the token before it puts in an object's place ([namesAnObject]) is
// that object's name, so a table called disk or table_disk is not refused.
// Every other name is a setting unless the token after it makes it a column
// in an expression ([isColumnFollower]). An equals sign does not: 26.11 and
// 24.10 read `table_disk == 1` as the setting too. Neither does the end of a
// list, since 26.11 reads a setting written with no value, `SETTINGS
// table_disk`, as set to true.
//
// A reader that follows the grammar of every list is only as strong as its
// rules for the end of a list, and each rule it gets wrong hides the settings
// after it: a number the lexer splits where the server does not, a name
// written with no value, a clause the reader does not know. The scan reads no
// such rule. Its cost is a column of the same name, refused wherever no
// column follower comes after it, and a run that trusts its SQL lifts the
// refusal.
func externalStorageSetting(tokens []lexer.Token) string {
	tokens = sqlTokens(tokens)
	for index, token := range tokens {
		if !isNameToken(token) || index > 0 && namesAnObject(tokens[index-1]) {
			continue
		}
		name := strings.ToLower(tokenText(token))
		followed := index+1 < len(tokens)
		switch {
		case name == "disk" && followed && tokens[index+1].MatchOperatorValue("("):
			return "inline disk definition"
		case isStorageSettingName(name) && (!followed || !isColumnFollower(tokens[index+1])):
			return strings.TrimPrefix(name, "merge_tree_") + " setting"
		}
	}
	return ""
}

// isNameToken reports a token the server reads as a name: an identifier, bare
// or in backticks, or a name in double quotes, which the lexer reads as a
// string. A single-quoted string and a heredoc are literals.
func isNameToken(token lexer.Token) bool {
	return token.Type == lexer.TokenIdentifier ||
		token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`)
}

// namesAnObject reports a token after which a name is the name of a table, a
// view or a dictionary: the dot of a qualified name, and the unquoted words
// TABLE, INTO, EXISTS, VIEW, DICTIONARY and TO, after which CREATE, ALTER,
// INSERT and a materialized view's TO clause take a name and then a list in
// parentheses. Measured on 26.11 and 24.10, neither line takes a disk call
// after any of them, `disk = db.disk(...)` and `disk = TABLE disk(...)`
// included, and either prints a disk the statement defines as `disk =
// disk(...)`, so the server's reading of a statement still shows every such
// disk to the scan. A qualified setting name, `x.table_disk`, is an unknown
// setting on both lines.
func namesAnObject(token lexer.Token) bool {
	if token.MatchOperatorValue(".") {
		return true
	}
	if token.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(token.Value) {
	case "DICTIONARY", "EXISTS", "INTO", "TABLE", "TO", "VIEW":
		return true
	default:
		return false
	}
}

// isStorageSettingName reports the lower-case name of a setting the note above
// lists, remote_fs_zero_copy_zookeeper_path or table_disk, with or without
// the merge_tree_ prefix.
func isStorageSettingName(name string) bool {
	switch strings.TrimPrefix(name, "merge_tree_") {
	case "remote_fs_zero_copy_zookeeper_path", "table_disk":
		return true
	default:
		return false
	}
}

// isColumnFollower reports a token after which a name is a column in an
// expression, not a setting: a comparison other than equality, an arithmetic
// or a concatenation operator, a subscript, a cast, the ternary operator, and
// the words of IN, LIKE, BETWEEN, IS, AND, OR and FROM. Measured on 26.11,
// which reads a setting written with no value, the server refuses each of them
// after a name in the settings of CREATE TABLE, CREATE DATABASE, MODIFY
// SETTING and SET; it takes FROM there only after the settings of an INSERT,
// which create no table. Any other token leaves the name a setting, so a list
// rule the scan does not know refuses rather than passes.
func isColumnFollower(token lexer.Token) bool {
	if token.Type == lexer.TokenOperator {
		// The lexer reads an operator one character at a time, so these
		// open !=, <>, <=, >=, || and :: too.
		switch token.Value {
		case "!", "<", ">", "+", "-", "*", "/", "%", "|", "[", ":", "?":
			return true
		default:
			return false
		}
	}
	if token.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(token.Value) {
	case "AND", "BETWEEN", "FROM", "GLOBAL", "ILIKE", "IN", "IS", "LIKE", "NOT", "OR":
		return true
	default:
		return false
	}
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
		Remedy: "name a disk or a storage policy the server's configuration declares, or leave the setting out; " +
			"a column of the same name is read as the setting unless a comparison other than =, an arithmetic " +
			"operator, ||, a subscript, a cast, ? or one of AND, BETWEEN, FROM, GLOBAL, ILIKE, IN, IS, LIKE, " +
			"NOT and OR follows it",
		TrustRemedy: ", and replays on a run that trusts its SQL",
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
