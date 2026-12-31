package mysqllint

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintkit/mytype"
)

// InnoDB applies some ALTER TABLE clauses to the table's metadata, rebuilds
// the table in place for others while writes continue, and for the rest
// refuses every online algorithm and copies the whole table row by row with
// writes blocked. The rules in this file name the third class for the three
// clauses Atlas reports it for: a column type change (MY130), a primary key
// dropped with no replacement (rewrite/drop-primary-key), and a table converted to another
// character set (rewrite/convert-charset). Each fires only where the copy is established, so
// a MODIFY that widens a VARCHAR by ten characters, which InnoDB applies in
// place, is not reported as a copy because it is spelled with the same
// keyword as one that is.
//
// Every claim below was measured on MySQL 8.4.11 and MariaDB 11.8.9 by
// asking for ALGORITHM=INSTANT, then INPLACE, then COPY, and for the in-place
// forms also LOCK=NONE. Both servers agreed unless a line says otherwise
// (stokaro/ptah#2942):
//
//	column type change                            INSTANT   INPLACE   LOCK=NONE
//	INT -> BIGINT, INT -> INT UNSIGNED             refused   refused
//	DECIMAL(10,2) -> DECIMAL(12,2), DATETIME(6)    refused   refused
//	TEXT -> LONGTEXT, VARCHAR -> CHAR, ENUM -> VARCHAR
//	                                               refused   refused
//	VARCHAR(20) -> VARCHAR(10)                     refused   refused
//	VARCHAR(10) -> VARCHAR(20) utf8mb4             MySQL refused, MariaDB ok
//	                                                         ok        ok
//	VARCHAR(100) -> VARCHAR(200) utf8mb4           same as the line above
//	VARCHAR(60) -> VARCHAR(70) utf8mb4             refused   refused
//	  (240 to 280 bytes: the length prefix grows from one byte to two)
//	VARCHAR(200) -> VARCHAR(300) latin1            refused   refused
//	VARCHAR(10) latin1 -> utf8mb4                  refused   refused
//	VARCHAR(10) utf8mb3 -> utf8mb4                 MySQL refused, MariaDB ok
//	                                                         ok        ok
//	collation change alone                         MySQL refused, MariaDB ok
//	                                                         ok
//	collation change on an indexed column          MySQL: refused refused
//	                                               MariaDB: refused ok
//	INT(11) -> INT, INT -> INTEGER, DECIMAL(10) -> DECIMAL(10,0),
//	DOUBLE -> DOUBLE PRECISION, BOOLEAN -> TINYINT(1), CHAR -> CHAR(1),
//	INT UNSIGNED -> INT UNSIGNED ZEROFILL           ok        ok
//	nullability, DEFAULT, or COMMENT alone          not a type change
//
//	primary key                                   INSTANT   INPLACE   LOCK=NONE
//	DROP PRIMARY KEY alone                         refused   refused
//	  MariaDB with another NOT NULL UNIQUE key:              ok        ok
//	DROP PRIMARY KEY, ADD PRIMARY KEY (...)        refused   ok        ok
//	ADD PRIMARY KEY (...)                          refused   ok        ok
//
//	table character set                           INSTANT   INPLACE   LOCK=NONE
//	CONVERT TO CHARACTER SET, latin1 -> utf8mb4    refused   refused
//	  (likewise ascii, latin2, utf8mb3 <-> latin1, utf16, ucs2: every pair
//	  measured except the one below)
//	CONVERT TO ..., utf8mb3 -> utf8mb4
//	  VARCHAR(63) or CHAR                          MySQL refused, MariaDB ok
//	                                                         ok        ok
//	  VARCHAR(64) (192 to 256 bytes), or TEXT,
//	  which becomes a MEDIUMTEXT                   refused   refused
//	  ENUM or SET                                  MySQL: in place
//	                                               MariaDB: refused refused
//	  VARCHAR with an index                        MySQL: refused refused
//	                                               MariaDB: in place
//	CONVERT TO ... with no character column, or
//	  every column already in the target set       in place
//	DEFAULT CHARACTER SET = ..., COLLATE = ...     in place  ok        ok
//
// A refusal of INSTANT and INPLACE is the server saying the change needs
// ALGORITHM=COPY, and the message MySQL prints for it is "Cannot change
// column type. Try ALGORITHM=COPY". For a primary key it says "Dropping a
// primary key is not allowed without also adding a new primary key".
//
// The data consequence of a copy was measured too: a row whose value the
// new type cannot hold fails the copy with "Out of range value" or "Data
// truncated" under the strict SQL mode both servers default to, and is
// clamped or truncated when strict mode is off (300 into TINYINT reads back
// as 127, twenty characters into VARCHAR(5) as five).
//
// The keyed cases were measured on the same two servers with the column's
// keys and its current collation in hand (stokaro/ptah#2957), by asking for
// ALGORITHM=INPLACE, LOCK=NONE; a refusal is the copy:
//
//	                                              MySQL       MariaDB
//	collation restated, keyed or not               in place    in place
//	collation changed, no key on the column        in place    in place
//	collation changed, a key or a prefix key       copy        in place
//	utf8mb3 -> utf8mb4, VARCHAR/CHAR, no key       in place    in place
//	  the same with a whole-column key             copy        in place
//	  the same with a prefix key                   copy        copy
//	  the same on a keyed ENUM                     in place    copy
//	CONVERT TO ... utf8mb3 -> utf8mb4, a keyed
//	  VARCHAR among the columns                    copy        as above per key shape
//	MODIFY with no COLLATE                         the column takes the table's
//	                                               default collation, latin1_bin
//	                                               to latin1_swedish_ci
//	MODIFY with CHARACTER SET and no COLLATE       the set's own default, which
//	                                               differs between engines
//
// In place is an answer to ALGORITHM alone, and a statement can hold writes back
// all the same. The table below holds both answers for a change of collation, and
// for utf8mb3 to utf8mb4 with a collation of another name: the strongest algorithm
// the server takes, with LOCK=NONE where that is accepted too. Measured on MySQL
// 8.4 and 26.10 and on MariaDB 10.11 and 12.3; both lines of an engine agree.
//
//	                                       MySQL                    MariaDB
//	MODIFY, VARCHAR, CHAR or TEXT, no key  INPLACE, LOCK=NONE       INSTANT
//	CONVERT TO, VARCHAR, no key            INPLACE, LOCK=NONE       INSTANT
//	CONVERT TO, CHAR, no key               INPLACE, LOCK=SHARED     INSTANT
//	CONVERT TO, TEXT, no key, collation    INPLACE, LOCK=SHARED     INSTANT
//	CONVERT TO, utf8mb3 -> utf8mb4:
//	  LONGTEXT, no key                     INPLACE, LOCK=SHARED     INSTANT
//	  any other TEXT                       copy                     copy
//	utf8mb3 -> utf8mb4, CHAR(64) to
//	  CHAR(85), no key                     copy                     INSTANT
//	VARCHAR or CHAR, a secondary key       copy                     NOCOPY, LOCK=NONE
//	  a FULLTEXT key                       copy                     NOCOPY, LOCK=SHARED
//	  the clustered key, whole             copy                     copy
//	  the clustered key, a prefix          copy                     INPLACE, LOCK=NONE
//	TEXT, any key                          copy                     copy
//	ENUM or SET, keyed or not              INPLACE, LOCK=NONE       copy
//
// The clustered key is the primary key, and in a table without one the UNIQUE key
// over NOT NULL columns. utf8mb3 to utf8mb4 under the collation of the same name,
// utf8mb3_bin to utf8mb4_bin, leaves a whole key as it is: MariaDB answers INSTANT
// for every key but a prefix one, for which it copies.
//
// Every answer in place above is for a plain InnoDB table. The rest of the table
// decides too. These shapes were measured on the same four servers, and none of
// them gets a claim of a change in place:
//
//	                                       MySQL                    MariaDB
//	ENGINE = MyISAM, MEMORY, Aria          copy                     copy
//	CONVERT TO beside
//	  a key over an expression of text     copy                     cannot declare
//	  a STORED column computed from text   INPLACE, LOCK=NONE       copy
//	  a VIRTUAL one, with a key            copy                     copy
//	a new collation of the column the
//	  table is partitioned by              copy                     INSTANT
//	any change, a UNIQUE key USING HASH    has none                 copy
//	a rebuild of the table beside
//	  a FULLTEXT key                       copy                     INPLACE, LOCK=SHARED
//	  a SPATIAL key                        INPLACE, LOCK=SHARED     INPLACE, LOCK=SHARED
//	  a STORED column, or a VIRTUAL one
//	  with a key                           INPLACE, LOCK=NONE       copy
//
// Row formats, CHECK constraints, foreign keys, a FULLTEXT or SPATIAL key over
// another column and a VIRTUAL column with no key change no answer for a type. A
// server that takes no change of a column, one of a foreign key among them,
// refuses it on the dev database as well, so no finding is about it. The baseline
// does not say what a generated column or an expression reads, so a CONVERT TO is
// said to be in place only for a table that has neither.
//
// The type comparison reads the column's current spelling, character set and
// collation, and the keys on it, from the schema state the version starts
// from ([lintext.BaselineColumn.ColumnType], [lintext.BaselineColumn.Charset],
// [lintext.BaselineColumn.TableCharset], [lintext.BaselineColumn.Collation],
// [lintext.BaselineColumn.TableCollation] and [lintext.BaselineIndex]);
// without that state rewrite/alter-column-type and rewrite/convert-charset stay quiet, data-dependent/alter-column-type and locking/blocking-alter-table still report
// the statement, and migration lint names them as inputs the run did not
// supply. A clause that names a character set
// and no collation leaves the column on that set's default collation, which
// the two engines spell differently, so such a change is judged unknown
// rather than by a guess at the name.

// mysqlTextBases are the families whose conversion between character sets
// is never applied in place, superset or not.
var mysqlTextBases = map[string]bool{
	"tinytext": true, "text": true, "mediumtext": true, "longtext": true,
}

// keyCoverage is what the keys on a column look like to InnoDB's online DDL. The
// zero value is a column no key covers.
type keyCoverage struct {
	// covered reports a key part over the column, and prefix one over its leading
	// characters only.
	covered, prefix bool
	// clustered reports the column whole in the key InnoDB stores the rows by, and
	// clusteredPrefix its leading characters there.
	clustered, clusteredPrefix bool
	// fullText reports a FULLTEXT key.
	fullText bool
	// unsure reports a column of one of several UNIQUE keys InnoDB can store the
	// rows by. Which one it took is not in the baseline.
	unsure bool
}

// keyCoverageOf classifies the keys on one column of a table, both by the
// linter's normalized name.
func keyCoverageOf(state lintkit.State, table, column string) keyCoverage {
	var coverage keyCoverage
	for _, idx := range state.ColumnIndexes(table, column) {
		for _, part := range idx.Parts {
			if lintkit.NormalizeIdent(part.Column) != column {
				continue
			}
			coverage.covered = true
			coverage.prefix = coverage.prefix || part.Prefix > 0
			coverage.fullText = coverage.fullText || strings.EqualFold(idx.Method, "FULLTEXT")
		}
	}
	clustering := clusteringKeys(state, table)
	for _, idx := range clustering {
		for _, part := range idx.Parts {
			switch {
			case lintkit.NormalizeIdent(part.Column) != column:
			case len(clustering) > 1:
				coverage.unsure = true
			case part.Prefix > 0:
				coverage.clusteredPrefix = true
			default:
				coverage.clustered = true
			}
		}
	}
	return coverage
}

// clusteringKeys are the keys InnoDB can store the rows of a table by: the
// primary key, or without one each UNIQUE key over whole columns that are all NOT
// NULL.
func clusteringKeys(state lintkit.State, table string) []lintext.BaselineIndex {
	indexes := state.TableIndexes(table)
	if at := slices.IndexFunc(indexes, func(idx lintext.BaselineIndex) bool { return idx.Primary }); at >= 0 {
		return indexes[at : at+1]
	}
	return slices.DeleteFunc(slices.Clone(indexes), func(idx lintext.BaselineIndex) bool {
		return !idx.Unique || idx.Incomplete || len(idx.Parts) == 0 || slices.ContainsFunc(idx.Parts, func(part lintext.BaselineIndexPart) bool {
			column, known := state.Column(table, lintkit.NormalizeIdent(part.Column))
			return part.Prefix > 0 || !known || !column.NotNull
		})
	})
}

// tableShape is what decides, beside the keys on the changed column, whether the
// server applies a change in place. The zero value is a table nothing is known of.
type tableShape struct {
	// innodb reports an InnoDB table whose keys are all of a kind the measurement
	// covers.
	innodb bool
	// partitioned reports a PARTITION BY clause.
	partitioned bool
	// computed reports a generated column, or a key part that is an expression or
	// that the reader could not name.
	computed bool
	// special reports a key that is no B-tree, such as a FULLTEXT or SPATIAL one.
	special bool
}

// tableShapeOf reads the shape of one table, by the linter's normalized name.
func tableShapeOf(state lintkit.State, table string) tableShape {
	columns := state.TableColumns(table)
	if len(columns) == 0 {
		return tableShape{}
	}
	shape := tableShape{
		innodb:      strings.EqualFold(columns[0].TableEngine, "InnoDB"),
		partitioned: columns[0].TablePartitioned,
		computed:    slices.ContainsFunc(columns, func(column lintext.BaselineColumn) bool { return column.Generated }),
	}
	for _, idx := range state.TableIndexes(table) {
		switch strings.ToUpper(idx.Method) {
		case "BTREE":
		case "FULLTEXT", "SPATIAL", "VECTOR":
			shape.special = true
		default:
			// MariaDB copies a table with a UNIQUE key USING HASH for every change.
			shape.innodb = false
		}
		shape.computed = shape.computed || idx.Incomplete ||
			slices.ContainsFunc(idx.Parts, func(part lintext.BaselineIndexPart) bool { return part.Column == "" })
	}
	return shape
}

// rebuildsOnline reports a table both servers rebuild in place with writes
// allowed.
func (s tableShape) rebuildsOnline() bool {
	return s.innodb && !s.computed && !s.special
}

// lengthPrefixClass is 1 or 2, the bytes the row format spends on a
// VARCHAR's length, or zero when the character set is not known.
func lengthPrefixClass(n int) int {
	switch {
	case n <= 0:
		return 0
	case n <= 255:
		return 1
	default:
		return 2
	}
}

// typeOutcome is what InnoDB does with one column type change.
type typeOutcome int

const (
	// typeUnchanged: the two spellings name the same storage.
	typeUnchanged typeOutcome = iota
	// typeMemberList: ENUM to ENUM or SET to SET, which members.go judges.
	typeMemberList
	// typeInPlace: applied without a copy, with writes allowed.
	typeInPlace
	// typeInPlaceLocked: applied without a copy, and LOCK=NONE is refused, so
	// writes wait for the statement.
	typeInPlaceLocked
	// typeUnknown: the outcome depends on a fact the baseline does not carry.
	typeUnknown
	// typeCopy: ALGORITHM=INSTANT and INPLACE are refused, the table is copied.
	typeCopy
)

// typeTransition is the comparison of a column's type before and after a
// MODIFY or CHANGE, with the sentence that says why the outcome is what it
// is.
type typeTransition struct {
	outcome typeOutcome
	why     string
	// engine names the one engine that copies the table for a change of
	// collation, and is empty where both do.
	engine string
	// algorithm is what a change applied in place runs with.
	algorithm onlineAlgorithm
}

// onlineAlgorithm is the strongest ALGORITHM an engine takes with LOCK=NONE for a
// change in place. The greater one does more work.
type onlineAlgorithm int

const (
	// onlineUsual is INPLACE on MySQL and INSTANT on MariaDB.
	onlineUsual onlineAlgorithm = iota
	// onlineNoCopy is NOCOPY, MariaDB's name for a change that rebuilds an index and
	// not the table.
	onlineNoCopy
	// onlineRebuild is INPLACE, which rebuilds the table.
	onlineRebuild
)

func (a onlineAlgorithm) String() string {
	switch a {
	case onlineNoCopy:
		return "NOCOPY with LOCK=NONE"
	case onlineRebuild:
		return "INPLACE with LOCK=NONE"
	default:
		return "INPLACE with LOCK=NONE on MySQL, INSTANT on MariaDB"
	}
}

// columnChange is a change of one column's type, character set or collation.
type columnChange struct {
	old, updated mytype.Type
	// dialect is the engine the run targets, and keys what covers the column, for
	// the changes the two engines and the key shapes treat differently.
	dialect string
	keys    keyCoverage
	table   tableShape
	// convert reports that a CONVERT TO makes the change rather than a MODIFY or
	// CHANGE of the column. MySQL rebuilds the table for a CHAR or a TEXT of a
	// CONVERT TO and holds writes back meanwhile.
	convert bool
}

// decisive is the verdict that decides over a change with several parts: a copy
// before what the baseline cannot tell, and that before a change in place. Parts
// applied in place are named together.
func decisive(verdicts ...typeTransition) typeTransition {
	decided := verdicts[0]
	for _, verdict := range verdicts[1:] {
		switch {
		case verdict.outcome > decided.outcome:
			decided = verdict
		case verdict.outcome == typeInPlace && decided.outcome == typeInPlace:
			decided.why += " and " + verdict.why
			decided.algorithm = max(decided.algorithm, verdict.algorithm)
		}
	}
	return decided
}

// whereMeasured is verdict for a table of a shape the measurement covers. For any
// other, a change in place is typeUnknown, so no rule says that writes go on. A
// copy stands: nothing about the table takes one away.
func (c columnChange) whereMeasured(verdict typeTransition) typeTransition {
	if verdict.outcome != typeInPlace && verdict.outcome != typeInPlaceLocked {
		return verdict
	}
	recoded := c.old.Charset != c.updated.Charset || c.old.Collate != c.updated.Collate
	switch {
	case !c.table.innodb,
		recoded && c.table.partitioned,
		c.convert && c.table.computed,
		verdict.algorithm == onlineRebuild && !c.table.rebuildsOnline():
		return typeTransition{outcome: typeUnknown}
	default:
		return verdict
	}
}

// compareTypes decides the outcome of a MODIFY or CHANGE for one column.
func (c columnChange) compareTypes() typeTransition {
	old, updated := c.old, c.updated
	if old.Base != updated.Base {
		return typeTransition{outcome: typeCopy, why: fmt.Sprintf("changes the type from %s to %s", old.Spell(), updated.Spell())}
	}
	if old.Members.Kind != 0 && old.Charset == updated.Charset {
		return typeTransition{outcome: typeMemberList}
	}
	text := c.compareText()
	if old.Unsigned != updated.Unsigned {
		return decisive(text, typeTransition{outcome: typeCopy, why: fmt.Sprintf("changes the type from %s to %s", old.Spell(), updated.Spell())})
	}
	if old.SameStorage(updated) {
		return text
	}
	if text.outcome == typeUnknown && old.Charset == updated.Charset && !c.keys.covered {
		// Whichever collation the column takes, no key has to follow it.
		return compareLengths(old, updated)
	}
	return decisive(text, compareLengths(old, updated))
}

// compareText judges the character set and the collation of a change: by the set
// where it changes, and by the collation where it does not.
func (c columnChange) compareText() typeTransition {
	if c.old.Charset != c.updated.Charset {
		return c.compareCharsets()
	}
	return c.compareCollations()
}

// compareCollations judges a change of collation within one character set.
// Restating the collation changes nothing on either engine.
func (c columnChange) compareCollations() typeTransition {
	switch {
	case c.old.Collate == "" || c.old.Collate == c.updated.Collate || c.old.Collate == c.updated.Charset+"_"+c.updated.Collate:
		// MariaDB takes uca1400_ai_ci for the collation the catalog names with
		// the character set in front.
		return typeTransition{outcome: typeUnchanged}
	case c.updated.Collate == "":
		// The clause named a character set and no collation, so the column
		// takes that set's default, which the two engines spell differently.
		return typeTransition{outcome: typeUnknown}
	}
	change := fmt.Sprintf("changes the collation of %s from %s to %s", c.old.Spell(), c.old.Collate, c.updated.Collate)
	switch {
	case c.old.Members.Kind != 0:
		return c.compareMembersText(change)
	case mysqlTextBases[c.old.Base] && c.keys.covered:
		return typeTransition{outcome: typeCopy, why: change + " on a TEXT column a key covers, which both servers copy for"}
	default:
		return c.compareReordered(change)
	}
}

// compareMembersText judges a change of the collation of an ENUM or SET: MySQL
// applies it in place, keyed or not, and MariaDB copies the table.
func (c columnChange) compareMembersText(change string) typeTransition {
	switch c.dialect {
	case "mariadb":
		return typeTransition{outcome: typeCopy, engine: "MariaDB",
			why: fmt.Sprintf("%s, for which MariaDB copies the table on an %s", change, strings.ToUpper(c.old.Base))}
	case "mysql":
		return typeTransition{outcome: typeInPlace, why: change + ", which MySQL applies in place"}
	default:
		return typeTransition{outcome: typeUnknown}
	}
}

// compareReordered judges a change that gives the values of a VARCHAR, a CHAR or
// an unkeyed TEXT another order, so each key over the column has to be built
// again.
func (c columnChange) compareReordered(change string) typeTransition {
	switch {
	case !c.keys.covered:
		return c.compareUnkeyed(typeTransition{outcome: typeInPlace, why: change + " on a column no key covers, which both servers apply in place"})
	case c.keys.clustered:
		return typeTransition{outcome: typeCopy, why: change + " on a column of the key the rows are stored by, which both servers copy for"}
	case c.dialect == "mysql":
		return typeTransition{outcome: typeCopy, engine: "MySQL", why: change + " on a column a key covers; MySQL rebuilds the key for it and refuses " +
			"INSTANT and INPLACE, where the same change on a column no key covers is applied in place"}
	case c.dialect != "mariadb", c.keys.unsure:
		return typeTransition{outcome: typeUnknown}
	case c.keys.fullText:
		return typeTransition{outcome: typeInPlaceLocked, why: change + " on a column a FULLTEXT key covers, for which MariaDB builds the key again and refuses LOCK=NONE"}
	case c.keys.clusteredPrefix:
		return typeTransition{outcome: typeInPlace, algorithm: onlineRebuild, why: change + ", for which MariaDB rebuilds the table"}
	default:
		return typeTransition{outcome: typeInPlace, algorithm: onlineNoCopy, why: change + ", which MariaDB applies in place"}
	}
}

// compareUnkeyed is inPlace, the verdict on a column no key covers, corrected for
// a CONVERT TO of a CHAR or a TEXT: MySQL takes INPLACE for it and refuses
// LOCK=NONE, where it accepts both for a MODIFY of the same column.
func (c columnChange) compareUnkeyed(inPlace typeTransition) typeTransition {
	if !c.convert || c.dialect == "mariadb" || c.old.Base != "char" && !mysqlTextBases[c.old.Base] {
		return inPlace
	}
	if c.dialect != "mysql" {
		return typeTransition{outcome: typeUnknown}
	}
	inPlace.outcome = typeInPlaceLocked
	return inPlace
}

// compareLengths judges a change of parameters within one base type.
func compareLengths(old, updated mytype.Type) typeTransition {
	if (old.Base != "varchar" && old.Base != "varbinary") || len(old.Params) != 1 || len(updated.Params) != 1 {
		return typeTransition{outcome: typeCopy, why: fmt.Sprintf("changes the type from %s to %s", old.Spell(), updated.Spell())}
	}
	if updated.Params[0] < old.Params[0] {
		return typeTransition{outcome: typeCopy, why: fmt.Sprintf("narrows %s to %s", old.Spell(), updated.Spell())}
	}
	if old.Base == "varbinary" {
		return typeTransition{outcome: typeInPlace, why: "widens a VARBINARY"}
	}
	oldBytes, newBytes := old.VarcharBytes(), updated.VarcharBytes()
	oldClass, newClass := lengthPrefixClass(oldBytes), lengthPrefixClass(newBytes)
	switch {
	case oldClass == 0 || newClass == 0:
		return typeTransition{outcome: typeUnknown}
	case oldClass == newClass:
		return typeTransition{outcome: typeInPlace, why: "widens a VARCHAR within one length-prefix class"}
	default:
		return typeTransition{outcome: typeCopy, why: fmt.Sprintf(
			"widens %s to %s, which in %s takes the longest encoding from %d to %d bytes across the 255-byte line "+
				"where the row format's length prefix grows from one byte to two; a widening that stays on one side "+
				"of that line is applied in place, this one changes the row format",
			old.Spell(), updated.Spell(), updated.Charset, oldBytes, newBytes)}
	}
}

// compareCharsets judges the character-set half of a change on a character
// column. The only pair either engine converts in place is utf8mb3 to
// utf8mb4, and only for a shape whose bytes do not move. A TINYTEXT, TEXT or
// MEDIUMTEXT of a CONVERT TO becomes the next longer type and is copied like any
// other conversion. So is a VARCHAR whose longest encoding crosses 255 bytes, on
// MySQL a CHAR that does, and on MariaDB an ENUM or SET. A key over the column
// decides for the rest.
func (c columnChange) compareCharsets() typeTransition {
	old, updated := c.old, c.updated
	if !mytype.CharacterBases[old.Base] || old.Charset == "" || updated.Charset == "" || old.Charset == updated.Charset {
		return typeTransition{outcome: typeUnchanged}
	}
	if old.Charset != "utf8mb3" || updated.Charset != "utf8mb4" {
		return typeTransition{outcome: typeCopy, why: fmt.Sprintf(
			"changes the character set of %s from %s to %s, which re-encodes every stored value",
			old.Spell(), old.Charset, updated.Charset)}
	}
	crosses := lengthPrefixClass(old.VarcharBytes()) != lengthPrefixClass(updated.VarcharBytes())
	compatible := fmt.Sprintf("converts %s from utf8mb3 to utf8mb4, a conversion both servers apply in place for a short VARCHAR or a CHAR", old.Spell())
	switch {
	case mysqlTextBases[old.Base] && c.convert && old.Base != "longtext":
		return typeTransition{outcome: typeCopy, why: compatible + " but not for a TEXT column"}
	case mysqlTextBases[old.Base] && c.keys.covered:
		return typeTransition{outcome: typeCopy, why: compatible + " but not for a TEXT column a key covers"}
	case old.Base == "varchar" && crosses:
		return typeTransition{outcome: typeCopy, why: fmt.Sprintf(
			"%s but not for one whose longest encoding crosses 255 bytes (%d to %d here)",
			compatible, old.VarcharBytes(), updated.VarcharBytes())}
	case old.Base == "char" && crosses && c.dialect != "mariadb":
		return c.compareLongChar(compatible)
	case old.Members.Kind != 0:
		return c.compareMembersCharset(compatible)
	case !c.keys.covered:
		return c.compareUnkeyed(typeTransition{outcome: typeInPlace, why: compatible})
	default:
		return c.compareKeyedConversion(compatible)
	}
}

// compareLongChar judges the utf8mb3 to utf8mb4 conversion of a CHAR whose longest
// encoding crosses 255 bytes, on another engine than MariaDB: MySQL copies the
// table for it as for a VARCHAR.
func (c columnChange) compareLongChar(compatible string) typeTransition {
	if c.dialect != "mysql" {
		return typeTransition{outcome: typeUnknown}
	}
	return typeTransition{outcome: typeCopy, engine: "MySQL", why: fmt.Sprintf(
		"%s but not, on MySQL, for one whose longest encoding crosses 255 bytes (%d to %d here)",
		compatible, c.old.VarcharBytes(), c.updated.VarcharBytes())}
}

// compareMembersCharset judges the utf8mb3 to utf8mb4 conversion of an ENUM or
// SET: MySQL converts a list in place, keyed or not, and MariaDB copies the
// table.
func (c columnChange) compareMembersCharset(compatible string) typeTransition {
	switch c.dialect {
	case "mariadb":
		return typeTransition{outcome: typeCopy, why: fmt.Sprintf("%s, while MariaDB copies the table for an %s", compatible, strings.ToUpper(c.old.Base))}
	case "mysql":
		return typeTransition{outcome: typeInPlace, why: compatible}
	default:
		return typeTransition{outcome: typeUnknown}
	}
}

// compareKeyedConversion judges the utf8mb3 to utf8mb4 conversion of a short
// VARCHAR or CHAR under a key. MySQL copies for any key. On MariaDB it is a change
// of collation where the new collation has another name. Under the same name the
// values keep their order, and only a prefix key has to be built again, for which
// MariaDB copies the table.
func (c columnChange) compareKeyedConversion(compatible string) typeTransition {
	named := c.old.Collate != "" && c.updated.Collate != ""
	sameName := named && collationName(c.old) == collationName(c.updated)
	switch {
	case c.dialect == "mysql":
		return typeTransition{outcome: typeCopy, why: compatible + " but not, on MySQL, for one a key covers"}
	case named && !sameName:
		return c.compareReordered(fmt.Sprintf("converts %s from %s to %s", c.old.Spell(), c.old.Collate, c.updated.Collate))
	case c.keys.prefix:
		return typeTransition{outcome: typeCopy, why: compatible + " but not for one a prefix key covers, which both servers copy for"}
	case c.dialect != "mariadb":
		// Unknown engine: MySQL copies for the keyed column, MariaDB does not.
		return typeTransition{outcome: typeUnknown}
	case sameName:
		return typeTransition{outcome: typeInPlace, why: compatible}
	case c.keys.clustered, c.keys.unsure, c.keys.fullText:
		// The clause names no collation, and the release line decides whether the
		// default is the one of the same name.
		return typeTransition{outcome: typeUnknown}
	default:
		return typeTransition{outcome: typeInPlace, algorithm: onlineNoCopy, why: compatible}
	}
}

// collationName is the name of a collation without the character set in front.
func collationName(t mytype.Type) string {
	return strings.TrimPrefix(t.Collate, t.Charset+"_")
}

// copyConsequence is the copy every finding in this file describes, said once:
// by the engine that makes it where the other one applies every change of copied
// in place.
func copyConsequence(copied ...typeTransition) string {
	refuses := "both MySQL and MariaDB refuse"
	if engine := copied[0].engine; engine != "" && !slices.ContainsFunc(copied, func(other typeTransition) bool { return other.engine != engine }) {
		refuses = engine + " refuses"
	}
	return refuses + " ALGORITHM=INSTANT and INPLACE for it, so the server copies the whole table row by row and blocks writes until the copy finishes"
}

func columnChangeStatements(file *lintkit.File) []int {
	var indexes []int
	seen := -1
	for _, site := range mytype.ChangeSites(file.Statements) {
		if site.Statement == seen {
			continue
		}
		seen = site.Statement
		indexes = append(indexes, site.Statement)
	}
	return indexes
}

// resolvedColumnChange is a site joined to the column's current type.
type resolvedColumnChange struct {
	site       mytype.ChangeSite
	change     columnChange
	updated    mytype.Type
	transition typeTransition
}

func resolveColumnChanges(file *lintkit.File) []resolvedColumnChange {
	if !file.IsUp {
		return nil
	}
	var resolved []resolvedColumnChange
	for _, site := range mytype.ChangeSites(file.Statements) {
		column, ok := file.Baseline.Column(site.Table.Normalized, lintkit.NormalizeIdent(site.OldName))
		if !ok {
			continue
		}
		old, ok := mytype.ParseSpelling(column.ColumnType, column.Charset)
		if !ok {
			continue
		}
		stmt := &file.Statements[site.Statement]
		tableCharset := site.TableCharset(column.TableCharset)
		updated, _, ok := mytype.ParseAt(stmt.Words, site.TypeStart, tableCharset)
		if !ok {
			continue
		}
		old.Collate = mytype.NormalizeCollation(column.Collation)
		updated.Collate = resolvedCollation(updated, column, tableCharset)
		change := columnChange{old: old, updated: updated, dialect: file.Target.Name,
			keys:  keyCoverageOf(file.Baseline, site.Table.Normalized, lintkit.NormalizeIdent(site.OldName)),
			table: tableShapeOf(file.Baseline, site.Table.Normalized)}
		resolved = append(resolved, resolvedColumnChange{site: site, change: change, updated: updated,
			transition: change.whereMeasured(change.compareTypes())})
	}
	return resolved
}

// resolvedCollation is the collation a MODIFY or CHANGE leaves the column
// with: the one it names; the table's default when it names neither a
// collation nor a character set and the table's default set is the one the
// baseline recorded; and unknown otherwise, since a character set named
// without a collation takes that set's own default, which the two engines
// spell differently, and a table whose default set the file changed earlier
// has a default collation the baseline did not see.
func resolvedCollation(updated mytype.Type, column lintext.BaselineColumn, tableCharset string) string {
	switch {
	case updated.Collate != "":
		return updated.Collate
	case !mytype.CharacterBases[updated.Base] || updated.ExplicitCharset:
		return ""
	case mytype.NormalizeCharset(tableCharset) != mytype.NormalizeCharset(column.TableCharset):
		return ""
	default:
		return mytype.NormalizeCollation(column.TableCollation)
	}
}

func (c resolvedColumnChange) clause() string {
	if c.site.OldName != c.site.NewName {
		return "CHANGE COLUMN"
	}
	return "MODIFY COLUMN"
}

// mysqlCostRules is the family: the three copies Atlas names, each fired
// only where it is established.
func mysqlCostRules() []lintkit.Rule {
	return []lintkit.Rule{columnTypeCopyRule(), primaryKeyDropCopyRule(), charsetConversionCopyRule()}
}

func columnTypeCopyRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "rewrite/alter-column-type",
			Title:    "column type change copies the table",
			Severity: lintext.Warning,
			Targets:  family(),
			Subsumes: []string{"data-dependent/alter-column-type", "locking/blocking-alter-table"},
			Input:    lintext.InputBaselineSchema,
		},
		BaselineSubjects: columnChangeStatements,
		File: func(file *lintkit.File) []lintext.Violation {
			var findings []lintext.Violation
			for _, change := range resolveColumnChanges(file) {
				if change.transition.outcome != typeCopy {
					continue
				}
				message := fmt.Sprintf("%s %s.%s %s; %s. Every existing value is converted during the copy: "+
					"one the new type cannot hold fails the copy (Out of range value or Data truncated) under the strict SQL mode "+
					"both servers default to, and is clamped or truncated when strict mode is off. "+
					"Verify the old-to-new value mapping on production data first, and run the change through an online-DDL tool "+
					"such as gh-ost or pt-online-schema-change for a populated table",
					change.clause(), change.site.Table.Name, change.site.NewName, change.transition.why, copyConsequence(change.transition))
				findings = append(findings, lintext.Violation{Statement: change.site.Statement, Message: message,
					Subjects: []lintext.Subject{{Kind: lintext.SubjectColumn, Name: change.site.NewName, Parent: change.site.Table.Name,
						DataType: change.updated.Base}}})
			}
			return findings
		},
	}
}

func primaryKeyDropCopyRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "rewrite/drop-primary-key",
			Title:    "primary key dropped without a replacement copies the table",
			Severity: lintext.Warning,
			Targets:  family(),
		},
		Statement: func(_ *lintkit.File, stmt *lintext.Statement) (bool, string) {
			if !lintkit.IsAlterTable(stmt.Words) || !lintkit.ScanDropPrimaryKey(stmt.Words) || lintkit.ScanAddPrimaryKey(stmt.Words) {
				return false, ""
			}
			return true, "DROP PRIMARY KEY with no replacement key in the same statement: MySQL refuses ALGORITHM=INSTANT and INPLACE for it " +
				"(\"Dropping a primary key is not allowed without also adding a new primary key\") and copies the whole table row by row, " +
				"blocking writes until the copy finishes; MariaDB does the same unless another NOT NULL UNIQUE key exists for InnoDB to " +
				"promote to the clustered index. Add the replacement PRIMARY KEY in the same ALTER TABLE: both servers then rebuild the table " +
				"in place with writes allowed (ALGORITHM=INPLACE, LOCK=NONE)"
		},
	}
}

// charsetConversionSite is one CONVERT TO CHARACTER SET clause, with the
// collation it names or none.
type charsetConversionSite struct {
	statement         int
	table             lintkit.TableReference
	target, collation string
}

// spelled is the clause as a message names it.
func (s charsetConversionSite) spelled() string {
	clause := "CONVERT TO CHARACTER SET " + s.target
	if s.collation != "" {
		clause += " COLLATE " + s.collation
	}
	return clause
}

func charsetConversionSites(file *lintkit.File) []charsetConversionSite {
	var sites []charsetConversionSite
	for index := range file.Statements {
		stmt := &file.Statements[index]
		w := stmt.Words
		if !lintkit.IsAlterTable(w) {
			continue
		}
		table := lintkit.AlterTableReference(w, stmt.SourceWords)
		for _, i := range lintkit.ClauseStarts(w) {
			target, collation, ok := mytype.TableConversionClause(w, i)
			if !ok {
				continue
			}
			sites = append(sites, charsetConversionSite{statement: index, table: table, target: target, collation: collation})
		}
	}
	return sites
}

func charsetConversionStatements(file *lintkit.File) []int {
	var indexes []int
	seen := -1
	for _, site := range charsetConversionSites(file) {
		if site.statement == seen {
			continue
		}
		seen = site.statement
		indexes = append(indexes, site.statement)
	}
	return indexes
}

// convertedColumn is one column a conversion touches, with what happens to it.
type convertedColumn struct {
	name       string
	transition typeTransition
}

// resolveCharsetConversions joins each site to the table's columns and
// decides, column by column, which ones force the copy.
func resolveCharsetConversions(file *lintkit.File) []resolvedCharsetConversion {
	if !file.IsUp {
		return nil
	}
	var resolved []resolvedCharsetConversion
	for _, site := range charsetConversionSites(file) {
		columns := file.Baseline.TableColumns(site.table.Normalized)
		if len(columns) == 0 {
			continue
		}
		conversion := resolvedCharsetConversion{site: site, table: tableShapeOf(file.Baseline, site.table.Normalized)}
		for _, column := range columns {
			old, ok := mytype.ParseSpelling(column.ColumnType, column.Charset)
			if !ok && column.Charset != "" || ok && mytype.CharacterBases[old.Base] && old.Charset == "" {
				conversion.columns = append(conversion.columns, convertedColumn{name: column.Name, transition: typeTransition{outcome: typeUnknown}})
				continue
			}
			if !ok || !mytype.CharacterBases[old.Base] {
				continue
			}
			old.Collate = mytype.NormalizeCollation(column.Collation)
			updated := old
			updated.Charset, updated.Collate = site.target, site.collation
			change := columnChange{old: old, updated: updated, dialect: file.Target.Name, convert: true, table: conversion.table,
				keys: keyCoverageOf(file.Baseline, site.table.Normalized, lintkit.NormalizeIdent(column.Name))}
			conversion.columns = append(conversion.columns, convertedColumn{name: column.Name,
				transition: change.whereMeasured(change.compareText())})
		}
		resolved = append(resolved, conversion)
	}
	return resolved
}

type resolvedCharsetConversion struct {
	site    charsetConversionSite
	table   tableShape
	columns []convertedColumn
}

// copied and inPlace split the columns by outcome.
func (c resolvedCharsetConversion) copied() []convertedColumn {
	var out []convertedColumn
	for _, column := range c.columns {
		if column.transition.outcome == typeCopy {
			out = append(out, column)
		}
	}
	return out
}

func (c resolvedCharsetConversion) inPlace() int {
	n := 0
	for _, column := range c.columns {
		if column.transition.outcome == typeInPlace || column.transition.outcome == typeInPlaceLocked {
			n++
		}
	}
	return n
}

func charsetConversionCopyRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "rewrite/convert-charset",
			Title:    "character set conversion copies the table",
			Severity: lintext.Warning,
			Targets:  family(),
			Subsumes: []string{"locking/blocking-alter-table"},
			Input:    lintext.InputBaselineSchema,
		},
		BaselineSubjects: charsetConversionStatements,
		File: func(file *lintkit.File) []lintext.Violation {
			var findings []lintext.Violation
			for _, conversion := range resolveCharsetConversions(file) {
				copied := conversion.copied()
				if len(copied) == 0 {
					continue
				}
				var reasons []string
				var transitions []typeTransition
				for _, column := range copied {
					reasons = append(reasons, column.name+" ("+column.transition.why+")")
					transitions = append(transitions, column.transition)
				}
				message := fmt.Sprintf("%s on %s cannot be applied in place for %d column%s: %s; %s",
					conversion.site.spelled(), conversion.site.table.Name, len(copied), lintkit.Plural(len(copied)),
					strings.Join(reasons, "; "), copyConsequence(transitions...))
				if n := conversion.inPlace(); n > 0 {
					message += fmt.Sprintf(". The other %d character column%s of the table would have converted in place", n, lintkit.Plural(n))
				}
				message += ". Convert the columns that need it one at a time through an online-DDL tool such as gh-ost or pt-online-schema-change, " +
					"or change only the table default (DEFAULT CHARACTER SET) if new columns are all that should change"
				findings = append(findings, lintext.Violation{Statement: conversion.site.statement, Message: message,
					Subjects: []lintext.Subject{{Kind: lintext.SubjectTable, Name: conversion.site.table.Name}}})
			}
			return findings
		},
	}
}
