package lint_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// costCollated is one baseline column of orders with its collation and the
// table's default collation, the two facts a MODIFY that names no COLLATE
// is judged by.
func costCollated(name, columnType, charset, tableCharset, collation, tableCollation string) lintext.BaselineColumn {
	column := costColumn(name, columnType, charset, tableCharset)
	column.Collation = collation
	column.TableCollation = tableCollation
	return column
}

// costKey is one baseline key of orders over whole columns; costPrefixKey
// keys the leading characters of one column, MySQL's `KEY (note(5))`.
func costKey(name string, columns ...string) lintext.BaselineIndex {
	parts := make([]lintext.BaselineIndexPart, 0, len(columns))
	for _, column := range columns {
		parts = append(parts, lintext.BaselineIndexPart{Column: column})
	}
	return lintext.BaselineIndex{Version: 2, Table: "orders", Name: name, Parts: parts, Method: "BTREE"}
}

// costPrimaryKey is the primary key of orders over whole columns.
func costPrimaryKey(columns ...string) lintext.BaselineIndex {
	key := costKey("PRIMARY", columns...)
	key.Primary, key.Unique = true, true
	return key
}

func costPrefixKey(name, column string, prefix int) lintext.BaselineIndex {
	return lintext.BaselineIndex{Version: 2, Table: "orders", Name: name, Parts: []lintext.BaselineIndexPart{{Column: column, Prefix: prefix}}, Method: "BTREE"}
}

func analyzeCostState(c *qt.C, dialect, alter string, columns []lintext.BaselineColumn, indexes []lintext.BaselineIndex) lint.Analysis {
	c.Helper()
	opts := costOptions(dialect, columns)
	opts.BaselineIndexes = indexes
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(costFS(alter)), opts)
	c.Assert(err, qt.IsNil)
	return analysis
}

// latin1Note is the column the collation rows change: latin1_swedish_ci on a
// table whose default is the same, so a MODIFY with no COLLATE keeps it.
func latin1Note(collation string) lintext.BaselineColumn {
	return costCollated("note", "varchar(10)", "latin1", "latin1", collation, "latin1_swedish_ci")
}

// TestColumnTypeCopyRule_ReadsTheKeysOnTheColumn pins rewrite/alter-column-type to the changes
// measured to copy only because of a key on the column: a collation change
// on MySQL, and the utf8mb3 to utf8mb4 conversion of a short VARCHAR or
// CHAR on MySQL with any key and on both engines with a prefix key.
func TestColumnTypeCopyRule_ReadsTheKeysOnTheColumn(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		alter   string
		column  lintext.BaselineColumn
		indexes []lintext.BaselineIndex
		want    []string
	}{
		{
			name:    "MySQL copies for a collation change on a keyed column",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			column:  latin1Note("latin1_swedish_ci"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
			want: []string{
				"changes the collation of varchar(10) from latin1_swedish_ci to latin1_bin on a column a key covers",
				"the same change on a column no key covers is applied in place",
			},
		},
		{
			name:    "a prefix key is a key",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			column:  latin1Note("latin1_swedish_ci"),
			indexes: []lintext.BaselineIndex{costPrefixKey("k_note", "note", 5)},
			want:    []string{"on a column a key covers"},
		},
		{
			name:    "a composite key that reads the column is a key",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			column:  latin1Note("latin1_swedish_ci"),
			indexes: []lintext.BaselineIndex{costKey("k_total_note", "total", "note")},
			want:    []string{"on a column a key covers"},
		},
		{
			name:    "a MODIFY that names no COLLATE resets a keyed column to the table default",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10);",
			column:  latin1Note("latin1_bin"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
			want:    []string{"from latin1_bin to latin1_swedish_ci"},
		},
		{
			name:    "MySQL copies for utf8mb3 to utf8mb4 on a keyed VARCHAR",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20) CHARACTER SET utf8mb4;",
			column:  costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
			want:    []string{"converts varchar(10) from utf8mb3 to utf8mb4", "but not, on MySQL, for one a key covers"},
		},
		{
			name:    "MySQL copies for utf8mb3 to utf8mb4 on a keyed CHAR",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note CHAR(10) CHARACTER SET utf8mb4;",
			column:  costColumn("note", "char(10)", "utf8mb3", "utf8mb3"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
			want:    []string{"but not, on MySQL, for one a key covers"},
		},
		{
			name:    "both engines copy for utf8mb3 to utf8mb4 under a prefix key",
			dialect: "mariadb",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20) CHARACTER SET utf8mb4;",
			column:  costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"),
			indexes: []lintext.BaselineIndex{costPrefixKey("k_note", "note", 5)},
			want:    []string{"but not for one a prefix key covers, which both servers copy for"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeCostState(c, test.dialect, test.alter, []lintext.BaselineColumn{test.column}, test.indexes)
			c.Assert(costCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"rewrite/alter-column-type"})
			message := messageOf(analysis.Findings(), "rewrite/alter-column-type")
			for _, want := range test.want {
				c.Assert(message, qt.Contains, want)
			}
		})
	}
}

// TestColumnTypeCopyRule_StaysQuietWhereTheKeysAllow pins the measured
// in-place cases and the fail-closed ones: a restated collation, a change on
// a column no key covers, MariaDB's in-place collation change and whole-key
// conversion, MySQL's keyed ENUM, and the two shapes the file cannot judge.
func TestColumnTypeCopyRule_StaysQuietWhereTheKeysAllow(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		alter   string
		column  lintext.BaselineColumn
		indexes []lintext.BaselineIndex
	}{
		{
			name:    "a collation change on a column no key covers",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			column:  latin1Note("latin1_swedish_ci"),
			indexes: []lintext.BaselineIndex{costKey("k_total", "total")},
		},
		{
			name:    "the collation restated on a keyed column",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			column:  latin1Note("latin1_bin"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "no COLLATE on a column already at the table default",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10);",
			column:  latin1Note("latin1_swedish_ci"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "MariaDB applies a collation change in place, key or not",
			dialect: "mariadb",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			column:  latin1Note("latin1_swedish_ci"),
			indexes: []lintext.BaselineIndex{costPrefixKey("k_note", "note", 5)},
		},
		{
			name:    "MariaDB converts a whole-keyed VARCHAR in place",
			dialect: "mariadb",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20) CHARACTER SET utf8mb4;",
			column:  costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "MySQL converts a keyed ENUM in place",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY kind ENUM('a','b') CHARACTER SET utf8mb4;",
			column:  costColumn("kind", "enum('a','b')", "utf8mb3", "utf8mb3"),
			indexes: []lintext.BaselineIndex{costKey("k_kind", "kind")},
		},
		{
			name:    "a character set named without a collation takes a default the file cannot name",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) CHARACTER SET latin1;",
			column:  latin1Note("latin1_bin"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "a keyed collation change with no engine to judge it by",
			dialect: "",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			column:  latin1Note("latin1_swedish_ci"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "a keyed whole-column conversion with no engine to judge it by",
			dialect: "",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20) CHARACTER SET utf8mb4;",
			column:  costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"),
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeCostState(c, test.dialect, test.alter, []lintext.BaselineColumn{test.column}, test.indexes)
			c.Assert(costCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
		})
	}
}

// TestCharsetConversionCopyRule_ReadsTheKeys pins rewrite/convert-charset to the keyed
// columns a CONVERT TO utf8mb4 copies for, and to MariaDB's whole-key
// exemption.
func TestCharsetConversionCopyRule_ReadsTheKeys(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		indexes []lintext.BaselineIndex
		want    []string
	}{
		{
			name:    "MySQL copies for the keyed VARCHAR",
			dialect: "mysql",
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
			want:    []string{"for 1 column: note (", "but not, on MySQL, for one a key covers", "The other 1 character column of the table would have converted in place"},
		},
		{
			name:    "MariaDB copies for the prefix-keyed VARCHAR",
			dialect: "mariadb",
			indexes: []lintext.BaselineIndex{costPrefixKey("k_note", "note", 5)},
			want:    []string{"for 1 column: note (", "which both servers copy for"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			columns := []lintext.BaselineColumn{
				costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"),
				costColumn("body", "char(10)", "utf8mb3", "utf8mb3"),
			}
			analysis := analyzeCostState(c, test.dialect, "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;", columns, test.indexes)
			c.Assert(costCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"rewrite/convert-charset"})
			message := messageOf(analysis.Findings(), "rewrite/convert-charset")
			for _, want := range test.want {
				c.Assert(message, qt.Contains, want)
			}
		})
	}
}

// TestCharsetConversionCopyRule_MariaDBConvertsAWholeKeyedColumnInPlace is
// the control for the row above: the same conversion under a whole-column
// key is in place on MariaDB.
func TestCharsetConversionCopyRule_MariaDBConvertsAWholeKeyedColumnInPlace(t *testing.T) {
	c := qt.New(t)
	columns := []lintext.BaselineColumn{costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3")}
	analysis := analyzeCostState(c, "mariadb", "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;", columns,
		[]lintext.BaselineIndex{costKey("k_note", "note")})
	c.Assert(costCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
}

// utf8mb4Collated is a utf8mb4 column of orders with a collation of its own.
func utf8mb4Collated(name, columnType, collation string) lintext.BaselineColumn {
	return costCollated(name, columnType, "utf8mb4", "utf8mb4", collation, "utf8mb4_unicode_ci")
}

// TestCharsetConversionCopyRule_ReadsTheCollation pins rewrite/convert-charset to
// a CONVERT TO that keeps the character set and changes the collation. MySQL
// copies the table for a column a key covers. MariaDB copies it for a TEXT a key
// covers and for an ENUM.
func TestCharsetConversionCopyRule_ReadsTheCollation(t *testing.T) {
	tests := []struct {
		name, dialect, alter string
		column               lintext.BaselineColumn
		index                lintext.BaselineIndex
		want                 string
	}{
		{name: "MySQL, a keyed VARCHAR", dialect: "mysql", alter: "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
			column: utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci"), index: costKey("k", "note"),
			want: "CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin on orders cannot be applied in place for 1 column: " +
				"note (changes the collation of varchar(10) from utf8mb4_unicode_ci to utf8mb4_bin on a column a key covers; .*); MySQL refuses .*"},
		{name: "MySQL, another spelling of the clause", dialect: "mysql", alter: "ALTER TABLE orders CONVERT TO CHARSET utf8mb4 COLLATE = 'utf8mb4_bin', ADD COLUMN x int;",
			column: utf8mb4Collated("note", "char(10)", "utf8mb4_unicode_ci"), index: costPrefixKey("k", "note", 3),
			want: "CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin on orders .* note (changes the collation of char(10) from .*"},
		{name: "MySQL, a TEXT with a prefix key", dialect: "mysql", alter: "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
			column: utf8mb4Collated("body", "text", "utf8mb4_unicode_ci"), index: costPrefixKey("k", "body", 3),
			want: ".* body (changes the collation of text from .* on a TEXT column a key covers, which both servers copy for); both MySQL and MariaDB refuse .*"},
		{name: "MariaDB, a TEXT with a prefix key", dialect: "mariadb", alter: "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
			column: utf8mb4Collated("body", "text", "utf8mb4_unicode_ci"), index: costPrefixKey("k", "body", 3),
			want: ".* on a TEXT column a key covers, which both servers copy for); both MySQL and MariaDB refuse .*"},
		{name: "MariaDB, an ENUM no key covers", dialect: "mariadb", alter: "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
			column: utf8mb4Collated("kind", "enum('a','b')", "utf8mb4_unicode_ci"), index: costKey("k", "total"),
			want: ".* kind (changes the collation of enum.* from .*, for which MariaDB copies the table on an ENUM); MariaDB refuses .*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			analysis := analyzeCostState(c, test.dialect, test.alter, []lintext.BaselineColumn{test.column}, []lintext.BaselineIndex{test.index})

			c.Assert(costCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"rewrite/convert-charset"})
			c.Assert(messageOf(analysis.Findings(), "rewrite/convert-charset"), qt.Matches, strings.NewReplacer("(", "\\(", ")", "\\)").Replace(test.want))
		})
	}
}

// TestCharsetConversionCopyRule_StaysQuietWhereTheCollationAllows pins the
// conversions of one character set the servers apply in place, and the one that
// names no collation: the columns then take the set's default, which the two
// engines spell differently.
func TestCharsetConversionCopyRule_StaysQuietWhereTheCollationAllows(t *testing.T) {
	const convert = "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;"
	tests := []struct {
		name, dialect, alter string
		column               lintext.BaselineColumn
		index                lintext.BaselineIndex
	}{
		{name: "MySQL, no key on the column", dialect: "mysql", alter: convert,
			column: utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci"), index: costKey("k", "total")},
		{name: "MySQL, the collation it has", dialect: "mysql", alter: convert,
			column: utf8mb4Collated("note", "varchar(10)", "utf8mb4_bin"), index: costKey("k", "note")},
		{name: "MySQL, a keyed ENUM", dialect: "mysql", alter: convert,
			column: utf8mb4Collated("kind", "enum('a','b')", "utf8mb4_unicode_ci"), index: costKey("k", "kind")},
		{name: "MySQL, no collation in the clause", dialect: "mysql", alter: "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;",
			column: utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci"), index: costKey("k", "note")},
		{name: "MariaDB, a keyed VARCHAR", dialect: "mariadb", alter: convert,
			column: utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci"), index: costKey("k", "note")},
		{name: "MariaDB, the collation it has without the character set", dialect: "mariadb",
			alter:  "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE uca1400_ai_ci;",
			column: utf8mb4Collated("kind", "enum('a','b')", "utf8mb4_uca1400_ai_ci"), index: costKey("k", "kind")},
		{name: "no engine to judge it by", dialect: "", alter: convert,
			column: utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci"), index: costKey("k", "note")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			analysis := analyzeCostState(c, test.dialect, test.alter, []lintext.BaselineColumn{test.column}, []lintext.BaselineIndex{test.index})

			c.Assert(costCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
		})
	}
}

// TestColumnTypeCopyRule_MariaDBCopiesForTheCollationOfAKeyedText pins the one
// change of a collation a MODIFY makes that MariaDB copies the table for.
func TestColumnTypeCopyRule_MariaDBCopiesForTheCollationOfAKeyedText(t *testing.T) {
	c := qt.New(t)

	analysis := analyzeCostState(c, "mariadb", "ALTER TABLE orders MODIFY body TEXT COLLATE utf8mb4_bin;",
		[]lintext.BaselineColumn{utf8mb4Collated("body", "text", "utf8mb4_unicode_ci")}, []lintext.BaselineIndex{costPrefixKey("k", "body", 3)})

	c.Assert(costCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"rewrite/alter-column-type"})
	c.Assert(messageOf(analysis.Findings(), "rewrite/alter-column-type"), qt.Contains, "on a TEXT column a key covers, which both servers copy for")
}

// TestCostRules_CopyForTheKeyTheRowsAreStoredBy pins the change of a collation
// MariaDB copies the table for on a VARCHAR: one of the primary key, and of the
// UNIQUE key over NOT NULL columns that stands in for it. MySQL copies for each as
// for any key.
func TestCostRules_CopyForTheKeyTheRowsAreStoredBy(t *testing.T) {
	const convert, modify = "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
		"ALTER TABLE orders MODIFY note VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;"
	note := utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci")
	note.NotNull = true
	threeBytes := costCollated("note", "varchar(10)", "utf8mb3", "utf8mb3", "utf8mb3_unicode_ci", "utf8mb3_unicode_ci")
	unique := costKey("u", "note")
	unique.Unique = true
	tests := []struct {
		name, alter, rule string
		column            lintext.BaselineColumn
		index             lintext.BaselineIndex
	}{
		{name: "CONVERT, the primary key", alter: convert, rule: "rewrite/convert-charset", column: note, index: costPrimaryKey("note")},
		{name: "CONVERT, a composite primary key", alter: convert, rule: "rewrite/convert-charset", column: note, index: costPrimaryKey("id", "note")},
		{name: "CONVERT, the only unique key", alter: convert, rule: "rewrite/convert-charset", column: note, index: unique},
		{name: "CONVERT from utf8mb3, the primary key", alter: convert, rule: "rewrite/convert-charset", column: threeBytes, index: costPrimaryKey("note")},
		{name: "MODIFY, the primary key", alter: modify, rule: "rewrite/alter-column-type", column: note, index: costPrimaryKey("note")},
		{name: "MODIFY from utf8mb3, the primary key", alter: modify, rule: "rewrite/alter-column-type", column: threeBytes, index: costPrimaryKey("note")},
	}
	for _, dialect := range []string{"mariadb", "mysql"} {
		for _, test := range tests {
			t.Run(dialect+" "+test.name, func(t *testing.T) {
				c := qt.New(t)

				analysis := analyzeCostState(c, dialect, test.alter, []lintext.BaselineColumn{test.column}, []lintext.BaselineIndex{test.index})

				c.Assert(costCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{test.rule})
				c.Assert(messageOf(analysis.Findings(), test.rule), qt.Contains, "refuse")
				c.Assert(inPlaceCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
			})
		}
	}
}

// TestInPlaceRule_NamesTheAlgorithmMariaDBTakesUnderAKey pins what the in-place
// rule claims for a VARCHAR a key covers. MariaDB refuses INSTANT there. The two
// spellings of the statement get one answer.
func TestInPlaceRule_NamesTheAlgorithmMariaDBTakesUnderAKey(t *testing.T) {
	prefixPrimary := costPrefixKey("PRIMARY", "note", 3)
	prefixPrimary.Primary, prefixPrimary.Unique = true, true
	nullable := costKey("u", "note")
	nullable.Unique = true
	tests := []struct {
		name, want string
		indexes    []lintext.BaselineIndex
	}{
		{name: "a secondary key", want: "with writes allowed (NOCOPY with LOCK=NONE)", indexes: []lintext.BaselineIndex{costPrimaryKey("id"), costKey("k", "note")}},
		{name: "a prefix key", want: "with writes allowed (NOCOPY with LOCK=NONE)", indexes: []lintext.BaselineIndex{costPrimaryKey("id"), costPrefixKey("k", "note", 3)}},
		{name: "a unique key over a column that takes NULL", want: "with writes allowed (NOCOPY with LOCK=NONE)", indexes: []lintext.BaselineIndex{nullable}},
		{name: "a prefix primary key", want: "with writes allowed (INPLACE with LOCK=NONE)", indexes: []lintext.BaselineIndex{prefixPrimary}},
	}
	for _, alter := range []string{"ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;", "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE utf8mb4_bin;"} {
		for _, test := range tests {
			t.Run(test.name+" "+alter, func(t *testing.T) {
				c := qt.New(t)

				analysis := analyzeCostState(c, "mariadb", alter, []lintext.BaselineColumn{utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci")}, test.indexes)

				message := messageOf(analysis.Findings(), "rewrite/in-place-column-change")
				c.Assert(message, qt.Contains, test.want)
				c.Assert(message, qt.Not(qt.Contains), "INSTANT")
				c.Assert(costCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
			})
		}
	}
}

// TestInPlaceRule_LeavesTheBlockingWarningWhereWritesWait pins the statement MySQL
// runs in place and refuses LOCK=NONE for: the generic warning stays.
func TestInPlaceRule_LeavesTheBlockingWarningWhereWritesWait(t *testing.T) {
	for _, columnType := range []string{"char(10)", "text", "tinytext", "mediumtext"} {
		t.Run(columnType, func(t *testing.T) {
			c := qt.New(t)

			analysis := analyzeCostState(c, "mysql", "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
				[]lintext.BaselineColumn{utf8mb4Collated("body", columnType, "utf8mb4_unicode_ci")}, nil)

			c.Assert(rulesOf(analysis.Findings()), qt.Contains, "locking/blocking-alter-table")
			c.Assert(inPlaceCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
			c.Assert(costCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
		})
	}
}
