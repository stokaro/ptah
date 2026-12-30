// Package pgname derives the names PostgreSQL gives the objects a statement
// leaves unnamed, such as the `<table>_<column>_key` of a column-level UNIQUE.
//
// Two parts of Ptah need the same answer. The SQL schema reader names
// an unnamed constraint the way the server did, so a file compares equal to
// the database its own SQL built. The planner writes the name when it adds
// such a constraint, so the object it creates is the one the same declaration
// creates inside CREATE TABLE. One implementation serves both: two copies of
// the rule agree when the second is written and drift when the first changes.
package pgname

import (
	"fmt"
	"hash/crc32"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// maxIdentifierBytes is NAMEDATALEN - 1, the longest identifier PostgreSQL
// keeps, counted in bytes.
const maxIdentifierBytes = 63

// Object answers the name PostgreSQL's makeObjectName builds from two names
// and a label: `name1_name2_label`, fitted into 63 bytes.
//
// When the whole name does not fit, the longer of the two names loses one byte
// at a time, the second name on a tie, until both fit. Each is then cut back
// to a character boundary, so a multibyte name can come out shorter than 63
// bytes. The label is never shortened. Measured on PostgreSQL 18.6 against the
// names the server gives inline UNIQUE constraints.
//
// An empty name2 means none: the result is `name1_label`. An empty label means
// none as well.
//
// Object does not add the digit PostgreSQL appends when the name is already
// taken, because only the server knows what exists; a plan that writes the
// name explicitly fails on a taken name instead.
func Object(name1, name2, label string) string {
	overhead := 0
	name1Bytes := len(name1)
	name2Bytes := 0
	if name2 != "" {
		name2Bytes = len(name2)
		overhead++
	}
	if label != "" {
		overhead += len(label) + 1
	}
	available := maxIdentifierBytes - overhead
	for name1Bytes+name2Bytes > available {
		if name1Bytes > name2Bytes {
			name1Bytes--
		} else {
			name2Bytes--
		}
	}
	result := clip(name1, name1Bytes)
	if name2 != "" {
		result += "_" + clip(name2, name2Bytes)
	}
	if label != "" {
		result += "_" + label
	}
	return result
}

// Constraint answers the name PostgreSQL gives an unnamed constraint of one
// kind over columns of table: `<table>_<columns joined by _>_<label>`, fitted
// into 63 bytes as [Object] fits it, and numbered `<label>1`, `<label>2` and on
// while taken answers true. A nil taken treats every name as free. The table
// is the bare relation name, without its schema.
//
// The server cuts every identifier longer than 63 bytes before it derives a
// name, and ChooseForeignKeyConstraintNameAddition stops joining columns past
// 64 bytes. Neither is repeated here: the derived name keeps a prefix of at
// most 57 bytes of each part, and both cuts leave that prefix unchanged.
//
// Measured on PostgreSQL 18.6:
//
//	child (parent_id), FOREIGN KEY       child_parent_id_fkey
//	child (a, b), FOREIGN KEY            child_a_b_fkey
//	twice, two keys over (p)             twice_p_fkey, twice_p_fkey1
//	"MixedCase" ("ParentId")             MixedCase_ParentId_fkey
//	p (a, b), UNIQUE                     p_a_b_key
//	61-byte table, 53-byte column        a_table_name_that_is_quite_lo_a_column_name_that_is_also_r_fkey
//	                                     a_table_name_that_is_quite_lo_a_column_name_that_is_also_ra_key
//	ünï, a 62-byte column of ß           ünï_ñame_ß×23_fkey, 63 bytes and 37 characters
//	ünï, the same column after `a`       ünï_añame_ß×22_fkey, 62 bytes: the cut falls inside a ß
func Constraint(table string, columns []string, label string, taken func(string) bool) string {
	addition := strings.Join(columns, "_")
	numbered := label
	for pass := 1; ; pass++ {
		name := Object(table, addition, numbered)
		if taken == nil || !taken(name) {
			return name
		}
		numbered = label + strconv.Itoa(pass)
	}
}

// Interim answers the name a plan gives a constraint for as long as another
// constraint of its table needs the name it holds: `<name>__ptah_old`, fitted
// into 63 bytes. Written longer, the server cuts the name back to the one it
// holds and answers that the name exists.
//
// A name with no room for the label loses its end to the cut and takes a checksum
// of the whole name in its place, so two long names that differ only there keep
// two interim names.
func Interim(name string) string {
	const label = "__ptah_old"
	if len(name)+len(label) <= maxIdentifierBytes {
		return name + label
	}
	checksum := fmt.Sprintf("_%08x", crc32.ChecksumIEEE([]byte(name)))
	return clip(name, maxIdentifierBytes-len(checksum)-len(label)) + checksum + label
}

// Unique answers the name PostgreSQL gives an unnamed UNIQUE constraint on
// table: `<table>_<column names>_key`, fitted and numbered as [Constraint]
// does.
//
// The names are those of every column of the index the constraint builds, the
// key columns and then the INCLUDE columns, as ChooseIndexColumnNames gives
// them: a name an earlier column of the list already took is numbered.
// Measured on PostgreSQL 18.6:
//
//	UNIQUE (x) INCLUDE (y) on i1            i1_x_y_key
//	UNIQUE (x, y) INCLUDE (z, x) on i3      i3_x_y_z_x1_key
//	UNIQUE (x) INCLUDE (x) on i4            i4_x_x1_key
//	UNIQUE (x) INCLUDE ("Y") on i10         i10_x_Y_key
func Unique(table string, columns, include []string, taken func(string) bool) string {
	return Constraint(table, indexColumnNames(slices.Concat(columns, include)), "key", taken)
}

// Index answers the name PostgreSQL gives an index CREATE INDEX leaves
// unnamed on table: `<table>_<column names>_idx`, the column names as
// [Unique] takes them, fitted and numbered as [Constraint] does. Measured on
// PostgreSQL 17 against the community Atlas binary v1.4.1, which reports the
// name the server gave: `CREATE UNIQUE INDEX ON t (d)` names the index
// t_d_idx.
func Index(table string, columns []string, taken func(string) bool) string {
	return Constraint(table, indexColumnNames(columns), "idx", taken)
}

// PrimaryKey answers the name PostgreSQL gives an unnamed primary key on
// table: `<table>_pkey`, fitted and numbered as [Constraint] does. Measured on
// PostgreSQL 18.6, `id int PRIMARY KEY, x int, CONSTRAINT k6_pkey CHECK (x >
// 0)` on k6 names the key k6_pkey1, because the server adds a table's CHECK
// constraints before it builds the key's index.
func PrimaryKey(table string, taken func(string) bool) string {
	return Constraint(table, nil, "pkey", taken)
}

// ColumnKey answers the name PostgreSQL gives a column-level UNIQUE on table
// when the name is free: `<table>_<column>_key`, as [Constraint] derives it.
// The table is the bare relation name, without its schema.
func ColumnKey(table, column string) string {
	return Constraint(table, []string{column}, "key", nil)
}

// NotNull answers the name PostgreSQL 18 gives a NOT NULL nobody named on column
// of table when the name is free: `<table>_<column>_not_null`, fitted into 63
// bytes as [Object] fits it. The table is the bare relation name, without its
// schema.
func NotNull(table, column string) string {
	return Object(table, column, "not_null")
}

// Sequence answers the name PostgreSQL gives the sequence it creates for a
// serial or an identity column of table: `<table>_<column>_seq`, fitted into 63
// bytes as [Object] fits it. The table is the bare relation name, without its
// schema.
//
// The server numbers the name, `<table>_<column>_seq1` and on, when a relation
// of the schema already holds it. That is not repeated here, for the reason
// [Object] gives. Measured on PostgreSQL 18.6:
//
//	"MixedCase" ("Id" serial)                  MixedCase_Id_seq
//	61-byte table, 53-byte bigserial column    a_table_name_that_is_quite_lo_a_column_name_that_is_also_ra_seq
//	the same table, identity column b          a_table_name_that_is_quite_long_for_testing_purposes_only_b_seq
//	"ünï", a 51-byte column                    ünï_ñameß×23_seq, 61 bytes, uncut
//	"tä", a 59-byte column of ß×29 then a      tä_ß×27_seq, 62 bytes: the cut falls inside a ß
func Sequence(table, column string) string {
	return Object(table, column, "seq")
}

// nextvalCall is a default that is nothing but a call of nextval on a sequence
// named in a string literal: nextval('shared_seq'), or as a PostgreSQL-family
// catalog prints it, nextval('shared_seq'::regclass).
var nextvalCall = regexp.MustCompile(`(?i)^\s*nextval\(\s*'((?:[^']|'')+)'(?:::regclass)?\s*\)\s*$`)

// NextvalSequence answers the sequence name a default that is nothing but a
// nextval call spells in its string literal, the literal's doubled quotes
// undoubled, and whether expression is such a default. The name is spelled
// as the default's author or the catalog wrote it: qualified or not, quoted
// where a part needs it. Which sequence it reaches depends on the search_path
// of the session that evaluates it.
func NextvalSequence(expression string) (string, bool) {
	match := nextvalCall.FindStringSubmatch(expression)
	if match == nil {
		return "", false
	}
	return strings.ReplaceAll(match[1], "''", "'"), true
}

// ColumnSequence answers the name of the sequence PostgreSQL creates for
// column of table. An identity column can name its sequence explicitly.
// The sequence belongs to the table's schema, so the result is its bare
// name. Serial and unnamed identity columns use [Sequence]. A column with
// an ordinary nextval default creates no sequence.
//
// The type spellings are the ones the PostgreSQL renderer writes as a serial
// type: the three serial names, their numbered aliases, and the AUTO_INCREMENT
// spellings it maps to SERIAL and BIGSERIAL.
func ColumnSequence(table, column, columnType, identityGeneration, identityOptions string) (string, bool) {
	if strings.TrimSpace(identityGeneration) == "" {
		switch strings.ToUpper(strings.TrimSpace(columnType)) {
		case "SMALLSERIAL", "SERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8",
			"AUTO_INCREMENT", "BIGINT AUTO_INCREMENT":
		default:
			return "", false
		}
	} else if written, _, named := SplitIdentitySequence(identityOptions); named {
		tokens := significantTokens(written)
		if len(tokens) == 0 {
			return "", false
		}
		return tokens.nameAt(len(tokens) - 1)
	}
	return Sequence(table, column), true
}

// Multirange answers the name PostgreSQL gives the multirange type of the range
// type called name where its creation states none. The first "range" in the
// name becomes "multirange", and a name without one gets "_multirange" at its
// end. Measured on PostgreSQL 16.16: fr gets fr_multirange, and span_range gets
// span_multirange.
func Multirange(name string) string {
	const label = "multirange"
	if before, after, found := strings.Cut(name, "range"); found {
		return clip(before+label+after, maxIdentifierBytes)
	}
	return clip(name, maxIdentifierBytes-len(label)-1) + "_" + label
}

// clip returns the longest prefix of value that is at most maxBytes long and
// ends on a character boundary, as pg_mbcliplen does for UTF-8.
func clip(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(value[end]) {
		end--
	}
	return value[:end]
}
