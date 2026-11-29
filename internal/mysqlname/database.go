package mysqlname

// foldsNames is true on a server that folds database and table names, which
// holds no two databases that differ in case: lower_case_table_names 1 stores
// names in lower case, and 2 stores them as written and looks them up in lower
// case.
const foldsNames = "@@lower_case_table_names <> 0"

// FoldsNamesQuery is the statement that reads whether the server folds
// database names, as 1 or 0. It reads the setting [SameDatabase] tests, so a
// connection that records the answer and the predicate a reader sends cannot
// disagree about the server.
const FoldsNamesQuery = "SELECT " + foldsNames

// Names is the rule a server compares database and table names by:
// without regard to case on a server that folds names, and as bytes on one
// that keeps names apart by case. lower_case_table_names governs both. The
// zero value compares as bytes.
//
// It is the rule [SameDatabase] states, for a name the server is not asked
// about. SameDatabase compares the rows of a catalog on the server; this
// compares a name a schema file wrote with a name the read found, which is what
// a comparison holds once the read is done. Without it, on a server started
// with lower_case_table_names=1, `REVOKE SELECT ON FA.items` or `REVOKE SELECT
// ON Items` against a connection to fa names a table no grant the read found
// is on, and the role keeps SELECT. Measured on MySQL 26.10.0 and MariaDB
// 12.3.3.
//
// The fold lower-cases both names as the server lower-cases a name it stores
// or looks up ([Lowered]). Neither [strings.ToLower] nor [strings.EqualFold]
// is that rule: the first also joins ẞ and ß, and the second s and ſ, and
// measured on MySQL 8.4.13 and 26.10.0 and on MariaDB 11.8.9 and 12.3.3, all
// with lower_case_table_names=1, the server holds the databases of each pair
// apart.
type Names struct {
	folds bool
}

// NamesOf is the rule of a server whose folding [FoldsNamesQuery] answered:
// folds is true where the server folds names.
func NamesOf(folds bool) Names {
	return Names{folds: folds}
}

// Same reports whether left and right name the same database, or the same
// table of one database, under the rule.
func (n Names) Same(left, right string) bool {
	return left == right || n.folds && Lowered(left) == Lowered(right)
}

// Binds is how many times [SameDatabase] and [ContainsName] repeat each
// operand, and so how many times a bind in either is bound.
const Binds = 3

// BindList is the bind list of a query whose every bind is name, for the
// given number of [SameDatabase] or [ContainsName] predicates that each take
// name as their one bind: name, [Binds] times for each predicate. A query
// that binds anything else appends it after.
func BindList(name string, predicates int) []any {
	binds := make([]any, 0, Binds*predicates)
	for range Binds * predicates {
		binds = append(binds, name)
	}
	return binds
}

// SameDatabase is a SQL predicate that left and right name the same database,
// where each is a column or a SQL expression; a bind in either is bound
// [Binds] times, as the predicate repeats both.
//
// A server started with lower_case_table_names=0 keeps r_t and R_T apart, and
// some information_schema views compare a database name without case. Measured
// with both databases present, `= 'r_t'` matches the rows of R_T as well in
// SCHEMA_PRIVILEGES, TABLE_PRIVILEGES and COLUMN_PRIVILEGES on MySQL 8.4.13
// and 26.10.0, and in those three, TRIGGERS and EVENTS on MariaDB 11.8.9 and
// 12.3.3. TABLES, COLUMNS, SCHEMATA, ROUTINES, STATISTICS, KEY_COLUMN_USAGE,
// TABLE_CONSTRAINTS, REFERENTIAL_CONSTRAINTS and VIEWS compare exactly on all
// four. Without the byte comparison a read of r_t describes the triggers,
// events and grants of R_T as its own, and a plan built on it revokes a grant
// on R_T.
//
// The plain equality stays first, so a server can still look the database up
// by it; the byte comparison after it keeps the rows of that one database. A
// server that folds names compares the names it lowers ([Lowered]) as bytes,
// and must lower them: measured on MariaDB 11.8.9 and 12.3.3 with
// lower_case_table_names=2, DATABASE() answers R_LC for a session that
// selected R_LC while the privilege views spell it r_lc, so a byte comparison
// of the names as written would find no grant at all. It must compare the
// lowered names as bytes too: those views compare under utf8mb3_general_ci,
// which ignores accents, and the server holds áb_c apart from ab_c and
// reaches neither through the other. Measured on MySQL 8.4.13 and MariaDB
// 12.3.3 with lower_case_table_names=1, `= 'ab_c'` in SCHEMA_PRIVILEGES
// matches a grant on áb_c, and a member of the role holding it is refused on
// ab_c. A server lowers a name it stores as LOWER under utf8mb3_general_ci
// lowers it ([Lowered] says where that was measured).
//
// [Names] is the same rule in Go, for a name a schema file wrote.
func SameDatabase(left, right string) string {
	return "(" + left + " = " + right +
		" AND IF(" + foldsNames + ", " + loweredBytes(left) + " = " + loweredBytes(right) +
		", CONVERT(" + left + " USING utf8mb4) COLLATE utf8mb4_bin = CONVERT(" + right + " USING utf8mb4)))"
}

// loweredBytes is the SQL expression of a name as a server that folds names
// stores it, compared as bytes.
func loweredBytes(name string) string {
	return "CAST(LOWER(CONVERT(" + name + " USING utf8mb3) COLLATE utf8mb3_general_ci) AS BINARY)"
}

// ContainsName is a SQL predicate that the text holds name, where each is a
// column or a SQL expression; a bind in either is bound [Binds] times, as the
// predicate repeats both. It compares the way [SameDatabase] does: as the
// text's collation does, and then as bytes, lowered on a server that folds
// names.
//
// MariaDB writes every table reference in VIEWS.VIEW_DEFINITION qualified and
// quoted, as `R_T`.`items`, and the column compares without case. Measured on
// MariaDB 11.8.9 and 12.3.3 with lower_case_table_names=0, INSTR of `r_t`.
// finds the reference of a view in R_T to R_T.items, so a search for the
// views of other databases that read r_t counts it.
func ContainsName(text, name string) string {
	return "(INSTR(" + text + ", " + name + ") > 0" +
		" AND IF(" + foldsNames + ", INSTR(" + loweredBytes(text) + ", " + loweredBytes(name) + ") > 0" +
		", INSTR(CONVERT(" + text + " USING utf8mb4) COLLATE utf8mb4_bin, CONVERT(" +
		name + " USING utf8mb4) COLLATE utf8mb4_bin) > 0))"
}
