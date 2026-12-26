package clickhousereplay

import (
	"cmp"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// validateClickHouseReplayStatement refuses a statement whose effects cannot be
// confined to the dev database scope names.
//
// Under [replay.Scope.TrustedSQL] it lifts the refusals whose only
// reason is that the effect reaches past the dev database: a statement the
// guard does not know ([refuseUnknownStatement]); a SQL function, which
// ClickHouse keeps for the whole server; a database, user or role
// created or dropped, a row policy and a named collection; GRANT and REVOKE; ON
// CLUSTER, which runs the statement on other nodes too; a write to another
// database or through a table function; a read through a table function that
// reaches outside the server ([externalTableFunction]); a read of an object of
// another database ([otherDatabaseObject]); a setting of a statement's
// SETTINGS whose value is SQL text ([readSettingAssignment]); and a table engine, a
// dictionary source, a table setting that defines a disk or names a Keeper
// path ([externalStorageSetting]), BACKUP, FREEZE, UNFREEZE, FETCH and INTO
// OUTFILE, which move data across the server's edge.
//
// It keeps every refusal that protects the run: KILL and MOVE, which act on
// the whole server ([refuseServerWork]); USE, SET ROLE and SET DEFAULT ROLE,
// which change the replay's session; a query parameter, set or used
// ([refuseQueryParameterSet], [refuseQueryParameter]), whose value the server
// fills in after the guard reads the statement; SYSTEM and a global SET, which act
// on the server, but for the STOP MERGES and START MERGES of one table in the
// dev database ([confinedClickHouseMergeControl]); ALTER of a database, user or role, a quota and a settings
// profile, which can change the database or the limits and settings the run's
// own user runs with; a workload and a resource, which schedule the server;
// ATTACH, DETACH, UNDROP and RESTORE, which move tables in and out of what the
// realm cleanup sees; a TEMP object; PARALLEL WITH, whose statements run at
// once and are read here as one; and a SET of the dialect setting to another
// language ([foreignDialectSetting]), after which the guard would read the
// session's statements as SQL they are not; and a SET of a setting whose value
// is SQL text, a map, or a limit on what later reads return
// ([readSettingAssignment]), after which the session's reads, the guard's
// included, return what the setting lets through.
//
// A table of a Replicated MergeTree engine is accepted where placement proves
// that its Keeper replica path is new; see the note in keeper.go.
func validateClickHouseReplayStatement(tokens []lexer.Token, scope replay.Scope, placement keeperPlacement) error {
	if len(tokens) == 0 {
		return nil
	}
	if containsClickHouseKeywordSequence(tokens, "PARALLEL", "WITH") {
		return replay.Refuse(platform.ClickHouse, "PARALLEL WITH")
	}
	if err := refuseForeignDialect(tokens); err != nil {
		return err
	}
	if err := refuseReadSetting(tokens, scope); err != nil {
		return err
	}
	if err := refuseQueryParameterSet(tokens); err != nil {
		return err
	}
	if err := refuseQueryParameter(tokens); err != nil {
		return err
	}
	if err := refuseByStatementWords(tokens, scope); err != nil {
		return err
	}
	if source := unsafeClickHouseDictionarySource(tokens); source != "" && !scope.TrustedSQL {
		return replay.Refuse(platform.ClickHouse, source+" dictionary source")
	}
	if !scope.TrustedSQL {
		if err := refuseExternalStorageSetting(tokens); err != nil {
			return err
		}
	}
	if err := refuseUnconfinedClickHouseEngine(tokens, scope, placement); err != nil {
		return err
	}
	if !scope.TrustedSQL {
		if err := refuseExternalTableFunction(tokens); err != nil {
			return err
		}
	}
	if err := validateClickHouseReplayStatementBase(tokens, scope); err != nil {
		return err
	}
	if scope.TrustedSQL {
		return nil
	}
	if err := refuseSettingsAfterRowsStart(tokens); err != nil {
		return err
	}
	if err := validateClickHouseInsertTarget(scope.Database, tokens); err != nil {
		return err
	}
	if err := validateClickHouseSecondaryTargets(scope.Database, tokens); err != nil {
		return err
	}
	return refuseOtherDatabaseObject(tokens, scope.Database)
}

// refuseByStatementWords refuses a statement by the words it begins with:
// KILL and MOVE on every run, a statement the guard does not know on a run that
// does not trust its SQL, and what [rejectClickHouseGlobalMutation] lists.
func refuseByStatementWords(tokens []lexer.Token, scope replay.Scope) error {
	if err := refuseServerWork(tokens); err != nil {
		return err
	}
	if !scope.TrustedSQL {
		if err := refuseUnknownStatement(tokens); err != nil {
			return err
		}
	}
	return rejectClickHouseGlobalMutation(tokens, scope)
}

// refuseUnconfinedClickHouseEngine refuses a statement that creates a table or
// a view, CREATE or REPLACE, when one of its engine clauses gives a table
// storage that reaches past the dev database: every clause is read, a window
// view's INNER ENGINE and its ENGINE alike. A table, or a materialized view
// without TO, that names no engine takes the server's default, which the guard
// cannot read, and is refused. A run that trusts its SQL refuses none of
// these. A Replicated engine on a server without Keeper is refused after
// them, on every run; see [refuseReplicatedWithoutKeeper]. What the statement
// says is reported before what the server lacks, so a statement that names a
// production replica path is refused for that path on any server.
func refuseUnconfinedClickHouseEngine(tokens []lexer.Token, scope replay.Scope, placement keeperPlacement) error {
	object, ok := readCreatedObject(tokens)
	if !ok {
		return nil
	}
	engines := topLevelEngineNameIndexes(tokens, object.afterName)
	if !scope.TrustedSQL {
		if err := refuseUnconfinedEngines(tokens, object, engines, placement); err != nil {
			return err
		}
	}
	return refuseReplicatedWithoutKeeper(tokens, engines, placement)
}

// refuseUnconfinedEngines refuses the engine clauses of object, at engines,
// whose storage reaches past the dev database, and an object that names no
// engine where the server's default would decide it.
func refuseUnconfinedEngines(tokens []lexer.Token, object createdObject, engines []int, placement keeperPlacement) error {
	if len(engines) == 0 {
		if object.kind == "TABLE" || object.kind == "MATERIALIZED" && !viewNamesTarget(tokens, object.afterName) {
			return replay.Refuse(platform.ClickHouse, "implicit/default table engine")
		}
		return nil
	}
	for _, engineIndex := range engines {
		engine := replay.NormalizedIdentifier(tokens[engineIndex])
		if isReplicatedClickHouseEngine(engine) {
			if err := refuseUnconfinedReplicatedTable(object.replicatedTable(tokens, engineIndex), placement); err != nil {
				return err
			}
			continue
		}
		if engine == "" {
			engine = tokens[engineIndex].Value
		}
		if embeddedRocksDBDirectory(tokens, engineIndex) {
			return &replay.Refusal{
				Dialect:   platform.ClickHouse,
				Operation: "EmbeddedRocksDB directory",
				Reason: "the table keeps its data in the directory the second argument names, which another " +
					"table may name too and which the cleanup does not remove",
				Remedy: "leave the directory out, EmbeddedRocksDB or EmbeddedRocksDB(ttl), so the table keeps " +
					"its data under its own path",
			}
		}
		if !isConfinedClickHouseEngine(engine) {
			return replay.Refuse(platform.ClickHouse, engine+" table engine")
		}
	}
	return nil
}

// viewNamesTarget reports the TO clause in the head of a materialized view
// whose name ends at index: the table the view writes to, which leaves it no
// table of its own. The server reads the clause after the name, its UUID, ON
// CLUSTER and the REFRESH clause, and nowhere else; anywhere else the word to
// is a name, as in DEPENDS ON to, DEFINER = to, a column or an alias of the
// query. TO INNER UUID is not that clause: it names the UUID of the table the
// view makes for itself, which still takes an engine.
func viewNamesTarget(tokens []lexer.Token, index int) bool {
	if keywordAt(tokens, index, "UUID") {
		index += 2
	}
	if clickHouseKeywordSequenceAt(tokens, index, "ON", "CLUSTER") {
		index += 3
	}
	if keywordAt(tokens, index, "REFRESH") {
		index = refreshClauseEnd(tokens, index+1)
	}
	return keywordAt(tokens, index, "TO") && !clickHouseKeywordSequenceAt(tokens, index+1, "INNER", "UUID")
}

// refreshClauseEnd returns the index after the REFRESH clause that goes on at
// index: EVERY or AFTER with its intervals, OFFSET, RANDOMIZE FOR, DEPENDS ON
// with its views, which may be called anything, SETTINGS and APPEND.
func refreshClauseEnd(tokens []lexer.Token, index int) int {
	for index < len(tokens) {
		switch {
		case clickHouseKeywordSequenceAt(tokens, index, "DEPENDS", "ON"):
			index = dependencyListEnd(tokens, index+2)
		case keywordAt(tokens, index, "SETTINGS"):
			_, index = settingAssignments(tokens, index+1)
		case keywordAt(tokens, index, "EVERY"), keywordAt(tokens, index, "AFTER"), keywordAt(tokens, index, "OFFSET"),
			keywordAt(tokens, index, "RANDOMIZE"), keywordAt(tokens, index, "FOR"), keywordAt(tokens, index, "APPEND"),
			tokens[index].MatchOperatorValue("+"):
			index++
		case beginsNumber(tokens[index]):
			// An interval is a number and its unit.
			index = afterNumber(tokens, index) + 1
		default:
			return index
		}
	}
	return index
}

// beginsNumber reports a token that begins with a digit, as a number does.
func beginsNumber(token lexer.Token) bool {
	return token.Type == lexer.TokenIdentifier && token.Value != "" && token.Value[0] >= '0' && token.Value[0] <= '9'
}

// dependencyListEnd returns the index after the comma-separated views of a
// DEPENDS ON that begin at index, each with its UUID or without.
func dependencyListEnd(tokens []lexer.Token, index int) int {
	for {
		_, index = replay.QualifiedIdentifierAt(tokens, index)
		if keywordAt(tokens, index, "UUID") {
			index += 2
		}
		if index >= len(tokens) || !tokens[index].MatchOperatorValue(",") {
			return index
		}
		index++
	}
}

// unsafeClickHouseDictionarySource returns the kind of the source of a
// dictionary that CREATE or REPLACE DICTIONARY, or another DDL statement,
// names, or "" when the statement gives no source but NULL.
func unsafeClickHouseDictionarySource(tokens []lexer.Token) string {
	if !replay.IsDDLAction(tokens) && !clickHouseKeywordSequenceAt(tokens, 0, "REPLACE") {
		return ""
	}
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound ||
		replay.NormalizedIdentifier(tokens[kindIndex]) != "DICTIONARY" {
		return ""
	}
	_, afterName := replay.QualifiedIdentifierAt(tokens, replay.ObjectNameIndex(tokens, kindIndex))
	return clickHouseDictionarySource(tokens, afterName)
}

// clickHouseDictionarySource returns the kind of the first SOURCE(...) clause
// from start that is not NULL, or "" when there is none. Only a SOURCE that a
// parenthesis follows begins the clause: a key column called source stands
// outside every parenthesis in PRIMARY KEY source, id.
func clickHouseDictionarySource(tokens []lexer.Token, start int) string {
	depth := 0
	for index := max(start, 0); index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue("("):
			depth++
		case tokens[index].MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && replay.NormalizedIdentifier(tokens[index]) == "SOURCE" &&
			index+1 < len(tokens) && tokens[index+1].MatchOperatorValue("("):
			if kind := replay.NormalizedIdentifier(replay.TokenAt(tokens, index+2)); kind != "NULL" {
				return cmp.Or(kind, "unreadable")
			}
		}
	}
	return ""
}

func isClickHouseTableLikeKind(kind string) bool {
	switch kind {
	case "LIVE", "MATERIALIZED", "TABLE", "WINDOW":
		return true
	default:
		return false
	}
}

// Only engines whose data is owned by the disposable local table are allowed.
// Unknown engines fail closed because their storage and replication scope is
// not structurally provable from the statement.
func isConfinedClickHouseEngine(engine string) bool {
	switch engine {
	case "AGGREGATINGMERGETREE", "COLLAPSINGMERGETREE", "EMBEDDEDROCKSDB",
		"GENERATERANDOM", "GRAPHITEMERGETREE", "JOIN", "LOG", "MEMORY", "MERGE",
		"MERGETREE", "NULL", "REPLACINGMERGETREE", "SET", "STRIPELOG",
		"SUMMINGMERGETREE", "TINYLOG",
		"VERSIONEDCOLLAPSINGMERGETREE":
		return true
	default:
		return false
	}
}

// identityChangeRefusal refuses EXECUTE AS, on every run. On 26.11 it runs
// the statements after it, or the statement it holds, as another user, under
// that user's settings profile, which the guard read the session's settings
// without ([refuseChangedSettings]). Measured on 26.11: a user whose profile
// sets read_overflow_mode to break, impersonated under max_rows_to_read = 5,
// stores 65409 of the 1000000 rows of an INSERT ... SELECT from numbers()
// with success, in both forms. From a MergeTree table of 1000000 rows it
// stores a count that varies by run, as the reads of the parts end: 983040,
// 754240 and 754240 in three runs. 24.10 does not parse EXECUTE (code 62), and neither line parses an
// EXECUTE of anything but AS, nor a SET of user or a CREATE TEMPORARY USER.
func identityChangeRefusal() error {
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: "EXECUTE AS",
		Reason: "it runs the statements after it, or the statement it holds, as another user under that user's " +
			"settings profile, which the guard did not read when it checked the dev session's settings",
		Remedy: "leave the user change out of the migration, and connect as the user the history needs",
	}
}

// rejectClickHouseGlobalMutation refuses a statement by its first words. Under
// [replay.Scope.TrustedSQL], GRANT, REVOKE, BACKUP, a table snapshot, a FETCH
// and a database-wide TRUNCATE are not refused; see
// [validateClickHouseReplayStatement].
func rejectClickHouseGlobalMutation(tokens []lexer.Token, scope replay.Scope) error {
	first := replay.NormalizedIdentifier(tokens[0])
	switch first {
	case "GRANT", "REVOKE":
		if !scope.TrustedSQL {
			return replay.Refuse(platform.ClickHouse, first+" RBAC change")
		}
	case "BACKUP":
		if !scope.TrustedSQL {
			return replay.Refuse(platform.ClickHouse, first)
		}
	case "ATTACH", "DETACH", "UNDROP", "RESTORE":
		return replay.Refuse(platform.ClickHouse, first)
	case "ALTER":
		if clickHouseAlterTableAction(tokens, "FREEZE", "UNFREEZE") && !scope.TrustedSQL {
			return replay.Refuse(platform.ClickHouse, "persistent table snapshot")
		}
		if clickHouseAlterTableAction(tokens, "FETCH") && !scope.TrustedSQL {
			return fetchRefusal()
		}
	case "SET":
		if clickHouseKeywordSequenceAt(tokens, 1, "ROLE") ||
			clickHouseKeywordSequenceAt(tokens, 1, "DEFAULT", "ROLE") {
			return replay.Refuse(platform.ClickHouse, "role change")
		}
	case "EXECUTE":
		return identityChangeRefusal()
	case "TRUNCATE":
		if !scope.TrustedSQL && (clickHouseKeywordSequenceAt(tokens, 1, "DATABASE") ||
			clickHouseKeywordSequenceAt(tokens, 1, "ALL") ||
			clickHouseKeywordSequenceAt(tokens, 1, "TABLES")) {
			return replay.Refuse(platform.ClickHouse, "database-wide TRUNCATE")
		}
	}
	return nil
}

// fetchRefusal refuses an ALTER TABLE ... FETCH PARTITION or FETCH PART. The
// action reads the replicated table at the Keeper path FROM names and copies
// its parts from that table's replicas into the altered table's detached
// parts. Measured on 26.11 with Keeper, a FETCH PARTITION from a table of
// another database into a replicated table left the source's Keeper nodes,
// its log and its rows as they were and put the source's part in the target's
// detached parts; a plain MergeTree table refuses the action (code 48). The
// statement chooses the path, the class of path the replay confines for
// CREATE, and the replay has nothing to confine it to: a fetch from a table of
// the dev database copies nothing a migration needs.
func fetchRefusal() error {
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: "ALTER TABLE ... FETCH",
		Reason: "it reads the Keeper path it names, the path of a replicated table outside the dev " +
			"database, and copies that table's parts from its replicas into the dev table",
		Remedy: "write the rows the dev table needs with INSERT, or fetch outside the migrations",
	}
}

// clickHouseAlterTableAction reports an ALTER TABLE statement with an action
// that begins with one of words; see [clickHouseAlterActionStarts].
func clickHouseAlterTableAction(tokens []lexer.Token, words ...string) bool {
	for _, start := range clickHouseAlterActionStarts(tokens) {
		for _, word := range words {
			if clickHouseKeywordSequenceAt(tokens, start, word) {
				return true
			}
		}
	}
	return false
}

// clickHouseAlterActionStarts returns the index of the first word of each
// action of an ALTER TABLE statement. Measured on 26.11 and 24.10, the
// actions are separated by commas and are either all bare or all in
// parentheses, one action to a pair: `(DROP COLUMN a), (FETCH PART ...)`. Both
// lines take the parenthesized form, and 26.11's formatQuery prints every
// action in it. An UPDATE runs to its WHERE before a comma separates it from
// the next action, since its assignments are separated by commas too: `UPDATE
// a = 1, fetch = 2 WHERE 1` is one action, and `UPDATE a = 1 WHERE 1, FREEZE`
// two.
//
// A comma that the server reads inside an action, between two TTL elements or
// two tables of MODIFY QUERY, is read here as the start of another action.
// That reads more actions than the server does, never fewer, so a refused word
// there refuses a statement the server would have read as a column or a table.
func clickHouseAlterActionStarts(tokens []lexer.Token) []int {
	if !clickHouseKeywordSequenceAt(tokens, 0, "ALTER", "TABLE") {
		return nil
	}
	_, index := replay.QualifiedIdentifierAt(tokens, 2)
	if clickHouseKeywordSequenceAt(tokens, index, "ON", "CLUSTER") {
		_, index = replay.QualifiedIdentifierAt(tokens, index+2)
	}
	var starts []int
	for index < len(tokens) {
		if tokens[index].MatchOperatorValue("(") {
			starts = append(starts, index+1)
			index = closingGroup(tokens, index) + 1
		} else {
			starts = append(starts, index)
			index = bareAlterActionEnd(tokens, index)
		}
		if index >= len(tokens) || !tokens[index].MatchOperatorValue(",") {
			return starts
		}
		index++
	}
	return starts
}

// bareAlterActionEnd returns the index of the comma that ends the bare action
// beginning at start, or len(tokens) when none does: the first comma outside
// brackets, after the WHERE of an UPDATE.
func bareAlterActionEnd(tokens []lexer.Token, start int) int {
	seekWhere := clickHouseKeywordSequenceAt(tokens, start, "UPDATE")
	depth := 0
	for index := start; index < len(tokens); index++ {
		token := tokens[index]
		switch {
		case token.MatchOperatorValue("("), token.MatchOperatorValue("["), token.MatchOperatorValue("{"):
			depth++
		case token.MatchOperatorValue(")"), token.MatchOperatorValue("]"), token.MatchOperatorValue("}"):
			depth = max(depth-1, 0)
		case depth == 0 && seekWhere:
			seekWhere = !clickHouseKeywordSequenceAt(tokens, index, "WHERE")
		case depth == 0 && token.MatchOperatorValue(","):
			return index
		}
	}
	return len(tokens)
}

func validateClickHouseInsertTarget(database string, tokens []lexer.Token) error {
	insertIndex := clickHouseInsertIndex(tokens)
	if insertIndex == replay.MutationTargetNotFound {
		return nil
	}
	intoIndex := findClickHouseKeyword(tokens, "INTO", insertIndex+1)
	if intoIndex == replay.MutationTargetNotFound {
		return nil
	}

	targetIndex := intoIndex + 1
	if clickHouseKeywordSequenceAt(tokens, targetIndex, "TABLE") {
		targetIndex++
	}
	if clickHouseKeywordSequenceAt(tokens, targetIndex, "FUNCTION") {
		return replay.Refuse(platform.ClickHouse, "table-function write")
	}
	target, _ := replay.QualifiedIdentifierAt(tokens, targetIndex)
	return rejectClickHouseCrossDatabaseTarget(database, target)
}

// clickHouseInsertIndex is the index of the INSERT of tokens: the first word,
// or the top-level INSERT INTO after WITH or EXPLAIN. A WITH alias may be
// called insert, so the INSERT the statement runs is the one INTO follows.
// EXPLAIN PIPELINE builds the pipeline of the write, its sink included:
// measured on 26.11 and 24.10, EXPLAIN PIPELINE INSERT INTO FUNCTION
// remote(...) dials the address. So the target behind EXPLAIN is read as the
// target of the write.
func clickHouseInsertIndex(tokens []lexer.Token) int {
	if clickHouseKeywordSequenceAt(tokens, 0, "INSERT") {
		return 0
	}
	if !clickHouseKeywordSequenceAt(tokens, 0, "WITH") && !clickHouseKeywordSequenceAt(tokens, 0, "EXPLAIN") {
		return replay.MutationTargetNotFound
	}
	index := findTopLevelClickHouseKeyword(tokens, "INSERT", 1)
	for index != replay.MutationTargetNotFound && !keywordAt(tokens, index+1, "INTO") {
		index = findTopLevelClickHouseKeyword(tokens, "INSERT", index+1)
	}
	return index
}

func validateClickHouseSecondaryTargets(database string, tokens []lexer.Token) error {
	switch replay.NormalizedIdentifier(tokens[0]) {
	case "RENAME", "EXCHANGE":
		return validateClickHouseMovedTargets(database, tokens)
	case "ALTER":
		return validateClickHouseMovePartitionTarget(database, tokens)
	case "CREATE":
		return validateClickHouseViewTarget(database, tokens)
	default:
		return nil
	}
}

// validateClickHouseMovedTargets refuses a RENAME or EXCHANGE that moves a
// table of another database, or into one, or whose names the guard cannot
// read.
func validateClickHouseMovedTargets(database string, tokens []lexer.Token) error {
	targets, readable := clickHouseTargets(tokens)
	if !readable {
		return unreadTargetRefusal(replay.NormalizedIdentifier(tokens[0]))
	}
	for _, target := range targets {
		if err := rejectClickHouseCrossDatabaseTarget(database, target); err != nil {
			return err
		}
	}
	return nil
}

func validateClickHouseMovePartitionTarget(database string, tokens []lexer.Token) error {
	for index := 1; index+2 < len(tokens); index++ {
		if !clickHouseKeywordSequenceAt(tokens, index, "TO", "TABLE") {
			continue
		}
		target, _ := replay.QualifiedIdentifierAt(tokens, index+2)
		if err := rejectClickHouseCrossDatabaseTarget(database, target); err != nil {
			return err
		}
	}
	return nil
}

// validateClickHouseViewTarget refuses a view whose TO names a table of
// another database. Every TO outside parentheses before the query is read,
// since a view that a refresh clause depends on may be called to or as:
// measured on 26.12, `REFRESH EVERY 1 YEAR DEPENDS ON to APPEND TO other.t`
// writes into other.t.
func validateClickHouseViewTarget(database string, tokens []lexer.Token) error {
	kindIndex := replay.StatementObjectKindIndex(tokens)
	if kindIndex == replay.MutationTargetNotFound ||
		!isClickHouseTargetViewKind(replay.NormalizedIdentifier(tokens[kindIndex])) {
		return nil
	}

	nameIndex := replay.ObjectNameIndex(tokens, kindIndex)
	_, searchStart := replay.QualifiedIdentifierAt(tokens, nameIndex)
	enclosing := enclosingGroups(tokens)
	// The query may begin with WITH or FROM, and its names are not targets.
	query := sourceQueryStart(tokens, enclosing, searchStart)
	for index := searchStart; index < query; index++ {
		if enclosing[index] != -1 || !clickHouseKeywordSequenceAt(tokens, index, "TO") {
			continue
		}
		target, _ := replay.QualifiedIdentifierAt(tokens, index+1)
		if err := rejectClickHouseCrossDatabaseTarget(database, target); err != nil {
			return err
		}
	}
	return nil
}

func isClickHouseTargetViewKind(kind string) bool {
	switch kind {
	case "LIVE", "MATERIALIZED", "WINDOW":
		return true
	default:
		return false
	}
}

func rejectClickHouseCrossDatabaseTarget(database string, target []string) error {
	if len(target) < 2 {
		return nil
	}
	if strings.TrimSpace(database) == "" {
		return replay.Refuse(platform.ClickHouse, "qualified target without a configured database")
	}
	if target[0] == database {
		return nil
	}
	return replay.Refuse(
		platform.ClickHouse,
		fmt.Sprintf("cross-database target %q", strings.Join(target, ".")),
	)
}

func containsClickHouseKeywordSequence(tokens []lexer.Token, values ...string) bool {
	for index := range tokens {
		if clickHouseKeywordSequenceAt(tokens, index, values...) {
			return true
		}
	}
	return false
}

// clickHouseKeywordSequenceAt reports whether the tokens from index on are
// the keywords values, in order. A keyword is a bare word: ClickHouse reads
// `select`, "ENGINE" and “ENGINE” as names, so ORDER BY `select` orders by a
// column and the clauses after it are still the statement's.
func clickHouseKeywordSequenceAt(tokens []lexer.Token, index int, values ...string) bool {
	if index < 0 || index+len(values) > len(tokens) {
		return false
	}
	for offset, value := range values {
		token := tokens[index+offset]
		if token.Type != lexer.TokenIdentifier || strings.HasPrefix(token.Value, "`") ||
			strings.HasPrefix(token.Value, `"`) || strings.HasPrefix(token.Value, "\u201c") ||
			replay.NormalizedIdentifier(token) != value {
			return false
		}
	}
	return true
}

func findClickHouseKeyword(tokens []lexer.Token, value string, start int) int {
	for index := max(start, 0); index < len(tokens); index++ {
		if clickHouseKeywordSequenceAt(tokens, index, value) {
			return index
		}
	}
	return replay.MutationTargetNotFound
}

func findTopLevelClickHouseKeyword(tokens []lexer.Token, value string, start int) int {
	depth := 0
	for index := max(start, 0); index < len(tokens); index++ {
		if tokens[index].MatchOperatorValue("(") {
			depth++
			continue
		}
		if tokens[index].MatchOperatorValue(")") {
			depth = max(depth-1, 0)
			continue
		}
		if depth == 0 && clickHouseKeywordSequenceAt(tokens, index, value) {
			return index
		}
	}
	return replay.MutationTargetNotFound
}
