package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A table function can read through the server to a place outside it:
// `INSERT INTO t SELECT * FROM url('http://...')`, a plain view over s3(...),
// or a materialized view over remote('prod-host', ...), each runs on the dev
// server during a replay and opens a connection, reads a file the server
// process reaches, or reads another server's tables. CREATE TABLE t AS
// s3(...) gives the table the function's storage for good.
//
// localTableFunctions are the table functions of 26.11 and 24.10 that read
// only the server's own tables, the query's input or generated rows, measured
// by `SELECT name FROM system.table_functions` on both lines. Every other name
// those lists hold reaches outside the server, or does what the guard has not
// measured, and is in externalTableFunctions. A name in neither list, such as
// one a later release adds, is refused where it stands as a table, after FROM
// or JOIN; elsewhere a name followed by ( is a function call the guard reads
// as an ordinary one.
var localTableFunctions = map[string]bool{
	"sqlstandardvalues": true, "dictionary": true, "format": true, "fuzzjson": true, "fuzzquery": true,
	"generaterandom": true, "generateseries": true, "generate_series": true, "input": true, "loop": true,
	"merge": true, "mergetreeanalyzeindexes": true, "mergetreeanalyzeindexesuuid": true,
	"mergetreecodecblockcounts": true, "mergetreeindex": true, "mergetreeprojection": true,
	"mergetreetextindex": true, "null": true, "numbers": true, "numbers_mt": true, "primes": true,
	"prometheusquery": true, "prometheusqueryrange": true, "timeseriesdata": true,
	"timeseriesmetricfamilies": true, "timeseriesmetrics": true, "timeseriessamples": true,
	"timeseriesselector": true, "timeseriestags": true, "timeseriestimeranges": true, "values": true,
	"view": true, "viewexplain": true, "viewifpermitted": true, "zeros": true, "zeros_mt": true,
}

// externalTableFunctions are the other table functions of 26.11 and 24.10,
// lower-cased: object storage, file systems, other servers and databases,
// programs, and the few whose reach the guard has not measured (eval,
// obfuscate and traceView). The *Cluster forms read on every node of a
// cluster.
var externalTableFunctions = map[string]bool{
	"arrowflight": true, "azureblobstorage": true, "azureblobstoragecluster": true, "bigquery": true,
	"cluster": true, "clusterallreplicas": true, "cosn": true, "deltalake": true, "deltalakeazure": true,
	"deltalakeazurecluster": true, "deltalakecluster": true, "deltalakelocal": true, "deltalakes3": true,
	"deltalakes3cluster": true, "elasticsearch": true, "eval": true, "executable": true, "file": true,
	"filecluster": true, "filesystem": true, "gcs": true, "hdfs": true, "hdfscluster": true, "hive": true,
	"hudi": true, "hudicluster": true, "iceberg": true, "icebergazure": true, "icebergazurecluster": true,
	"icebergcluster": true, "iceberghdfs": true, "iceberghdfscluster": true, "iceberglocal": true,
	"iceberglocalcluster": true, "icebergs3": true, "icebergs3cluster": true, "jdbc": true, "mongodb": true,
	"mysql": true, "obfuscate": true, "odbc": true, "oss": true, "paimon": true, "paimonazure": true,
	"paimonazurecluster": true, "paimoncluster": true, "paimonhdfs": true, "paimonhdfscluster": true,
	"paimonlocal": true, "paimons3": true, "paimons3cluster": true, "postgresql": true, "redis": true,
	"remote": true, "remotesecure": true, "s3": true, "s3cluster": true, "sqlite": true, "traceview": true,
	"url": true, "urlcluster": true, "ytsaurus": true,
}

// externalTableFunction names the first table function call in tokens that
// reaches outside the server, or returns "" when none does. A name is read as
// the server reads it, bare, in backticks or in double quotes, with escapes
// decoded, in any letter case, and is a call where ( follows it. A name the
// token before it puts in an object's place ([namesAnObject]) is that
// object's name, so a table called url is not refused, and so is a name after
// INDEX or PROJECTION; a name after ENGINE is a table engine, which
// [refuseUnconfinedClickHouseEngine] reads; and a name after FUNCTION is the
// target of INSERT INTO FUNCTION, which [validateClickHouseInsertTarget] reads.
//
// Both lines refuse a materialized view that reads FROM a table function (code
// 397), and both create one that calls it in a subquery: measured with url()
// at a closed port, every INSERT into the view's source then opens a
// connection.
//
// The rows of an INSERT are scanned too where the server evaluates them:
// measured on 26.11 and 24.10, `INSERT INTO t VALUES ((SELECT ... FROM
// url(...)))` and a row calling file(...) run the call while the rows are
// read, and so does FORMAT Values. Rows in any other format are data.
func externalTableFunction(tokens []lexer.Token) string {
	if end, ok := insertHeaderEnd(tokens); ok && !evaluatesRows(tokens, end) {
		tokens = tokens[:end+1]
	}
	for index, token := range tokens {
		if !isNameToken(token) || index+1 >= len(tokens) || !tokens[index+1].MatchOperatorValue("(") {
			continue
		}
		if index > 0 && (namesAnObject(tokens[index-1]) || namesSomethingElse(tokens, index)) {
			continue
		}
		name := tokenText(token)
		lower := strings.ToLower(name)
		if externalTableFunctions[lower] || !localTableFunctions[lower] && index > 0 && standsAsATable(tokens[index-1]) {
			return name
		}
	}
	return ""
}

// evaluatesRows reports an INSERT whose header ends at end with VALUES or
// FORMAT Values, whose rows the server reads as expressions.
func evaluatesRows(tokens []lexer.Token, end int) bool {
	return replay.NormalizedIdentifier(tokens[end]) == "VALUES"
}

// namesSomethingElse reports a name at index that is not a table function
// call: an index's or a projection's name, the engine after ENGINE or ENGINE
// =, which another check reads, and the target after INSERT INTO FUNCTION,
// which another check reads too.
func namesSomethingElse(tokens []lexer.Token, index int) bool {
	switch replay.NormalizedIdentifier(tokens[index-1]) {
	case "ENGINE", "FUNCTION", "INDEX", "PROJECTION":
		return tokens[index-1].Type == lexer.TokenIdentifier
	}
	return index > 1 && tokens[index-1].MatchOperatorValue("=") && tokens[index-2].Type == lexer.TokenIdentifier &&
		replay.NormalizedIdentifier(tokens[index-2]) == "ENGINE"
}

// standsAsATable reports a token after which a call is a table function: FROM
// and JOIN.
func standsAsATable(token lexer.Token) bool {
	if token.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(token.Value) {
	case "FROM", "JOIN":
		return true
	default:
		return false
	}
}

// refuseExternalTableFunction refuses a statement that calls a table function
// reaching outside the server; see [externalTableFunction].
func refuseExternalTableFunction(tokens []lexer.Token) error {
	name := externalTableFunction(tokens)
	if name == "" {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: name + " table function",
		Reason: "it reads or writes through the dev server to a place outside it, a URL, an object store, a file, " +
			"a program or another server, while the history replays",
		Remedy: "read from a table of the dev database instead, or replay on a run that trusts its SQL",
	}
}
