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
// one a later release adds, is refused where a table expression begins
// ([tablePositions]); elsewhere a name followed by ( is a function call the
// guard reads as an ordinary one. Refusing every unlisted call instead would
// need the server's list of scalar and aggregate functions, the combinators,
// the data types, the codecs and the index types, every one of which a
// statement writes with ( after it.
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

// A read from another server does not carry that server's overflow modes
// into the statement, so the cut rule ([refuseCutStatement]) has nothing to
// refuse in remote, remoteSecure, cluster, clusterAllReplicas or a Distributed
// table on a run that trusts its SQL. Measured on both lines over the
// server's own address: as a user whose profile sets read_overflow_mode and
// timeout_overflow_mode to break, an INSERT ... SELECT of 1000000 rows through
// each fails with code 158 under the session's max_rows_to_read = 5, and a
// remote read of 3000 rows under sleepEachRow fails with code 159 under
// max_execution_time = 1. The server that runs the statement checks the
// session's limits on what it receives, under the session's own mode, throw.
//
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
// [refuseUnconfinedClickHouseEngine] reads. TABLE puts a name in an object's
// place only where the table is the statement's own object
// ([tableNamesTheObject]): measured on 26.11 and 24.10, DESCRIBE TABLE
// url(...) and DESCRIBE TABLE remote(...) dial the address. A name after
// FUNCTION is a call too, so INSERT INTO FUNCTION behind EXPLAIN is read here
// whatever finds the INSERT: EXPLAIN PIPELINE INSERT INTO FUNCTION remote(...)
// dials on both lines.
//
// Both lines refuse a materialized view that reads FROM a table function (code
// 397), and both create one that calls it in a subquery: measured with url()
// at a closed port, every INSERT into the view's source then opens a
// connection.
//
// The rows of an INSERT are scanned too where the server evaluates them:
// measured on 26.11 and 24.10, `INSERT INTO t VALUES ((SELECT ... FROM
// url(...)))` and a row calling file(...) run the call while the rows are
// read, and so does FORMAT Values in any spelling of the format's name:
// `values` and a backticked `V\x61lues` evaluate the rows on both lines. Rows
// in any other format are data.
func externalTableFunction(tokens []lexer.Token) string {
	if end, ok := insertHeaderEnd(tokens); ok && !evaluatesRows(tokens, end) {
		tokens = tokens[:end+1]
	}
	positions := tablePositions(tokens)
	for index, token := range tokens {
		if !isNameToken(token) || index+1 >= len(tokens) || !tokens[index+1].MatchOperatorValue("(") {
			continue
		}
		if index > 0 && positions[index] != tableExpression &&
			(namesAnObject(tokens[index-1]) || namesSomethingElse(tokens, index)) {
			continue
		}
		name := tokenText(token)
		lower := strings.ToLower(name)
		if externalTableFunctions[lower] || !localTableFunctions[lower] && positions[index] == tableExpression {
			return name
		}
	}
	return ""
}

// evaluatesRows reports an INSERT whose header ends at end with VALUES or
// FORMAT Values, whose rows the server reads as expressions. The format's name
// is compared as the server reads it, decoded and in any letter case.
func evaluatesRows(tokens []lexer.Token, end int) bool {
	return keywordAt(tokens, end, "VALUES") || strings.EqualFold(tokenText(tokens[end]), "values")
}

// namesSomethingElse reports a name at index that is not a table function
// call: an index's or a projection's name, and the engine after ENGINE or
// ENGINE =, which another check reads.
func namesSomethingElse(tokens []lexer.Token, index int) bool {
	if keywordAt(tokens, index-1, "ENGINE") || keywordAt(tokens, index-1, "INDEX") ||
		keywordAt(tokens, index-1, "PROJECTION") {
		return true
	}
	return index > 1 && tokens[index-1].MatchOperatorValue("=") && keywordAt(tokens, index-2, "ENGINE")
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
