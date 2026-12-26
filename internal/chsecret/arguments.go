package chsecret

import (
	"regexp"
	"slices"
	"strings"
)

// position returns the index of the argument that holds the secret, or -1.
type position func(arguments []argument) int

// secretArguments are the table engines and table functions that take
// credentials, in lower case, each with where its secret stands. A nil position
// is an integration that takes them in an address, a header or a named argument
// only.
var secretArguments = map[string]position{
	"mysql": at(4), "postgresql": at(4), "mongodb": at(4), "materializedpostgresql": at(4), "externaldistributed": at(5),
	"arrowflight": at(3), "bigquery": at(3), "elasticsearch": at(3), "ytsaurus": at(2), "redis": redisPassword,

	"remote": remotePassword, "remotesecure": remotePassword,

	"s3": objectKey(1), "s3queue": objectKey(1), "gcs": objectKey(1), "oss": objectKey(1), "cosn": objectKey(1),
	"deltalake": objectKey(1), "deltalakes3": objectKey(1), "hudi": objectKey(1), "iceberg": objectKey(1), "icebergs3": objectKey(1),
	"paimon": objectKey(1), "paimons3": objectKey(1),
	"s3cluster": objectKey(2), "deltalakecluster": objectKey(2), "deltalakes3cluster": objectKey(2), "hudicluster": objectKey(2),
	"icebergcluster": objectKey(2), "icebergs3cluster": objectKey(2), "paimoncluster": objectKey(2), "paimons3cluster": objectKey(2),

	"azureblobstorage": objectKey(3), "azurequeue": objectKey(3), "deltalakeazure": objectKey(3), "icebergazure": objectKey(3), "paimonazure": objectKey(3),
	"azureblobstoragecluster": objectKey(4), "deltalakeazurecluster": objectKey(4), "icebergazurecluster": objectKey(4), "paimonazurecluster": objectKey(4),

	// A disk that a table defines in its settings, disk(type = s3, ...).
	"disk": nil,

	"hdfs": nil, "hdfscluster": nil, "hive": nil, "jdbc": nil, "odbc": nil, "url": nil, "urlcluster": nil,
}

func at(index int) position {
	return func([]argument) int { return index }
}

// redisPassword reads the engine, Redis('host', db_index, 'password'), and the
// function, redis('host', 'key', 'structure', db_index, 'password').
func redisPassword(arguments []argument) int {
	if len(arguments) > 1 && textAt(arguments, 1) == "" {
		return 2
	}
	return 4
}

// remotePassword reads remote('address', 'db', 'table', 'user', 'password') and
// the forms that name the database and the table, or a table function, in one
// argument.
func remotePassword(arguments []argument) int {
	if len(arguments) < 2 {
		return -1
	}
	if table, isText := arguments[1].text(); len(arguments[1]) > 1 || isText && strings.Contains(table, ".") {
		return 3
	}
	return 4
}

// objectKey reads the storage integrations, whose login stands at index and its
// secret after it. The format and the structure of the data, or its compression,
// may stand there instead.
func objectKey(index int) position {
	return func(arguments []argument) int {
		login, after := textAt(arguments, index), textAt(arguments, index+1)
		if index < len(arguments) && arguments[index].joins() {
			return index + 1
		}
		if login == "" || strings.EqualFold(login, "NOSIGN") || slices.Contains(compressions, strings.ToLower(after)) ||
			strings.EqualFold(after, "auto") || dataFormat(login) || columns.MatchString(after) {
			return -1
		}
		return index + 1
	}
}

var compressions = []string{"none", "gz", "gzip", "br", "brotli", "xz", "lzma", "zst", "zstd", "lz4", "bz2", "snappy"}

// columns matches the structure of the data, `id UInt64, name String`.
var columns = regexp.MustCompile("^\\s*[\\w`\"]+\\s+[A-Z][A-Za-z0-9]*(?:\\(.*\\))?\\s*(?:,|$)")

// dataFormats are the formats of 26.12 and 24.10, as system.formats lists them on
// both lines.
var dataFormats = strings.Fields(`
Arrow ArrowStream Avro AvroConfluent BSONEachRow Buffers CapnProto Chart CSV CSVWithNames CSVWithNamesAndTypes CustomSeparated
CustomSeparatedIgnoreSpaces CustomSeparatedIgnoreSpacesWithNames CustomSeparatedIgnoreSpacesWithNamesAndTypes
CustomSeparatedWithNames CustomSeparatedWithNamesAndTypes DWARF Form Freeform GeoJSON Hash HiveText JSON JSONAsObject
JSONAsString JSONColumns JSONColumnsWithMetadata JSONCompact JSONCompactColumns JSONCompactEachRow
JSONCompactEachRowWithNames JSONCompactEachRowWithNamesAndTypes JSONCompactEachRowWithProgress JSONCompactStrings
JSONCompactStringsEachRow JSONCompactStringsEachRowWithNames JSONCompactStringsEachRowWithNamesAndTypes
JSONCompactStringsEachRowWithProgress JSONEachRow JSONEachRowWithProgress JSONL JSONLines JSONObjectEachRow JSONStrings
JSONStringsEachRow JSONStringsEachRowWithProgress LaTeX LineAsString LineAsStringWithNames LineAsStringWithNamesAndTypes
Markdown MD MsgPack MySQLDump MySQLWire Native NDJSON Npy Null ODBCDriver2 One ORC Parquet ParquetMetadata PCAP PNG
PostgreSQLWire Pretty PrettyCompact PrettyCompactMonoBlock PrettyCompactNoEscapes PrettyCompactNoEscapesMonoBlock
PrettyJSONEachRow PrettyJSONLines PrettyMonoBlock PrettyNDJSON PrettyNoEscapes PrettyNoEscapesMonoBlock PrettySpace
PrettySpaceMonoBlock PrettySpaceNoEscapes PrettySpaceNoEscapesMonoBlock Prometheus Protobuf ProtobufList ProtobufSingle
Puffin PuffinMetadata Raw RawBLOB RawWithNames RawWithNamesAndTypes Regexp RowBinary RowBinaryWithDefaults
RowBinaryWithNames RowBinaryWithNamesAndTypes RowBinaryWithNamesAndTypesAndDefaults SQLInsert SQLite TabSeparated
TabSeparatedRaw TabSeparatedRawWithNames TabSeparatedRawWithNamesAndTypes TabSeparatedWithNames
TabSeparatedWithNamesAndTypes Template TemplateIgnoreSpaces TSKV TSV TSVRaw TSVRawWithNames TSVRawWithNamesAndTypes
TSVWithNames TSVWithNamesAndTypes Values Vertical Vortex XLS XLSX XML
`)

func dataFormat(name string) bool {
	return strings.EqualFold(name, "auto") || slices.ContainsFunc(dataFormats, func(format string) bool { return strings.EqualFold(name, format) })
}
