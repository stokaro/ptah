package chsql

import (
	"path"
	"slices"
	"strings"

	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chengine"
)

// EngineUndecided says why declared may name another engine than the table has
// although nothing shows that it does, or returns "" where [SameEngine] has the
// answer. The server stores the value of an argument that is a call, and fills
// in the format of a file it was not told, so the engine it reports is not the
// one that was written. The text names no argument, since one may be a
// credential.
func EngineUndecided(current *chschema.ObservedTable, declared string) string {
	if chresolve.IsMergeTree(declared) {
		return ""
	}
	_, undecided := compareStored(storedArguments(current.Engine), storedArguments(declared))
	return undecided
}

const (
	computedArgument = "the declaration computes an argument of the engine, and the server holds its value alone"
	filledArgument   = "the engine holds an argument the declaration leaves to the server, and it is not the format the name of the file gives"
)

// formatEngines are the engines that read files and find the format of one from
// its name. Measured on 24.10 and 26.12, S3('http://h/b/a.csv', 'key', 'secret')
// reads back with 'CSV' after the secret, and so does 'auto' in that place;
// with named arguments the format stands before the first of them, whether it
// was declared as format = 'CSV' or not.
var formatEngines = []string{"S3", "GCS", "COSN", "OSS", "URL", "HDFS", "AZUREBLOBSTORAGE"}

// compareStored compares two engines outside the MergeTree family by the tokens
// [storedArguments] returns. It reports false for two that differ, and a reason
// beside true where the difference between them may be the server's own.
func compareStored(held, declared []string) (same bool, undecided string) {
	if slices.Equal(held, declared) {
		return true, ""
	}
	if len(held) < 3 || len(declared) < 3 || held[0] != declared[0] || !enclosesKey(held[1:]) || !enclosesKey(declared[1:]) {
		return false, ""
	}
	have, haveNamed := positional(splitArguments(held[2 : len(held)-1]))
	want, wantNamed := positional(splitArguments(declared[2 : len(declared)-1]))
	if len(haveNamed) != len(wantNamed) || len(have) < len(want) {
		return false, ""
	}
	filled := have[len(want):]
	for i, argument := range slices.Concat(want, wantNamed) {
		stored := slices.Concat(have[:len(want)], haveNamed)[i]
		switch {
		case slices.Equal(stored, argument), computed(argument, stored, &undecided):
		case i > 0 && slices.Equal(argument, []string{"'auto'"}) && literal(stored):
			filled = append([][]string{stored}, filled...)
		default:
			return false, ""
		}
	}
	switch reads := slices.Contains(formatEngines, strings.ToUpper(chengine.Name(held[0]))); {
	case len(filled) == 0:
		return true, undecided
	case !reads:
		return false, ""
	case len(filled) > 1 || !foundFormat(filled[0], want, wantNamed):
		return true, filledArgument
	}
	return true, undecided
}

// positional cuts the arguments of an engine at the first that is no literal of
// its own: a named one, format = 'CSV', or headers(...).
func positional(arguments [][]string) (leading, named [][]string) {
	for i, argument := range arguments {
		if len(argument) > 1 && argument[1] == "=" || strings.EqualFold(argument[0], "headers") || strings.EqualFold(argument[0], "extra_credentials") {
			return arguments[:i], arguments[i:]
		}
	}
	return arguments, nil
}

// computed reports a declared argument that calls a function where the server
// holds a literal, and records why the two cannot be compared.
func computed(declared, held []string, undecided *string) bool {
	if len(declared) < 3 || !slices.Contains(declared, "(") || len(held) != 1 || !literal(held) {
		return false
	}
	*undecided = computedArgument
	return true
}

// foundFormat reports whether format, an argument the server filled in, is the
// one named states as format = 'CSV', or else the one the name of the file
// gives, which the first argument holds.
func foundFormat(format []string, arguments, named [][]string) bool {
	name, ok := unquoteLiteral(format[0])
	if !ok || len(format) != 1 {
		return false
	}
	for _, argument := range named {
		if key, isName := chcolumn.UnquoteIdentifier(argument[0]); len(argument) == 3 && isName && strings.EqualFold(key, "format") {
			stated, read := unquoteLiteral(argument[2])
			return read && strings.EqualFold(stated, name)
		}
	}
	return slices.ContainsFunc(arguments, func(argument []string) bool {
		file, read := unquoteLiteral(argument[0])
		return read && len(argument) == 1 && strings.EqualFold(formatOf(file), name)
	})
}

// formatOf is the format the server finds for a file name, without the
// extension of a compression: CSV for a.csv.gz.
func formatOf(file string) string {
	file, _, _ = strings.Cut(file, "?")
	extension := strings.ToLower(path.Ext(file))
	if slices.Contains([]string{".gz", ".br", ".xz", ".zst", ".lz4", ".bz2", ".lzma", ".snappy"}, extension) {
		extension = strings.ToLower(path.Ext(file[:len(file)-len(extension)]))
	}
	if extension == ".jsonl" || extension == ".ndjson" {
		return "JSONEachRow"
	}
	return strings.TrimPrefix(extension, ".")
}
