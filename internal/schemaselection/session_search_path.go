package schemaselection

import (
	"fmt"
	"net/url"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/pgidentlist"
)

// SearchPath is the search_path a PostgreSQL-family session starts with, as
// its URL sets it.
type SearchPath struct {
	// Raw is the value the server receives, as the URL spells it once the URL
	// and options escapes are read. It is empty when the URL sets no
	// search_path.
	Raw string

	// Schemas are the entries of Raw as the server reads them: a name written
	// without quotes folded to lower case, and one in double quotes kept as
	// written without its quotes. The server creates an object written without
	// a schema in the first of them that exists.
	Schemas []string
}

// SessionSearchPath reads the search_path a PostgreSQL-family URL makes the
// session start with, before anything connects. It answers where the server
// creates an object written without a schema, which is a different fact from
// [Selection.Scope]: Scope is the schema an Atlas-compatible run is limited
// to, and Atlas reads only the `search_path` parameter for it.
//
// The URL sets the search_path in either of two places, and pgx sends both to
// the server:
//
//   - the `search_path` parameter, a startup parameter;
//   - the `options` parameter, as `-c search_path=...` or
//     `--search_path=...`, read with the server's grammar for it.
//
// Measured on PostgreSQL 18.6 and CockroachDB 26.4.1 with pgx 5.13.0: the
// parameter wins over the option whichever comes first in the URL, a later
// option wins over an earlier one, and a later parameter over an earlier
// one. The option's name may use a dash for an underscore and any case, and
// the parameter's name any case.
//
// A URL of another dialect, and a PostgreSQL-family URL that sets no
// search_path or an empty one, answer an empty SearchPath. A search_path the
// server would refuse as a list, such as one with an unterminated quote, is
// an error, because no schema can be read from it.
func SessionSearchPath(rawURL string) (SearchPath, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return SearchPath{}, nil
	}
	dialect, err := atlasurl.DialectFromURL(rawURL)
	if err != nil || schemasOf(dialect).Selection != descriptor.SchemaSelectionSearchPath {
		return SearchPath{}, nil
	}
	parsed, err := atlasurl.Parse(rawURL)
	if err != nil {
		return SearchPath{}, nil
	}
	raw := startupSearchPath(parsed.RawQuery)
	schemas, ok := pgidentlist.Split(raw, ',')
	if !ok {
		return SearchPath{}, fmt.Errorf(
			"the database URL sets search_path %q, which is not a list of schema names the server accepts", raw)
	}
	if len(schemas) == 0 {
		return SearchPath{}, nil
	}
	return SearchPath{Raw: raw, Schemas: schemas}, nil
}

// startupSearchPath is the search_path value a query sends, read as pgx reads
// a URL query: pairs split at `&`, each half percent-decoded with `+` kept as
// written, and the last occurrence of a key winning. The parameter wins over
// the option, because the server applies the startup parameters after the
// options.
func startupSearchPath(rawQuery string) string {
	var parameter, option string
	var parameterSet bool
	for pair := range strings.SplitSeq(rawQuery, "&") {
		rawKey, rawValue, found := strings.Cut(pair, "=")
		if !found {
			continue
		}
		key, keyErr := url.PathUnescape(rawKey)
		value, valueErr := url.PathUnescape(rawValue)
		if keyErr != nil || valueErr != nil {
			continue
		}
		switch {
		case strings.EqualFold(key, searchPathParam):
			parameter, parameterSet = value, true
		case key == optionsParam:
			if set, ok := optionsSearchPath(value); ok {
				option = set
			}
		}
	}
	if parameterSet {
		return parameter
	}
	return option
}

// optionsParam is libpq's parameter that passes command-line switches to the
// server process.
const optionsParam = "options"

// valuedSwitches are the server switches that take a value, measured on
// PostgreSQL 18.6 by sending each letter alone and then with a value. `c`
// and `-` set a run-time parameter: `-c name=value` and `--name=value`.
const valuedSwitches = "BCcDdfhkNprStvW-"

// optionsSearchPath reads the search_path an `options` value sets, and
// whether it sets one. The value is split into arguments as the server splits
// it, and the arguments are read as switches the way getopt reads them, so
// `-csearch_path=a`, `-c search_path=a`, `--search_path=a` and a cluster such
// as `-ec search_path=a` all set it. The last setting wins.
func optionsSearchPath(options string) (string, bool) {
	args := splitOptions(options)
	var value string
	var set bool
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if len(arg) < 2 || arg[0] != '-' {
			continue
		}
		for j := 1; j < len(arg); j++ {
			letter := arg[j]
			if !strings.ContainsRune(valuedSwitches, rune(letter)) {
				continue
			}
			argument := arg[j+1:]
			if argument == "" && i+1 < len(args) {
				i++
				argument = args[i]
			}
			if letter == 'c' || letter == '-' {
				name, setting, found := strings.Cut(argument, "=")
				if found && settingName(name) == searchPathParam {
					value, set = setting, true
				}
			}
			break
		}
	}
	return value, set
}

// splitOptions splits an `options` value into arguments the way the server
// does: white space separates them, and a backslash makes the character after
// it part of the argument, so `\ ` is a space and `\\` a backslash.
func splitOptions(options string) []string {
	var args []string
	var current strings.Builder
	inArgument, escaped := false, false
	for i := range len(options) {
		ch := options[i]
		switch {
		case escaped:
			current.WriteByte(ch)
			escaped = false
		case ch == '\\':
			escaped, inArgument = true, true
		case strings.IndexByte(optionSpace, ch) >= 0:
			if inArgument {
				args = append(args, current.String())
				current.Reset()
				inArgument = false
			}
		default:
			current.WriteByte(ch)
			inArgument = true
		}
	}
	if inArgument {
		args = append(args, current.String())
	}
	return args
}

// optionSpace are the bytes C's isspace reads as white space, which is what
// separates two arguments of an `options` value.
const optionSpace = " \t\n\v\f\r"

// settingName is a run-time parameter name as the server looks it up: in any
// case, with a dash read as an underscore.
func settingName(name string) string {
	return strings.ReplaceAll(strings.ToLower(name), "-", "_")
}
