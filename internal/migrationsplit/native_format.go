package migrationsplit

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// NativeFormat selects the output format from an engine's declarations.
// An empty result means SQL. The CLI can check a bundled engine before
// provisioning a dev database. Providers declare formats on their writer.
func NativeFormat(dialect, requested string, formats []string) (string, error) {
	switch {
	case requested != "" && slices.Contains(formats, requested):
		return requested, nil
	case requested != "" && len(formats) == 0:
		return "", fmt.Errorf("the %s engine declares no migration format, so its migrations are written in SQL; "+
			"migration format %q is not one", dialect, requested)
	case requested != "":
		return "", fmt.Errorf("the %s engine declares no migration format %q; it declares %s",
			dialect, requested, quotedFormats(formats))
	case len(formats) > 1:
		return "", fmt.Errorf("the %s engine declares migration formats %s; name the one to write with --migration-format",
			dialect, quotedFormats(formats))
	case len(formats) == 1:
		return formats[0], nil
	}
	return "", nil
}

func quotedFormats(formats []string) string {
	quoted := make([]string, len(formats))
	for i, format := range formats {
		quoted[i] = strconv.Quote(format)
	}
	return strings.Join(quoted, ", ")
}
