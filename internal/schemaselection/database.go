package schemaselection

import (
	"net/url"
	"strings"

	"ptah.run/internal/atlasurl"
)

// DatabaseName returns the database selected by a database-scoped URL.
// The MySQL parser handles socket addresses that ordinary URLs do not.
func DatabaseName(raw string) (string, error) {
	if mysql, err := atlasurl.ParseMySQLURL(raw); err == nil {
		return mysql.Database(), nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	if name := strings.TrimPrefix(parsed.Path, "/"); name != "" {
		return name, nil
	}
	return parsed.Query().Get("database"), nil
}
