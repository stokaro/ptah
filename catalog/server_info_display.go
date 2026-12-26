package catalog

import (
	"fmt"
	"log/slog"

	"ptah.run/internal/dburldisplay"
)

// serverInfoDisplay has the fields of [ServerInfo] and none of its methods, so
// fmt and a log handler print it field by field.
type serverInfoDisplay ServerInfo

// Format prints the description as fmt prints a struct, with the credentials
// taken out: under every verb, URL reads as RedactedURL does, and as the
// redacted form of URL where RedactedURL is empty. A program that logs the
// whole value, as `slog.Info("connected", "server", conn.Info())` does, so
// writes no password. Read the URL field for the address with its credentials.
func (i ServerInfo) Format(state fmt.State, verb rune) {
	fmt.Fprintf(state, fmt.FormatString(state, verb), i.display())
}

// LogValue is the description a log handler writes: the value Format prints,
// with no credentials in it, whichever handler reads its fields.
func (i ServerInfo) LogValue() slog.Value {
	return slog.AnyValue(i.display())
}

// display is i with the credentials out of URL.
func (i ServerInfo) display() serverInfoDisplay {
	shown := serverInfoDisplay(i)
	shown.URL = i.displayURL()
	return shown
}

// displayURL is the address i shows in place of URL.
func (i ServerInfo) displayURL() string {
	if i.RedactedURL != "" {
		return i.RedactedURL
	}
	return dburldisplay.Format(i.URL)
}
