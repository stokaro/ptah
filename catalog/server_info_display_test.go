package catalog_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/url"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
)

// loggedText holds every character a URL reserves, so a display that reads
// the address with a parser of its own shows a part of it.
const loggedText = "s3cr%et/p@ss#w?ord"

// displayedInfo is a description whose URL carries loggedText in the form
// net/url writes.
func displayedInfo(redacted string) catalog.ServerInfo {
	return catalog.ServerInfo{
		Dialect:     "postgres",
		Version:     "17.2",
		Schema:      "public",
		URL:         credentialURL("app", loggedText),
		RedactedURL: redacted,
	}
}

func TestServerInfo_PrintsNoCredential(t *testing.T) {
	infos := map[string]catalog.ServerInfo{
		"with a redacted sibling":    displayedInfo("postgres://app:***@db.internal:5432/shop"),
		"without a redacted sibling": displayedInfo(""),
	}
	for name, info := range infos {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
			t.Run(name+" "+verb, func(t *testing.T) {
				c := qt.New(t)
				for _, printed := range []string{
					fmt.Sprintf(verb, info),
					fmt.Sprintf(verb, &info),
					fmt.Sprintf(verb, []catalog.ServerInfo{info}),
					fmt.Sprintf(verb, struct{ Server catalog.ServerInfo }{info}),
				} {
					c.Assert(printed, qt.Not(qt.Contains), "s3cr")
					c.Assert(printed, qt.Not(qt.Contains), url.QueryEscape(loggedText))
					c.Assert(printed, qt.Not(qt.Contains), "ord@")
					c.Assert(printed, qt.Contains, "postgres://app:***@db.internal:5432/shop")
					c.Assert(printed, qt.Contains, "17.2")
				}
			})
		}
	}
}

func TestServerInfo_LogsNoCredential(t *testing.T) {
	handlers := map[string]func(*bytes.Buffer) slog.Handler{
		"text": func(out *bytes.Buffer) slog.Handler { return slog.NewTextHandler(out, nil) },
		"json": func(out *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(out, nil) },
	}
	for name, handler := range handlers {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			var out bytes.Buffer
			info := displayedInfo("postgres://app:***@db.internal:5432/shop")
			slog.New(handler(&out)).Info("connected", "server", info, "pointer", &info)
			c.Assert(out.String(), qt.Not(qt.Contains), "s3cr")
			c.Assert(out.String(), qt.Not(qt.Contains), "ord@")
			c.Assert(bytes.Count(out.Bytes(), []byte("postgres://app:***@db.internal:5432/shop")) >= 2, qt.IsTrue)
		})
	}
}

// TestServerInfo_PrintsTheOtherFields holds the display to the struct it
// describes: only the address differs from what fmt prints of the same fields.
func TestServerInfo_PrintsTheOtherFields(t *testing.T) {
	c := qt.New(t)
	type fields catalog.ServerInfo
	const redacted = "postgres://app:" + "***" + "@db.internal:5432/shop"
	info := displayedInfo(redacted)
	shown := info
	shown.URL = redacted
	c.Assert(fmt.Sprintf("%+v", info), qt.Equals, fmt.Sprintf("%+v", fields(shown)))
	c.Assert(info.URL, qt.Equals, credentialURL("app", loggedText))
}
