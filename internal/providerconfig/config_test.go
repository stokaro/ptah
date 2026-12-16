package providerconfig_test

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/providerconfig"
	"ptah.run/internal/providerhost"
)

func installation(c *qt.C, id, target string) providerconfig.Installation {
	c.Helper()
	executable, err := filepath.Abs("provider")
	c.Assert(err, qt.IsNil)
	return providerconfig.Installation{Spec: providerhost.Spec{ProviderID: id, Executable: executable, SHA256: strings.Repeat("a", 64)}, Engines: []providerconfig.Engine{{ID: target}}}
}

func TestManifestRejectsAmbiguousOrUntrustedDeclarations(t *testing.T) {
	tests := []struct {
		name   string
		change func(*providerconfig.Configuration)
		want   string
	}{
		{"old format", func(v *providerconfig.Configuration) { v.FormatVersion = 1 }, "format_version 2"},
		{"relative executable", func(v *providerconfig.Configuration) { v.Providers[0].Executable = "provider" }, "absolute executable"},
		{"invalid checksum", func(v *providerconfig.Configuration) { v.Providers[0].SHA256 = strings.Repeat("z", 64) }, "SHA-256"},
		{"missing engines", func(v *providerconfig.Configuration) { v.Providers[0].Engines = nil }, "declare its engines"},
		{"duplicate provider", func(v *providerconfig.Configuration) { v.Providers = append(v.Providers, v.Providers[0]) }, "unique nonempty provider"},
		{"empty provider", func(v *providerconfig.Configuration) { v.Providers[0].ProviderID = "" }, "unique nonempty provider"},
		{"duplicate alias", func(v *providerconfig.Configuration) { v.Providers[0].Engines[0].Aliases = []string{"custom"} }, "multiple declarations"},
		{"reserved alias", func(v *providerconfig.Configuration) { v.Providers[0].Engines[0].Aliases = []string{"file"} }, "invalid or reserved"},
		{"uppercase name", func(v *providerconfig.Configuration) { v.Providers[0].Engines[0].ID = "Custom" }, "invalid or reserved"},
		{"official impersonation", func(v *providerconfig.Configuration) { v.Providers[0].Engines[0].ID = "ydb" }, "official owner"},
		{"official alias remapping", func(v *providerconfig.Configuration) {
			v.Providers[0].ProviderID = "github.com/stokaro/ptah-ydb-plugin"
			v.Providers[0].Engines[0].Aliases = []string{"ydbs"}
		}, "must resolve to"},
		{"unused disabled conflict", func(v *providerconfig.Configuration) {
			other := v.Providers[0]
			other.ProviderID = "example.org/unused"
			other.Disabled = true
			v.Providers = append(v.Providers, other)
		}, "multiple declarations"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			config := providerconfig.Configuration{FormatVersion: providerconfig.FormatVersion, Providers: []providerconfig.Installation{installation(c, "example.org/custom", "custom")}}
			test.change(&config)
			data, err := json.Marshal(config)
			c.Assert(err, qt.IsNil)
			_, err = providerconfig.Decode(data)
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, test.want)
		})
	}
}

func TestManifestDistinguishesOmittedAndMalformedChecksums(t *testing.T) {
	tests := []struct {
		name, field string
		wantOK      bool
	}{
		{name: "omitted", wantOK: true},
		{name: "empty", field: `,"sha256":""`},
		{name: "null", field: `,"sha256":null`},
		{name: "nonstring", field: `,"sha256":42`},
		{name: "short", field: `,"sha256":"0012"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			executable := filepath.Join(c.TempDir(), "provider")
			path, err := json.Marshal(executable)
			c.Assert(err, qt.IsNil)
			data := `{"format_version":2,"providers":[{"provider_id":"example.org/custom","executable":` +
				string(path) + `,"engines":[{"id":"custom"}]` + test.field + `}]}`

			config, err := providerconfig.Decode([]byte(data))

			if test.wantOK {
				c.Assert(err, qt.IsNil)
				c.Assert(config.Providers[0].Unpinned(), qt.IsTrue)
				return
			}
			c.Assert(err, qt.ErrorMatches, `.*valid SHA-256 checksum when sha256 is present`)
		})
	}
}

func TestManifestRequiresOneStrictBoundedDocument(t *testing.T) {
	for _, test := range []struct{ document, want string }{
		{`{"format_version":2,"providers":[],"extra":true}`, "unknown field"},
		{`{"format_version":2,"providers":[]} {}`, "one JSON document"},
		{`{"format_version":2,"providers":[]}` + strings.Repeat(" ", 1024*1024), "exceeds 1 MiB"},
		{`{"format_version":`, "parse provider manifest"},
	} {
		t.Run(test.want, func(t *testing.T) {
			c := qt.New(t)
			_, err := providerconfig.Decode([]byte(test.document))
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, test.want)
		})
	}
}
