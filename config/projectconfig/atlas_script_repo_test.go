package projectconfig_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

func scriptProject(body string) []byte {
	return []byte("env \"prod\" {\n  url = \"sqlite://a.db\"\n  script {\n" + body + "\n  }\n}\n")
}

func TestAtlasScriptRepo_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
		src  []string
		want projectconfig.ScriptRepo
	}{
		{
			name: "a name alone", body: "    repo {\n      name = \"fixes\"\n    }",
			want: projectconfig.ScriptRepo{Name: "fixes"},
		},
		{
			name: "a source beside a stored repository",
			body: "    src = \"file://scripts\"\n    repo {\n      name   = \"fixes\"\n      url    = \"oci://registry.example/app\"\n" +
				"      backup = [\"s3://bucket/app\"]\n    }",
			src: []string{"file://scripts"},
			want: projectconfig.ScriptRepo{Name: "fixes", Storage: &projectconfig.RepoStorage{
				URL: "oci://registry.example/app", Backups: []string{"s3://bucket/app"},
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			cfg, err := projectconfig.ParseAtlas(scriptProject(test.body), "atlas.hcl", "prod")

			c.Assert(err, qt.IsNil)
			c.Assert(cfg.ScriptRepo, qt.DeepEquals, &test.want)
			c.Assert(cfg.ScriptSources, qt.DeepEquals, test.src)
		})
	}
}

func TestAtlasScriptRepo_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "an unknown attribute", body: "    repo {\n      namee = \"fixes\"\n    }", want: `.*namee.*atlas\.hcl:5.*`},
		{name: "an unknown block", body: "    src = \"file://scripts\"\n    store {\n    }", want: `.*store.*atlas\.hcl:5.*`},
		{name: "a label", body: "    repo \"x\" {\n      name = \"fixes\"\n    }", want: `.*repo.*atlas\.hcl:4.*`},
		{name: "two repositories", body: "    repo {\n    }\n    repo {\n    }", want: `.*script.*atlas\.hcl:3.*`},
		{name: "a storage root that is a file", body: "    repo {\n      url = \"file://x\"\n    }", want: `atlas\.hcl env\.script\.repo at atlas\.hcl:4: .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := projectconfig.ParseAtlas(scriptProject(test.body), "atlas.hcl", "prod")

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
