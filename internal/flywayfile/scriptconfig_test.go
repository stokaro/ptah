package flywayfile_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/flywayfile"
)

// Each file was read by Flyway 13.15.0, which took or refused it as the rows say.
func TestReadScriptConfig_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    flywayfile.ScriptConfig
	}{
		{name: "empty", content: ""},
		{name: "defaults written out", content: "placeholderReplacement=true\nexecuteInTransaction=true\n"},
		{name: "keep placeholders", content: "placeholderReplacement=false\n", want: flywayfile.ScriptConfig{KeepPlaceholders: true}},
		{name: "spaces, capitals and a comment", content: "placeholderReplacement = FALSE\r\n# comment\r\n",
			want: flywayfile.ScriptConfig{KeepPlaceholders: true}},
		{name: "colon and the other comment", content: "! bang\nplaceholderReplacement:false\n",
			want: flywayfile.ScriptConfig{KeepPlaceholders: true}},
		{name: "a line that goes on", content: "placeholderReplacement=\\\n false", want: flywayfile.ScriptConfig{KeepPlaceholders: true}},
		{name: "no transaction", content: "executeInTransaction false\n", want: flywayfile.ScriptConfig{NoTransaction: true}},
		{name: "values Ptah keeps anyway", content: "shouldExecute=true\nencoding=utf-8\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok, err := flywayfile.ReadScriptConfig(
				fstest.MapFS{"sub/V1__a.sql.conf": {Data: []byte(test.content)}}, "sub/V1__a.sql")
			c.Assert(err, qt.IsNil)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestReadScriptConfig_MigrationWithoutOne(t *testing.T) {
	c := qt.New(t)
	got, ok, err := flywayfile.ReadScriptConfig(fstest.MapFS{"V2__b.sql.conf": {Data: []byte("x=y")}}, "V1__a.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsFalse)
	c.Assert(got, qt.Equals, flywayfile.ScriptConfig{})
}

func TestReadScriptConfig_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{name: "an expression", content: "shouldExecute=${env}==prod",
			wantErr: `Flyway script configuration "V1__a\.sql\.conf": shouldExecute is "\$\{env\}==prod", so Flyway can leave the migration out; .*`},
		{name: "another encoding", content: "encoding=UTF-16",
			wantErr: `Flyway script configuration "V1__a\.sql\.conf": encoding is "UTF-16", and Ptah reads UTF-8; .*`},
		{name: "no boolean", content: "placeholderReplacement=no",
			wantErr: `Flyway script configuration "V1__a\.sql\.conf": placeholderReplacement is "no", and it is either true or false`},
		{name: "a key with the prefix of the project file", content: "flyway.placeholderReplacement=false",
			wantErr: `Flyway script configuration "V1__a\.sql\.conf": "flyway\.placeholderReplacement" is not a key of a script configuration`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok, err := flywayfile.ReadScriptConfig(
				fstest.MapFS{"V1__a.sql.conf": {Data: []byte(test.content)}}, "V1__a.sql")
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, flywayfile.ScriptConfig{})
		})
	}
}
