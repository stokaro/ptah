package goosesql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/goosesql"
)

// The accepted and the refused lines below are the ones Goose's own SQL parser
// accepts and refuses.
func TestAnnotationOf_HappyPath(t *testing.T) {
	tests := []struct {
		line string
		want goosesql.Annotation
	}{
		{line: "-- +goose Up", want: goosesql.Up},
		{line: "-- +goose Down", want: goosesql.Down},
		{line: "-- +goose Down\r", want: goosesql.Down},
		{line: "-- +goose Down  ", want: goosesql.Down},
		{line: "--+goose Down", want: goosesql.Down},
		{line: "--   +goose\tDown", want: goosesql.Down},
		{line: "-- +goose down", want: goosesql.Down},
		{line: "-- +gooseDown", want: goosesql.Down},
		{line: "-- +goose Down --", want: goosesql.Down},
		{line: "-- +goose StatementBegin", want: goosesql.StatementBegin},
		{line: "-- +goose statementend", want: goosesql.StatementEnd},
		{line: "-- +goose NO TRANSACTION", want: goosesql.NoTransaction},
		{line: "-- +goose no transaction", want: goosesql.NoTransaction},
		{line: "-- +goose ENVSUB ON", want: goosesql.EnvsubOn},
		{line: "-- +goose envsub off", want: goosesql.EnvsubOff},
		{line: "", want: goosesql.None},
		{line: "-- a comment", want: goosesql.None},
		{line: "-- see the +Goose docs", want: goosesql.None},
		{line: "-- +Goose is the tool", want: goosesql.None},
		{line: "SELECT '-- +goose Down';", want: goosesql.None},
		{line: "SELECT 1; -- +goose Down", want: goosesql.None},
		{line: "# +goose Down", want: goosesql.None},
	}
	for _, test := range tests {
		t.Run(test.line, func(t *testing.T) {
			c := qt.New(t)
			got, err := goosesql.AnnotationOf(test.line)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestAnnotationOf_FailurePath(t *testing.T) {
	tests := []struct {
		line    string
		wantErr string
	}{
		{line: "-- +goose Dwon", wantErr: `Goose has no annotation "-- \+goose Dwon"; it has Up, Down, .*`},
		{line: "-- +goose Down extra", wantErr: `Goose has no annotation "-- \+goose Down extra"; .*`},
		{line: "-- +goose NO  TRANSACTION", wantErr: `Goose has no annotation "-- \+goose NO  TRANSACTION"; .*`},
		{line: "-- +goose", wantErr: `Goose has no annotation "-- \+goose"; .*`},
		{line: "-- see the +goose docs", wantErr: `Goose has no annotation "-- see the \+goose docs"; .*`},
		{line: "-- +goose +goose Up", wantErr: `Goose has no annotation "-- \+goose \+goose Up"; .*`},
		{line: " -- +goose Down", wantErr: `Goose refuses the annotation "-- \+goose Down", because it is indented`},
		{line: "\t-- +goose Down", wantErr: `Goose refuses the annotation "-- \+goose Down", because it is indented`},
		{line: "--+GOOSE DOWN", wantErr: `Goose reads "--\+GOOSE DOWN" as a comment, .* write "-- \+goose Down"`},
	}
	for _, test := range tests {
		t.Run(test.line, func(t *testing.T) {
			c := qt.New(t)
			got, err := goosesql.AnnotationOf(test.line)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, goosesql.None)
		})
	}
}

func TestSubstitute_HappyPath(t *testing.T) {
	tests := []struct {
		line string
		want string
	}{
		{line: "SELECT 1;", want: "SELECT 1;"},
		{line: "SELECT $1, '$ 5', '$';", want: "SELECT $1, '$ 5', '$';"},
		{line: "CREATE FUNCTION f() AS $$$$", want: "CREATE FUNCTION f() AS $$"},
		{line: `SELECT '\${region}';`, want: "SELECT '${region}';"},
		{line: `SELECT '\\n', '{x}';`, want: `SELECT '\\n', '{x}';`},
	}
	for _, test := range tests {
		t.Run(test.line, func(t *testing.T) {
			c := qt.New(t)
			got, err := goosesql.Substitute(test.line)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestSubstitute_FailurePath(t *testing.T) {
	tests := []struct {
		line    string
		wantErr string
	}{
		{line: "SELECT '${region}';", wantErr: `Goose replaces \$\{region\} with a value from the environment, .*`},
		{line: "SELECT '$REGION_1';", wantErr: `Goose replaces \$REGION_1 with a value from the environment, .*`},
		{line: "SELECT '${region:-eu}';", wantErr: `Goose replaces \$\{region:-eu\} with a value from the environment, .*`},
		{line: "SELECT '${region", wantErr: `Goose replaces \$\{region with a value from the environment, .*`},
		// Two backslashes stand for themselves, so the dollar sign after them is not escaped.
		{line: `SELECT '\\${region}';`, wantErr: `Goose replaces \$\{region\} with a value from the environment, .*`},
	}
	for _, test := range tests {
		t.Run(test.line, func(t *testing.T) {
			c := qt.New(t)
			got, err := goosesql.Substitute(test.line)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, "")
		})
	}
}
