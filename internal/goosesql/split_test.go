package goosesql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/goosesql"
)

func TestSplit_HappyPath(t *testing.T) {
	atlas := goosesql.Options{SQLAboveUp: true, OpenBlock: true, UpOnly: true}
	tests := []struct {
		name    string
		options goosesql.Options
		content string
		want    goosesql.File
	}{
		{
			name:    "both directions",
			content: "-- By hand.\n-- +goose NO TRANSACTION\n-- +goose Up\nA;\n-- +goose Down\nB;",
			want:    goosesql.File{Up: "A;\n", Down: "B;\n", WrittenUp: "A;\n", NoTransaction: true, HasUp: true},
		},
		{
			name: "the text the file writes",
			content: "-- +goose Up\n-- +goose ENVSUB ON\n-- +goose StatementBegin\nSELECT '$$'\n-- +goose StatementEnd\n" +
				"-- +goose ENVSUB OFF\nB;\n-- +goose Down\nSELECT '$$';",
			want: goosesql.File{
				Up: "SELECT '$';\nB;\n", Down: "SELECT '$$';\n",
				WrittenUp: "-- +goose ENVSUB ON\nSELECT '$$'\n-- +goose ENVSUB OFF\nB;\n", HasUp: true,
			},
		},
		{
			name:    "a line in a block that resembles an annotation",
			content: "-- +goose Up\n-- +goose StatementBegin\n-- see the +goose docs\n  -- +goose Down\nA;\n-- +goose StatementEnd",
			want: goosesql.File{
				Up: "-- see the +goose docs\n  -- +goose Down\nA;\n", WrittenUp: "-- see the +goose docs\n  -- +goose Down\nA;\n", HasUp: true,
			},
		},
		{
			name:    "the Atlas rules above Up",
			options: atlas,
			content: "-- +goose Frobnicate\nA;\n-- +goose Up\nB;",
			want:    goosesql.File{Up: "-- +goose Frobnicate\nA;\nB;\n", WrittenUp: "-- +goose Frobnicate\nA;\nB;\n", HasUp: true},
		},
		{
			name:    "the Atlas rules for an Up behind a byte order mark",
			options: atlas,
			content: "\ufeff-- +goose Up\nA;",
			want:    goosesql.File{Up: "\ufeff-- +goose Up\nA;\n", WrittenUp: "\ufeff-- +goose Up\nA;\n"},
		},
		{
			name:    "the Atlas rules for a file without a section",
			options: atlas,
			content: "\ufeffA;",
			want:    goosesql.File{Up: "\ufeffA;\n", WrittenUp: "\ufeffA;\n"},
		},
		{
			name:    "the Atlas rules below Up",
			options: atlas,
			content: "-- +goose Up\nA;\n-- +goose Down\n-- +goose ENVSUB ON\n${NAME}\n-- +goose Down\n-- +goose StatementEnd\nB;",
			want: goosesql.File{
				Up: "A;\n", Down: "-- +goose ENVSUB ON\n${NAME}\n-- +goose Down\n-- +goose StatementEnd\nB;\n", WrittenUp: "A;\n", HasUp: true,
			},
		},
		{
			name:    "the Atlas rules for a block without an end",
			options: atlas,
			content: "-- +goose Up\n-- +goose StatementBegin\nA;",
			want:    goosesql.File{Up: "A;\n", WrittenUp: "A;\n", HasUp: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := goosesql.Split(test.content, test.options)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// Each of the first rows is a file one of the options accepts, read without that
// option.
func TestSplit_FailurePath(t *testing.T) {
	atlas := goosesql.Options{SQLAboveUp: true, OpenBlock: true, UpOnly: true}
	tests := []struct {
		name    string
		options goosesql.Options
		content string
		wantErr string
	}{
		{
			name:    "SQL above Up",
			options: goosesql.Options{OpenBlock: true, UpOnly: true},
			content: "A;\n-- +goose Up\nB;",
			wantErr: `line 2: SQL stands above -- \+goose Up, .*`,
		},
		{
			name:    "no section",
			options: goosesql.Options{OpenBlock: true, UpOnly: true},
			content: "A;",
			wantErr: `has no -- \+goose Up, .*`,
		},
		{
			name:    "words after an annotation",
			options: atlas,
			content: "-- +goose Up\nA;\n-- +goose Down the rest\nB;",
			wantErr: `line 3: Goose has no annotation "-- \+goose Down the rest"; .*`,
		},
		{
			name:    "an indented annotation",
			options: atlas,
			content: "-- +goose Up\nA;\n -- +goose Down\nB;",
			wantErr: `line 3: Goose refuses the annotation "-- \+goose Down", because it is indented`,
		},
		{
			name:    "an open block",
			options: goosesql.Options{SQLAboveUp: true, UpOnly: true},
			content: "-- +goose Up\n-- +goose StatementBegin\nA;",
			wantErr: `line 2: -- \+goose StatementBegin has no -- \+goose StatementEnd below it`,
		},
		{
			name:    "a variable in the down section",
			options: goosesql.Options{SQLAboveUp: true, OpenBlock: true},
			content: "-- +goose Up\nA;\n-- +goose Down\n-- +goose ENVSUB ON\n${NAME}",
			wantErr: `line 5: Goose replaces \$\{NAME\} with a value from the environment, .*`,
		},
		{
			name:    "a second Down",
			options: goosesql.Options{SQLAboveUp: true, OpenBlock: true},
			content: "-- +goose Up\nA;\n-- +goose Down\nB;\n-- +goose Down\nC;",
			wantErr: `line 5: a Goose migration has one -- \+goose Down`,
		},
		{
			name:    "a misspelled Down below SQL and no Up",
			options: atlas,
			content: "-- +goose Upp\nA;\n-- +goose Dwon\nB;",
			wantErr: `line 3: Goose has no annotation "-- \+goose Dwon"; .*`,
		},
		{
			name:    "a second Up below a block of the down section",
			options: atlas,
			content: "-- +goose Up\nA;\n-- +goose Down\n-- +goose StatementBegin\nB;\n-- +goose Up\nC;",
			wantErr: `line 6: a Goose migration has one -- \+goose Up`,
		},
		{
			name:    "a Down below an Up behind a byte order mark",
			options: atlas,
			content: "\ufeff-- +goose Up\nA;\n-- +goose Down\nB;",
			wantErr: `line 1: the file starts with a byte order mark, .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := goosesql.Split(test.content, test.options)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, goosesql.File{})
		})
	}
}

func TestHasSection(t *testing.T) {
	tests := []struct {
		name           string
		content        string
		wantSection    bool
		wantAnnotation bool
	}{
		{name: "Up", content: "\ufeff--+goose up\nA;", wantSection: true, wantAnnotation: true},
		{name: "Down", content: "A;\n-- +goose Down", wantSection: true, wantAnnotation: true},
		{name: "no section", content: "-- +goose NO TRANSACTION\nA;", wantAnnotation: true},
		{name: "a misspelled annotation", content: "-- +goose Upp\nA;", wantAnnotation: true},
		{name: "SQL", content: "-- a comment\nA;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(goosesql.HasSection(test.content), qt.Equals, test.wantSection)
			c.Assert(goosesql.HasAnnotation(test.content), qt.Equals, test.wantAnnotation)
		})
	}
}
