package atlasfilter_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasfilter"
)

// sourcedValues are the exclude values a run read from one source.
type sourcedValues struct {
	source string
	values []string
}

// TestUnmatchedExcludeError_NamesTheSourceOfEachSelector keeps the diagnostic
// pointing at the place the operator wrote each selector. A selector the
// project file lists, named as an --exclude the command line never carried,
// sends the reader looking for a flag that is not there.
func TestUnmatchedExcludeError_NamesTheSourceOfEachSelector(t *testing.T) {
	tests := []struct {
		name      string
		sources   []sourcedValues
		selectors []string
		want      string
	}{
		{
			name:      "the project file",
			sources:   []sourcedValues{{source: "ptah.yaml", values: []string{"nosuch_file"}}},
			selectors: []string{"nosuch_file"},
			want:      `the exclude selection from ptah.yaml matched no objects: "nosuch_file"`,
		},
		{
			name:      "an environment variable, split as the parser splits it",
			sources:   []sourcedValues{{source: "PTAH_EXCLUDE", values: []string{"first, second"}}},
			selectors: []string{"first", "second"},
			want:      `the exclude selection from PTAH_EXCLUDE matched no objects: "first", "second"`,
		},
		{
			name:      "a flag of another name",
			sources:   []sourcedValues{{source: "--drift-exclude", values: []string{"nosuch"}}},
			selectors: []string{"nosuch"},
			want:      `the --drift-exclude selection matched no objects: "nosuch"`,
		},
		{
			name: "each source in the order it first appears",
			sources: []sourcedValues{
				{source: "config/atlas.hcl", values: []string{"from_file", "other_file"}},
				{source: "--exclude", values: []string{"from_flag"}},
			},
			selectors: []string{"from_file", "from_flag", "other_file"},
			want: `the exclude selection from config/atlas.hcl matched no objects: "from_file", "other_file"; ` +
				`the --exclude selection matched no objects: "from_flag"`,
		},
		{
			name: "a selector two sources name keeps the first",
			sources: []sourcedValues{
				{source: "ptah.yaml", values: []string{"shared"}},
				{source: "PTAH_EXCLUDE", values: []string{"shared"}},
			},
			selectors: []string{"shared"},
			want:      `the exclude selection from ptah.yaml matched no objects: "shared"`,
		},
		{
			name:      "a selector no source names is --exclude's",
			sources:   []sourcedValues{{source: "ptah.yaml", values: []string{"listed"}}},
			selectors: []string{"unlisted"},
			want:      `the --exclude selection matched no objects: "unlisted"`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sources := atlasfilter.ExcludeSources{}
			for _, source := range test.sources {
				sources.Add(source.source, source.values...)
			}

			err := &atlasfilter.UnmatchedExcludeError{Selectors: test.selectors, Sources: sources}

			c.Assert(err.Error(), qt.Equals, test.want)
		})
	}
}

// TestReportUnmatched_NamesTheSourceOfEachSelector holds the warning the
// native planners write to the same wording as the error.
func TestReportUnmatched_NamesTheSourceOfEachSelector(t *testing.T) {
	c := qt.New(t)
	sources := atlasfilter.ExcludeSources{}
	sources.Add("ptah.yaml", "nothing_here")
	var out bytes.Buffer

	atlasfilter.ReportUnmatched(&out, sources,
		atlasfilter.ExcludeReport{Unmatched: []string{"nothing_here", "external_audit"}},
		atlasfilter.ExcludeReport{Unmatched: []string{"nothing_here"}},
	)

	c.Assert(out.String(), qt.Equals, "Warning: the exclude selection from ptah.yaml matched no objects: \"nothing_here\".\n")
}

// TestExcludeSources_Ordered holds the order a document lists the selectors
// that matched nothing in to the order the warning names them, so a reader of
// both reads one list. The warning groups the selectors by source, so a
// selector written after one of another source moves up to its group.
func TestExcludeSources_Ordered(t *testing.T) {
	tests := []struct {
		name      string
		sources   []sourcedValues
		selectors []string
		want      []string
	}{
		{
			name: "each source in the order it first appears",
			sources: []sourcedValues{
				{source: "config/atlas.hcl", values: []string{"from_file", "other_file"}},
				{source: "--exclude", values: []string{"from_flag"}},
			},
			selectors: []string{"from_file", "from_flag", "other_file"},
			want:      []string{"from_file", "other_file", "from_flag"},
		},
		{
			name:      "a selector no source names joins the --exclude selectors",
			sources:   []sourcedValues{{source: "ptah.yaml", values: []string{"listed"}}},
			selectors: []string{"unlisted", "listed", "also_unlisted"},
			want:      []string{"unlisted", "also_unlisted", "listed"},
		},
		{
			name:      "one source keeps the order of the selectors",
			sources:   []sourcedValues{{source: "PTAH_EXCLUDE", values: []string{"second, first"}}},
			selectors: []string{"second", "first"},
			want:      []string{"second", "first"},
		},
		{
			name:      "no selectors",
			sources:   []sourcedValues{{source: "ptah.yaml", values: []string{"listed"}}},
			selectors: nil,
			want:      nil,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sources := atlasfilter.ExcludeSources{}
			for _, source := range test.sources {
				sources.Add(source.source, source.values...)
			}

			got := sources.Ordered(test.selectors)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestExcludeSources_ReportableDropsSchemaModeSelectors keeps a selector a
// schema.mode setting stands for out of the ones that matched nothing, and
// keeps one the user also wrote.
func TestExcludeSources_ReportableDropsSchemaModeSelectors(t *testing.T) {
	c := qt.New(t)
	sources := atlasfilter.ExcludeSources{}
	sources.AddSchemaMode([]string{"*[type=enum]", "*[type=schema]", "*[type=role]"}, []string{"audit, *[type=role]"})
	sources.Add("atlas.hcl", "audit")

	got := sources.Reportable([]string{"*[type=enum]", "audit", "*[type=role]", "*[type=schema]", "typed"})

	c.Assert(got, qt.DeepEquals, []string{"audit", "*[type=role]", "typed"})
	c.Assert(sources.Reportable([]string{"*[type=enum]"}), qt.IsNil)
}
