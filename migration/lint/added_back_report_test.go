package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// addedBackOf is [lint.Analysis.AddedBack] of change, linted as version 2
// of a two-version directory under options.
func addedBackOf(c *qt.C, change string, options lint.Options) []lintext.BaselineConstraint {
	c.Helper()
	options.DirFormat = migrationfile.DirFormatAtlas
	options.Selection = lint.VersionSelection{Versions: []int64{2}, Restricted: true}
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"1_base.sql":   "SELECT 1;",
		"2_change.sql": change,
	}), options)
	c.Assert(err, qt.IsNil)
	return analysis.AddedBack()
}

// TestAnalyzeFS_AddedBackNamesEachRestoredConstraint_HappyPath pins what the
// apply gate hands the migrator to verify: the row of the state for each
// constraint a file drops and adds back, with the file's version, for a
// named drop and for the drop SQL Server writes for a constraint the server
// named, which carries the name the state holds.
func TestAnalyzeFS_AddedBackNamesEachRestoredConstraint_HappyPath(t *testing.T) {
	serverNamed := lintext.BaselineConstraint{
		Version: 2, Table: "t", Name: "CK__t__ab__1234", Kind: lintext.BaselineCheck, Check: "([a]<[b])", GeneratedName: true,
	}
	trusted := heldUnscopedTrustedN
	trusted.Name = "CK__t__n__5678"
	tests := []struct {
		name    string
		change  string
		options lint.Options
		want    []lintext.BaselineConstraint
	}{
		{
			name:    "a named CHECK",
			change:  "ALTER TABLE t DROP CONSTRAINT ck_ab;\nALTER TABLE t ADD CONSTRAINT ck_ab CHECK (([a]<[b]));\n",
			options: targetIn("sqlserver", "dbo", unscopedCheckAB),
			want:    []lintext.BaselineConstraint{unscopedCheckAB},
		},
		{
			name: "a CHECK the server named",
			change: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "t"}, Definition: "([a]<[b])"}.Statement() + "\n" +
				"ALTER TABLE [dbo].[t] ADD CHECK (([a]<[b]));\n",
			options: targetIn("sqlserver", "dbo", serverNamed),
			want: []lintext.BaselineConstraint{{
				Version: 2, Table: "t", Name: "CK__t__ab__1234", Kind: lintext.BaselineCheck, Check: "([a]<[b])", GeneratedName: true,
			}},
		},
		{
			name: "a CHECK selected by its disabled state",
			change: generatedDisabledN + "\nALTER TABLE [dbo].[t] WITH NOCHECK ADD CHECK (([n]>(0)));\n" +
				disableN,
			options: targetIn("sqlserver", "dbo", trusted, heldUnscopedUncheckedN),
			want:    []lintext.BaselineConstraint{heldUnscopedUncheckedN},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := addedBackOf(c, test.change, test.options)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestAnalyzeFS_AddedBackNamesNothingTheFileDoesNotRestore_FailurePath pins
// the drops the gate keeps reporting, which it hands the migrator nothing
// for: an add-back of another condition, and a run that read no state.
func TestAnalyzeFS_AddedBackNamesNothingTheFileDoesNotRestore_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		change  string
		options lint.Options
	}{
		{
			name:    "another condition",
			change:  "ALTER TABLE t DROP CONSTRAINT ck_ab;\nALTER TABLE t ADD CONSTRAINT ck_ab CHECK (([a]>[b]));\n",
			options: targetIn("sqlserver", "dbo", unscopedCheckAB),
		},
		{
			name:    "no state read",
			change:  "ALTER TABLE t DROP CONSTRAINT ck_ab;\nALTER TABLE t ADD CONSTRAINT ck_ab CHECK (([a]<[b]));\n",
			options: lint.Options{Dialect: "sqlserver"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := addedBackOf(c, test.change, test.options)

			c.Assert(got, qt.HasLen, 0)
		})
	}
}
