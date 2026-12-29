package atlasmigrateimport_test

import (
	"regexp"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
)

const nextVersionStamp = 20261225180000

func namedFiles(names []string) fstest.MapFS {
	fsys := fstest.MapFS{}
	for _, name := range names {
		fsys[name] = &fstest.MapFile{Data: []byte("SELECT 1;\n")}
	}
	return fsys
}

// TestNextVersions_HappyPath pins the version a new migration takes. It is last as a
// number, for the tool that owns the layout, and as text, for `migrate apply`.
func TestNextVersions_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		format atlasmigrateimport.Format
		files  []string
		count  int
		want   []string
	}{{
		name: "an empty directory takes the time", format: atlasmigrateimport.FormatGoose,
		count: 1, want: []string{"20261225180000"},
	}, {
		name: "timestamps take the time", format: atlasmigrateimport.FormatGoose,
		files: []string{"20240101000000_a.sql", "20250101000000_b.sql"},
		count: 1, want: []string{"20261225180000"},
	}, {
		name: "one file with the version 1 takes the time", format: atlasmigrateimport.FormatGolangMigrate,
		files: []string{"1_a.up.sql", "1_a.down.sql"},
		count: 1, want: []string{"20261225180000"},
	}, {
		name: "2026 sorts in front of 2_b, so the next number", format: atlasmigrateimport.FormatGolangMigrate,
		files: []string{"1_a.up.sql", "1_a.down.sql", "2_b.up.sql", "2_b.down.sql"},
		count: 1, want: []string{"3"},
	}, {
		name: "the version of a rollback file is taken", format: atlasmigrateimport.FormatGolangMigrate,
		files: []string{"2_b.up.sql", "3_c.down.sql"},
		count: 1, want: []string{"4"},
	}, {
		name: "two files of one plan", format: atlasmigrateimport.FormatGoose,
		files: []string{"1_a.sql", "2_b.sql"},
		count: 2, want: []string{"3", "4"},
	}, {
		name: "the width of the others stays", format: atlasmigrateimport.FormatGoose,
		files: []string{"0301_a.sql", "0399_b.sql", "README.md"},
		count: 1, want: []string{"20261225180000"},
	}, {
		name: "the width of the others stays behind a file that sorts after the time", format: atlasmigrateimport.FormatDBMate,
		files: []string{"3001_a.sql", "3099_b.sql"},
		count: 1, want: []string{"3100"},
	}, {
		name: "a version that is larger than the time and sorts in front of it", format: atlasmigrateimport.FormatGoose,
		files: []string{"10000000000000000_a.sql"},
		count: 1, want: []string{"10000000000000001"},
	}, {
		name: "Liquibase", format: atlasmigrateimport.FormatLiquibase,
		files: []string{"5_a.sql"},
		count: 1, want: []string{"6"},
	}, {
		name: "the second is taken", format: atlasmigrateimport.FormatGoose,
		files: []string{"20261225180000_a.sql"},
		count: 1, want: []string{"20261225180001"},
	}, {
		name: "a file with a later time, whose next second is another day", format: atlasmigrateimport.FormatGoose,
		files: []string{"20301231235959_a.sql"},
		count: 1, want: []string{"20310101000000"},
	}, {
		name: "Flyway, a split plan at an occupied second", format: atlasmigrateimport.FormatFlyway,
		files: []string{"V20261225180000__a.sql", "U20261225180000__a.sql"},
		count: 2, want: []string{"20261225180001", "20261225180002"},
	}, {
		name: "Flyway, a version the time runs behind", format: atlasmigrateimport.FormatFlyway,
		files: []string{"V1.9__a.sql", "R__view.sql"},
		count: 1, want: []string{"20261225180000"},
	}, {
		name: "Flyway compares the versions alone, so the time runs behind 2", format: atlasmigrateimport.FormatFlyway,
		files: []string{"V1__a.sql", "V2__b.sql"},
		count: 1, want: []string{"20261225180000"},
	}, {
		name: "Flyway, the next number behind a version with parts", format: atlasmigrateimport.FormatFlyway,
		files: []string{"V3.1__a.sql", "U3.2__b.sql"},
		count: 1, want: []string{"4"},
	}, {
		name: "Flyway, a file in a subdirectory", format: atlasmigrateimport.FormatFlyway,
		files: []string{"sub/V003__a.sql", "V001__b.sql"},
		count: 1, want: []string{"20261225180000"},
	}, {
		name: "Flyway, the highest version is in a subdirectory", format: atlasmigrateimport.FormatFlyway,
		files: []string{"sub/V303__a.sql", "V301__b.sql"},
		count: 1, want: []string{"304"},
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasmigrateimport.NextVersions(namedFiles(test.files), test.format, nextVersionStamp, test.count)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestNextVersions_FailurePath(t *testing.T) {
	const rest = "; give every version the same number of digits, or convert the directory with `migrate import`, which does so"
	tests := []struct {
		name    string
		format  atlasmigrateimport.Format
		files   []string
		count   int
		wantErr string
	}{{
		name: "10 sorts in front of 9", format: atlasmigrateimport.FormatGoose,
		files: []string{"8_a.sql", "9_b.sql"}, count: 1,
		wantErr: "no version for a new migration comes after 9_b.sql both as a number and in the order of the file names " +
			"(tried 20261225180000 and 10)" + rest,
	}, {
		name: "the second file of a plan does not fit", format: atlasmigrateimport.FormatGolangMigrate,
		files: []string{"8_a.up.sql"}, count: 2,
		wantErr: "no version for a new migration comes after 8_a.up.sql both as a number and in the order of the file names " +
			"(tried 20261225180000 and 9)" + rest,
	}, {
		name: "versions of several widths", format: atlasmigrateimport.FormatDBMate,
		files: []string{"1_a.sql", "2_b.sql", "10_c.sql"}, count: 1,
		wantErr: "no version for a new migration comes after 2_b.sql both as a number and in the order of the file names " +
			"(tried 20261225180000 and 11)" + rest,
	}, {
		name: "Flyway", format: atlasmigrateimport.FormatFlyway,
		files: []string{"V9__a.sql"}, count: 1,
		wantErr: "no version for a new migration comes after V9__a.sql both as a number and in the order of the file names " +
			"(tried 20261225180000 and 10)" + rest,
	}, {
		name: "a version no int64 holds", format: atlasmigrateimport.FormatFlyway,
		files: []string{"V30000000000000000000__a.sql"}, count: 1,
		wantErr: "no version for a new migration comes after V30000000000000000000__a.sql both as a number and in the order of the " +
			"file names (tried 20261225180000)" + rest,
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := atlasmigrateimport.NextVersions(namedFiles(test.files), test.format, nextVersionStamp, test.count)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.wantErr))
			c.Assert(got, qt.IsNil)
		})
	}
}
