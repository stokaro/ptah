package atlasmigrateimport_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/migration/migrationfile"
)

// checksumsBySource returns the checksums a revision row may hold, by the name of
// the source file.
func checksumsBySource(c *qt.C, loaded *atlasmigrateimport.Loaded, checksums map[int64]string) map[string]string {
	c.Helper()
	bySource := make(map[string]string)
	for _, entry := range loaded.Entries {
		file, err := migrationfile.ParseAtlasFileName(entry.Name)
		c.Assert(err, qt.IsNil)
		if hash, ok := checksums[file.Version]; ok {
			bySource[entry.Source] = hash
		}
	}
	return bySource
}

// TestLoadedSourceChecksums_HappyPath pins that each converted migration carries
// the hash the atlas.sum of its source directory records for its file, verbatim.
// That hash chains over the files before it, so nothing computed from one
// converted file can stand for it.
func TestLoadedSourceChecksums_HappyPath(t *testing.T) {
	const (
		first  = "h1:ypeBEsobvcr6wjGzmiPcTaeG7/gUfE5yuYB3ha/uSLs="
		second = "h1:PiPoFgA5WUoziU9lZOGxNIu9egCI1CxKy3PurtWcAJ0="
		total  = "h1:K2TG2a/Yo07Q2/NffeFxqIJaUNn0LwXpj+Kxrd8Aq0Q=\n"
	)
	tests := []struct {
		name   string
		format atlasmigrateimport.Format
		files  map[string]string
		want   map[string]string
	}{{
		name:   "golang-migrate, whose sum leaves the down file out",
		format: atlasmigrateimport.FormatGolangMigrate,
		files:  map[string]string{"1_a.up.sql": "SELECT 1;\n", "1_a.down.sql": "SELECT 0;\n", "2_b.up.sql": "SELECT 2;\n", "atlas.sum": total + "1_a.up.sql " + first + "\n2_b.up.sql " + second + "\n"},
		want:   map[string]string{"1_a.up.sql": first, "2_b.up.sql": second},
	}, {
		name:   "Goose",
		format: atlasmigrateimport.FormatGoose,
		files:  map[string]string{"1_a.sql": "-- +goose Up\nSELECT 1;\n", "2_b.sql": "-- +goose Up\nSELECT 2;\n", "atlas.sum": total + "1_a.sql " + first + "\n2_b.sql " + second + "\n"},
		want:   map[string]string{"1_a.sql": first, "2_b.sql": second},
	}, {
		name:   "dbmate",
		format: atlasmigrateimport.FormatDBMate,
		files:  map[string]string{"1_a.sql": "-- migrate:up\nSELECT 1;\n", "2_b.sql": "-- migrate:up\nSELECT 2;\n", "atlas.sum": total + "1_a.sql " + first + "\n2_b.sql " + second + "\n"},
		want:   map[string]string{"1_a.sql": first, "2_b.sql": second},
	}, {
		name:   "Liquibase",
		format: atlasmigrateimport.FormatLiquibase,
		files: map[string]string{
			"1_a.sql":   "--liquibase formatted sql\n--changeset a:1\nSELECT 1;\n",
			"2_b.sql":   "--liquibase formatted sql\n--changeset a:2\nSELECT 2;\n",
			"atlas.sum": total + "1_a.sql " + first + "\n2_b.sql " + second + "\n",
		},
		want: map[string]string{"1_a.sql": first, "2_b.sql": second},
	}, {
		name:   "Flyway",
		format: atlasmigrateimport.FormatFlyway,
		files:  map[string]string{"V1__a.sql": "SELECT 1;\n", "V1.5__half.sql": "SELECT 2;\n", "atlas.sum": total + "V1__a.sql " + first + "\nV1.5__half.sql " + second + "\n"},
		want:   map[string]string{"V1__a.sql": first, "V1.5__half.sql": second},
	}, {
		name:   "a zero-padded Flyway version",
		format: atlasmigrateimport.FormatFlyway,
		files:  map[string]string{"V01__a.sql": "SELECT 1;\n", "V2__b.sql": "SELECT 2;\n", "atlas.sum": total + "V01__a.sql " + first + "\nV2__b.sql " + second + "\n"},
		want:   map[string]string{"V01__a.sql": first, "V2__b.sql": second},
	}, {
		name:   "a file the sum does not cover",
		format: atlasmigrateimport.FormatFlyway,
		files:  map[string]string{"V1__a.sql": "SELECT 1;\n", "V2__b.sql": "SELECT 2;\n", "atlas.sum": total + "V1__a.sql " + first + "\n"},
		want:   map[string]string{"V1__a.sql": first},
	}, {
		name:   "a directory without a sum",
		format: atlasmigrateimport.FormatGoose,
		files:  map[string]string{"1_a.sql": "-- +goose Up\nSELECT 1;\n"},
		want:   make(map[string]string),
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{}
			for name, data := range test.files {
				fsys[name] = &fstest.MapFile{Data: []byte(data)}
			}
			loaded, err := atlasmigrateimport.LoadFS(fsys, "migrations", test.format)
			c.Assert(err, qt.IsNil)

			checksums, err := loaded.SourceChecksums(fsys)

			c.Assert(err, qt.IsNil)
			c.Assert(checksumsBySource(c, loaded, checksums), qt.DeepEquals, test.want)
		})
	}
}

// TestLoadedRevisionSources_HappyPath pins the text a revision row vouches for: the
// up SQL as the source file writes it, for each migration the conversion changes,
// and no entry for one it copies.
func TestLoadedRevisionSources_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		format atlasmigrateimport.Format
		file   string
		data   string
		want   map[int64]string
	}{{
		name:   "a statement block that ends without a semicolon",
		format: atlasmigrateimport.FormatGoose,
		file:   "1_a.sql",
		data:   "-- +goose Up\n-- +goose StatementBegin\nSELECT 1\n-- +goose StatementEnd\n",
		want:   map[int64]string{1: "SELECT 1\n"},
	}, {
		name:   "a dbmate file that runs outside a transaction",
		format: atlasmigrateimport.FormatDBMate,
		file:   "1_a.sql",
		data:   "-- migrate:up transaction:false\nSELECT 1;\n",
		want:   map[int64]string{1: "SELECT 1;\n"},
	}, {
		name:   "a file the conversion copies",
		format: atlasmigrateimport.FormatGolangMigrate,
		file:   "1_a.up.sql",
		data:   "SELECT 1;\n",
		want:   make(map[int64]string),
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			loaded, err := atlasmigrateimport.LoadFS(
				fstest.MapFS{test.file: &fstest.MapFile{Data: []byte(test.data)}}, "migrations", test.format)
			c.Assert(err, qt.IsNil)

			sources, err := loaded.RevisionSources()

			c.Assert(err, qt.IsNil)
			c.Assert(sources, qt.DeepEquals, test.want)
		})
	}
}
