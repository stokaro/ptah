package dataset_test

import (
	"archive/zip"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"

	"ptah.run/migration/internal/dataset"
)

func TestDatasetSnapshotPinsInput_HappyPath(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "dataset.zip")
	writeDatasetSnapshot(c, path, "7")
	pin, err := dataset.PinSnapshot(c.Context(), path)
	c.Assert(err, qt.IsNil)

	opened, err := dataset.ReopenSource(c.Context(), pin)

	c.Assert(err, qt.IsNil)
	c.Assert(opened.TableNames(), qt.DeepEquals, []string{"orders"})
	writeDatasetSnapshot(c, path, "8")

	_, err = dataset.ReopenSource(c.Context(), pin)

	c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
	c.Assert(err, qt.ErrorMatches, ".*snapshot changed after the run validated it")
}

// TestPinSnapshot_FilesOverTheirCommonCeiling pins a snapshot of under 1 MiB.
// Two of its tables read one archive entry, a file at the ceiling of one file:
// it counts uncompressed and once for each table, so the two fill the ceiling
// the tables share. The third table reads a few bytes and is refused.
func TestPinSnapshot_FilesOverTheirCommonCeiling(t *testing.T) {
	c := qt.New(t)
	const header = "note\n"
	c.Assert(2*dataset.MaxFileBytes, qt.Equals, dataset.MaxManifestFileBytes)
	path := filepath.Join(c.TempDir(), "dataset.zip")
	writeSnapshot(c, path, map[string]string{
		"dataset.yaml": "tables:\n  - {table: a, csv: full.csv}\n  - {table: b, csv: full.csv}\n  - {table: c, csv: small.csv}\n",
		"full.csv":     header + strings.Repeat("x", int(dataset.MaxFileBytes)-len(header)),
		"small.csv":    "id\n1\n",
	})
	info, err := os.Stat(path)
	c.Assert(err, qt.IsNil)
	c.Assert(info.Size() < 1<<20, qt.IsTrue, qt.Commentf("the snapshot is %d bytes", info.Size()))

	pin, err := dataset.PinSnapshot(c.Context(), path)

	c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
	c.Assert(err, qt.ErrorMatches, `.*dataset.zip: table c: csv small.csv: the tables read more than 134217728 bytes of files together`)
	c.Assert(pin, qt.CmpEquals(cmp.AllowUnexported(dataset.Pin{})), dataset.Pin{})
}

func writeDatasetSnapshot(c *qt.C, path, id string) {
	c.Helper()
	writeSnapshot(c, path, map[string]string{
		"dataset.yaml": "seed: 8\ntables:\n  - table: orders\n    csv: orders.csv\n",
		"orders.csv":   "id\n" + id + "\n",
	})
}

// writeSnapshot writes files into a ZIP archive at path.
func writeSnapshot(c *qt.C, path string, files map[string]string) {
	c.Helper()
	file, err := os.Create(path)
	c.Assert(err, qt.IsNil)
	archive := zip.NewWriter(file)
	for _, name := range slices.Sorted(maps.Keys(files)) {
		entry, err := archive.Create(name)
		c.Assert(err, qt.IsNil)
		_, err = entry.Write([]byte(files[name]))
		c.Assert(err, qt.IsNil)
	}
	c.Assert(archive.Close(), qt.IsNil)
	c.Assert(file.Close(), qt.IsNil)
}
