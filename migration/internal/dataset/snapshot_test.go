package dataset_test

import (
	"archive/zip"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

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

func writeDatasetSnapshot(c *qt.C, path, id string) {
	c.Helper()
	file, err := os.Create(path)
	c.Assert(err, qt.IsNil)
	archive := zip.NewWriter(file)
	manifest, err := archive.Create("dataset.yaml")
	c.Assert(err, qt.IsNil)
	_, err = manifest.Write([]byte("seed: 8\ntables:\n  - table: orders\n    csv: orders.csv\n"))
	c.Assert(err, qt.IsNil)
	csv, err := archive.Create("orders.csv")
	c.Assert(err, qt.IsNil)
	_, err = csv.Write([]byte("id\n" + id + "\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(archive.Close(), qt.IsNil)
	c.Assert(file.Close(), qt.IsNil)
}
