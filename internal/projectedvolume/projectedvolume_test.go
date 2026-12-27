package projectedvolume_test

import (
	"io/fs"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/projectedvolume"
)

func TestVisible_HappyPathPinsMountedKeysToOneGeneration(t *testing.T) {
	c := qt.New(t)
	const old = "..2026_12_24_00_00_00.123"
	const next = "..2026_12_25_00_00_00.456"
	const key = "nested/key.sql"
	mounted := fstest.MapFS{
		"..data":         {Mode: fs.ModeSymlink, Data: []byte(old)},
		"nested":         {Mode: fs.ModeSymlink, Data: []byte("..data/nested")},
		old + "/" + key:  {Data: []byte("previous")},
		next + "/" + key: {Data: []byte("current")},
	}

	first, err := projectedvolume.Visible(mounted)
	c.Assert(err, qt.IsNil)
	mounted["..data"] = &fstest.MapFile{Mode: fs.ModeSymlink, Data: []byte(next)}
	second, err := projectedvolume.Visible(mounted)
	c.Assert(err, qt.IsNil)

	published, err := fs.ReadDir(first, ".")
	c.Assert(err, qt.IsNil)
	c.Assert(published, qt.HasLen, 1)
	c.Assert(published[0].Name(), qt.Equals, "nested")
	c.Assert(published[0].IsDir(), qt.IsTrue)
	before, err := fs.ReadFile(first, key)
	c.Assert(err, qt.IsNil)
	c.Assert(string(before), qt.Equals, "previous")
	after, err := fs.ReadFile(second, key)
	c.Assert(err, qt.IsNil)
	c.Assert(string(after), qt.Equals, "current")
}

func TestVisible_FailurePathRejectsAnUnpublishedKey(t *testing.T) {
	c := qt.New(t)
	const generation = "..2026_12_25_00_00_00.456"
	mounted := fstest.MapFS{
		"..data":                   {Mode: fs.ModeSymlink, Data: []byte(generation)},
		generation + "/schema.sql": {Data: []byte("CREATE TABLE a (id INTEGER);")},
	}

	view, err := projectedvolume.Visible(mounted)

	c.Assert(err, qt.ErrorMatches, "projected volume entry \"schema.sql\" is not published")
	c.Assert(view, qt.IsNil)
}

func TestVisible_HappyPathKeepsTimestampDirectoriesWithoutMountedMarker(t *testing.T) {
	c := qt.New(t)
	const directory = "..2026_12_25_00_00_00.456"
	ordinary := fstest.MapFS{
		directory + "/ordinary.sql": {Data: []byte("CREATE TABLE a (id INTEGER);")},
		"..data":                    {Mode: fs.ModeSymlink, Data: []byte("other")},
		"other/notes":               {},
	}

	view, err := projectedvolume.Visible(ordinary)
	c.Assert(err, qt.IsNil)
	entries, err := fs.ReadDir(view, ".")
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 3)
	c.Assert(entries[0].Name(), qt.Equals, directory)
}
