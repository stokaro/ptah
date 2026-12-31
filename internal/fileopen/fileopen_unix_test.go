//go:build unix

package fileopen_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/fileopen"
)

// standInOpener puts a program in front of the desktop's opener. The program
// writes a "started" file, takes a moment as a real opener does, and writes an
// "opened" file. The returned directory holds both files.
//
// It carries the name of the opener on every Unix, so the test does not need
// to know which one this platform starts.
func standInOpener(c *qt.C) string {
	dir := c.TempDir()
	script := "#!/bin/sh\n" +
		": > '" + dir + "/started'\n" +
		"sleep 0.3\n" +
		": > '" + dir + "/opened'\n"
	for _, name := range []string{"open", "xdg-open"} {
		// #nosec G306 -- the stand-in has to be executable, in the test's own directory
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(script), 0o700), qt.IsNil)
	}
	c.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	c.Setenv("CI", "")
	c.Setenv("DISPLAY", ":0")
	return dir
}

// appears reports whether path exists before the limit runs out.
func appears(path string) bool {
	for range 200 {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

// A command cancels its context as it ends. The opener is still working at that
// moment, and a signal to it means that no window appears while the run has
// already reported success.
func TestOpen_TheEndOfTheCommandDoesNotEndTheOpener(t *testing.T) {
	c := qt.New(t)
	dir := standInOpener(c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := fileopen.Open(ctx, filepath.Join(dir, "erd.html"), fileopen.Options{})
	c.Assert(result, qt.Equals, fileopen.Result{Opened: true})
	c.Assert(appears(filepath.Join(dir, "started")), qt.IsTrue)
	cancel()

	c.Assert(appears(filepath.Join(dir, "opened")), qt.IsTrue)
}

func TestOpen_ACanceledCommandStartsNoOpener(t *testing.T) {
	c := qt.New(t)
	dir := standInOpener(c)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result := fileopen.Open(ctx, filepath.Join(dir, "erd.html"), fileopen.Options{})

	c.Assert(result, qt.Equals, fileopen.Result{Reason: "the command was canceled"})
	_, err := os.Stat(filepath.Join(dir, "started"))
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}
