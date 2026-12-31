package oci_test

import (
	"bytes"
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/oci"
	"ptah.run/internal/ociartifact"
)

const (
	lintReport = `{"findings":[]}`
	planReport = `{"statements":[]}`
	planNotes  = `reviewed`
)

// reportedLayout writes an artifact into an image layout, attaches a lint
// report and a plan report to it, and returns the reference and the digest of
// each report.
func reportedLayout(c *qt.C) (reference, lintDigest, planDigest string) {
	ctx := c.Context()
	reference = ociartifact.LayoutScheme + filepath.Join(c.TempDir(), "layout") + ":v1"
	_, err := ociartifact.Push(ctx, reference,
		fstest.MapFS{"0001.sql": {Data: []byte("CREATE TABLE users (id INTEGER);\n")}},
		ociartifact.PushOptions{ArtifactType: ociartifact.MigrationArtifactType})
	c.Assert(err, qt.IsNil)
	lint, err := ociartifact.Attach(ctx, reference,
		fstest.MapFS{"lint.json": {Data: []byte(lintReport)}},
		ociartifact.AttachmentOptions{ArtifactType: ociartifact.LintArtifactType})
	c.Assert(err, qt.IsNil)
	plan, err := ociartifact.Attach(ctx, reference,
		fstest.MapFS{"plan.json": {Data: []byte(planReport)}, "notes.txt": {Data: []byte(planNotes)}},
		ociartifact.AttachmentOptions{ArtifactType: ociartifact.PlanArtifactType})
	c.Assert(err, qt.IsNil)
	return reference, lint.Descriptor.Digest.String(), plan.Descriptor.Digest.String()
}

func runFetch(c *qt.C, args ...string) (string, error) {
	var stdout bytes.Buffer
	cmd := oci.NewCommand()
	cmd.SetOut(&stdout)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs(append([]string{"fetch"}, args...))
	err := cmd.ExecuteContext(c.Context())
	return stdout.String(), err
}

// A report that travels with its artifact in a directory is read from that
// directory, with the selection rules of a registry.
func TestFetch_ImageLayout_HappyPath(t *testing.T) {
	reference, lintDigest, planDigest := reportedLayout(qt.New(t))
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "by type", args: []string{reference, "--type", "lint"}, want: lintReport + "\n"},
		{name: "by digest", args: []string{reference, "--digest", lintDigest}, want: lintReport + "\n"},
		{name: "by digest and file", args: []string{reference, "--digest", planDigest, "--file", "notes.txt"}, want: planNotes + "\n"},
		{name: "by type and file", args: []string{reference, "--type", "plan", "--file", "plan.json"}, want: planReport + "\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			out, err := runFetch(c, test.args...)

			c.Assert(err, qt.IsNil)
			c.Assert(out, qt.Equals, test.want)
		})
	}
}

func TestFetch_ImageLayout_FailurePath(t *testing.T) {
	reference, lintDigest, _ := reportedLayout(qt.New(t))
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "several candidates", args: []string{reference},
			want: `(?s).* has 2 attached referrers and this command does not choose between them.*`},
		{name: "several files", args: []string{reference, "--type", "plan"},
			want: `referrer sha256:.* carries 2 files and this command does not choose between them.*`},
		{name: "a digest of another type", args: []string{reference, "--type", "plan", "--digest", lintDigest},
			want: `.* has no plan referrer with digest sha256:.*`},
		{name: "a type nothing has", args: []string{reference, "--type", "deployment"},
			want: `.* has no deployment referrer to fetch`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			out, err := runFetch(c, test.args...)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(out, qt.Equals, "")
		})
	}
}
