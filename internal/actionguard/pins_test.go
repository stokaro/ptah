// Package actionguard checks the code selected by workflow and action manifests.
package actionguard_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"go.yaml.in/yaml/v3"
)

type step struct {
	Uses string `yaml:"uses"`
}

type job struct {
	Uses  string `yaml:"uses"`
	Steps []step `yaml:"steps"`
}

type manifest struct {
	Jobs map[string]job `yaml:"jobs"`
	Runs job            `yaml:"runs"`
}

var commit = regexp.MustCompile(`^[0-9a-fA-F]{40}$`)

func inspect(c *qt.C, path string, body []byte) (int, []string) {
	c.Helper()
	var document manifest
	c.Assert(yaml.Unmarshal(body, &document), qt.IsNil, qt.Commentf("%s", path))
	count := 0
	var findings []string
	check := func(value string) {
		value = strings.TrimSpace(value)
		if value == "" || strings.HasPrefix(value, "./") {
			return
		}
		count++
		_, revision, _ := strings.Cut(value, "@")
		if !commit.MatchString(revision) {
			findings = append(findings, fmt.Sprintf("%s uses %s", path, value))
		}
	}
	checkJob := func(item job) {
		check(item.Uses)
		for _, s := range item.Steps {
			check(s.Uses)
		}
	}
	for _, item := range document.Jobs {
		checkJob(item)
	}
	checkJob(document.Runs)
	return count, findings
}

func TestActionPins(t *testing.T) {
	c := qt.New(t)
	root := filepath.Join("..", "..")
	cmd := exec.CommandContext(t.Context(), "git", "ls-files", "-z", "--", ".github/workflows", ".github/actions")
	cmd.Dir = root
	paths, err := cmd.Output()
	c.Assert(err, qt.IsNil)
	var external int
	totals := make(map[bool]int)
	var findings []string
	for _, path := range actionManifests(string(paths)) {
		body, err := os.ReadFile(filepath.Join(root, path)) //#nosec G304 -- git supplies tracked manifest paths.
		c.Assert(err, qt.IsNil)
		count, issues := inspect(c, path, body)
		external += count
		totals[strings.HasPrefix(path, ".github/actions/")] += count
		findings = append(findings, issues...)
	}
	composite := totals[true]
	c.Assert(external >= 200 && composite > 0, qt.IsTrue, qt.Commentf("read %d external references, %d in actions", external, composite))
	c.Assert(findings, qt.HasLen, 0, qt.Commentf("Use full commit IDs. Keep the release tag in a comment."))
}

func TestInspectActionPins(t *testing.T) {
	c := qt.New(t)
	count, findings := inspect(c, "example.yml", []byte(`
jobs:
  call:
    uses: upstream/ci/.github/workflows/build.yml@main
  build:
    steps:
      - "uses": "actions/checkout@v7"
      - uses: ./local
      - run: 'echo "uses: example/foo@main"'
      - uses: upstream/tool/subdir@1234567890123456789012345678901234567890 # v4
runs:
  steps: [{uses: upstream/other@abcdef0}]
`))
	c.Assert(count, qt.Equals, 4)
	c.Assert(findings, qt.ContentEquals, []string{
		"example.yml uses upstream/ci/.github/workflows/build.yml@main",
		"example.yml uses actions/checkout@v7",
		"example.yml uses upstream/other@abcdef0",
	})
}

func actionManifests(paths string) []string {
	var manifests []string
	for path := range strings.SplitSeq(paths, "\x00") {
		ext := filepath.Ext(path)
		if ext == ".yml" || ext == ".yaml" {
			manifests = append(manifests, path)
		}
	}
	return manifests
}
