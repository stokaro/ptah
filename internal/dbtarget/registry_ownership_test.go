package dbtarget_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// An integration test that reads a database variable itself knows only the
// spellings whoever wrote it happened to list. Seven PostgreSQL helpers did,
// and a checkout configured with POSTGRES_TEST_URL -- a spelling this registry
// declares -- skipped all seven while reporting passing packages
// (stokaro/ptah#1541). A skip reads as a pass, so nothing was red.
//
// The names come from the registry rather than from a list here, so a synonym
// added there is covered without anyone remembering to add it twice. A read of
// an address variable the registry does not declare is reported too: a server
// a test needs is an engine there, or the test reads an address no other test
// and no gate over the workflow knows.
func TestNoIntegrationTestReadsARegistryVariableDirectly(t *testing.T) {
	c := qt.New(t)
	files := integrationTestFiles(c)
	// A scanner that selects nothing is also green, and that is the failure
	// this gate is most likely to develop.
	c.Assert(len(files) > 100, qt.IsTrue, qt.Commentf("scanned %d files", len(files)))

	offenders := readsAddressVariable(c, files, registryVariables())

	c.Assert(offenders, qt.HasLen, 0)
}

// The gate has to see a violation to be worth anything, so the same scan is
// pointed at files that commit one, and at the read it deliberately allows.
func TestNoIntegrationTestReadsARegistryVariableDirectlySelfTest(t *testing.T) {
	for _, test := range []struct {
		name, source  string
		wantOffenders int
	}{
		{name: "a registry variable through Getenv", source: `os.Getenv("POSTGRES_TEST_DSN")`, wantOffenders: 1},
		{name: "a registry variable through LookupEnv", source: `os.LookupEnv("CLICKHOUSE_24_10_TEST_URL")`, wantOffenders: 1},
		{name: "an address outside the registry", source: `os.LookupEnv("PTAH_CLICKHOUSE_REALM_TEST_URL")`, wantOffenders: 1},
		{name: "a driver address outside the registry", source: `os.Getenv("ANOTHER_TEST_DSN")`, wantOffenders: 1},
		{name: "the reference dev database", source: `os.Getenv("PTAH_ATLAS_REFERENCE_POSTGRES_DEV_URL")`, wantOffenders: 0},
		{name: "a variable that names no address", source: `os.Getenv("PTAH_OCI_TEST_REGISTRY")`, wantOffenders: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			planted := filepath.Join(c.TempDir(), "planted_live_test.go")
			source := "package x\n\nfunc f() { _ = " + test.source + " }\n"
			c.Assert(os.WriteFile(planted, []byte(source), 0o600), qt.IsNil)

			offenders := readsAddressVariable(c, []string{planted}, registryVariables())

			c.Assert(offenders, qt.HasLen, test.wantOffenders)
		})
	}
}

// Every engine the package declares is one Engines returns, so the gates that
// enumerate engines know every variable. The engines are numbered from zero
// without a gap, and the first number with no variable is past the last one.
func TestEnginesListsEveryDeclaredEngine(t *testing.T) {
	c := qt.New(t)
	var declared []dbtarget.Engine
	for engine := dbtarget.Engine(0); dbtarget.Variables(engine) != nil; engine++ {
		declared = append(declared, engine)
	}

	c.Assert(dbtarget.Engines(), qt.DeepEquals, declared)
}

func registryVariables() []string {
	var names []string
	for _, engine := range dbtarget.Engines() {
		names = append(names, dbtarget.Variables(engine)...)
	}
	return names
}

// separateAddresses are the address variables an integration test may read
// although the registry does not declare them, each with the reason.
var separateAddresses = []string{
	// The dev database the pinned Atlas binary runs against in the reference
	// conformance tests. It is the reference's, not a server a Ptah test
	// connects to, and it is set only where the reference runs.
	"PTAH_ATLAS_REFERENCE_POSTGRES_DEV_URL",
}

// environmentRead matches a read of an environment variable named by a
// literal, capturing the name.
var environmentRead = regexp.MustCompile(`os\.(?:Getenv|LookupEnv)\("([A-Za-z0-9_]+)"\)`)

// readsAddressVariable reports the files that read a database address from
// the environment themselves. A line is reported when it names a registry
// variable beside an environment read, or when it reads, by a literal name, a
// variable whose name ends in _URL or _DSN that the registry does not declare
// and [separateAddresses] does not list. It looks for the read rather than for
// the name alone, because a test may mention a variable in a comment or set
// one for a subprocess it launches.
func readsAddressVariable(c *qt.C, files, names []string) []string {
	c.Helper()
	var offenders []string
	for _, path := range files {
		contents, err := os.ReadFile(path)
		c.Assert(err, qt.IsNil)
		for line := range strings.SplitSeq(string(contents), "\n") {
			offenders = appendIfDirectRead(offenders, path, line, names)
		}
	}
	return offenders
}

func appendIfDirectRead(offenders []string, path, line string, names []string) []string {
	if !strings.Contains(line, "os.Getenv(") && !strings.Contains(line, "os.LookupEnv(") {
		return offenders
	}
	for _, name := range names {
		if strings.Contains(line, `"`+name+`"`) {
			return append(offenders, path+": "+strings.TrimSpace(line))
		}
	}
	for _, match := range environmentRead.FindAllStringSubmatch(line, -1) {
		name := match[1]
		if (strings.HasSuffix(name, "_URL") || strings.HasSuffix(name, "_DSN")) && !slices.Contains(separateAddresses, name) {
			return append(offenders, path+": "+strings.TrimSpace(line))
		}
	}
	return offenders
}

// integrationTestFiles lists the test sources under integration/.
//
// It walks that subtree rather than the repository root on purpose: a linked
// git worktree parked under the repository is an ordinary directory to a walk,
// and walking from the root judges every checkout sharing the parent. Nothing
// parks a worktree inside integration/.
func integrationTestFiles(c *qt.C) []string {
	c.Helper()
	var files []string
	root := filepath.Join(repositoryRoot(c), "integration")
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		files = append(files, path)
		return nil
	})
	c.Assert(err, qt.IsNil)
	return files
}

func repositoryRoot(c *qt.C) string {
	c.Helper()
	wd, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	// The test runs in internal/dbtarget.
	root := filepath.Dir(filepath.Dir(wd))
	_, err = os.Stat(filepath.Join(root, "go.mod"))
	c.Assert(err, qt.IsNil)
	return root
}
