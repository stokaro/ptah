package envboolguard_test

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	// Importing the owners is what populates the registry the enumeration check
	// reads back. A package left out here contributes no declarations, so its
	// variables would look unclassified rather than boolean -- which is the
	// direction that fails loudly instead of passing quietly.
	"ptah.run/internal/atlascompatpolicy"
	_ "ptah.run/internal/atlasfilter"         // links its PTAH_* declarations into the registry
	_ "ptah.run/internal/atlashclrender"      // links its PTAH_* declarations into the registry
	_ "ptah.run/internal/atlassource"         // links its PTAH_* declarations into the registry
	_ "ptah.run/internal/cli/atlas"           // links its PTAH_* declarations into the registry
	_ "ptah.run/internal/cli/internal/editor" // links its PTAH_* declarations into the registry
	"ptah.run/internal/envbool"
	_ "ptah.run/internal/migrationintegrity" // links its PTAH_* declarations into the registry
	_ "ptah.run/internal/pgreservedrole"     // links its PTAH_* declarations into the registry
	_ "ptah.run/internal/rolescope"          // links its PTAH_* declarations into the registry
	"ptah.run/internal/sourceguard"
	_ "ptah.run/internal/sqlitevirtual" // links its PTAH_* declarations into the registry
	_ "ptah.run/migration/migrator"     // links its PTAH_* declarations into the registry
)

// nonBooleanPtahVars is the ONLY hand-written list in this file: the `PTAH_*`
// names that carry something other than a boolean.
//
// A new entry here is a deliberate statement, which is the point. A boolean
// variable added without going through the shared package appears in neither
// this list nor the registry and fails TestEveryPtahVariableIsClassified with
// its own name in the message.
//
// Only names the scan can actually see belong here. Test-only probe names do
// not, because the scan skips `_test.go` files: an entry for one would be a
// claim about the tree that nothing checks.
var nonBooleanPtahVars = []string{
	// The pinned Atlas community binary the conformance tests measure against.
	// Two spellings, because the rename in stokaro/ptah#1887 honors the old one
	// so a checkout configured before it keeps working -- and both have to be
	// classified, or this guard reports the compatibility as an oversight.
	"PTAH_ANNOTATION_FORMAT",                 // no command reads it; a run names it as without effect
	"PTAH_ASSIST_CONFIG",                     // path to the operator's Ptah Assist provider profiles
	"PTAH_ASSIST_MODEL",                      // model identifier for a profile that states none
	"PTAH_ASSIST_PROFILE",                    // provider profile to use when nothing else selects one
	"PTAH_ATLAS_REFERENCE",                   // path to the pinned Atlas CE binary
	"PTAH_ATLAS_REGISTRY",                    // OCI namespace an atlas:// reference resolves against
	"PTAH_CURRENT_VERSION",                   // migration version, passed to preflight hooks
	"PTAH_CURRENT_VERSION_KEY",               // migration version key, passed to preflight hooks
	"PTAH_DB_URL",                            // database URL
	"PTAH_DIALECT",                           // dialect name
	"PTAH_DIR",                               // migration directory URL
	"PTAH_FIXTURE_HOST_SECRET",               // test-provider secret used to prove environment isolation
	"PTAH_FIXTURE_LINT_RULES",                // test-provider lint rule catalog, as JSON
	"PTAH_FIXTURE_OMITTED",                   // test-provider features left out of its description, comma-separated
	"PTAH_FIXTURE_PID_FILE",                  // test-provider process identity output path
	"PTAH_FIXTURE_REFUSED_STORES",            // test-provider stores whose preparation it refuses, comma-separated
	"PTAH_FIXTURE_STARTUP_DELAY",             // test-provider delay before its handshake, a duration
	"PTAH_FORMAT",                            // Go template of ptah-compat; a native run names it as without effect
	"PTAH_GIT_PASSWORD",                      // Git password or token for a git+https pull, used with PTAH_GIT_USERNAME
	"PTAH_GIT_SSH_KEY_FILE",                  // file of the unencrypted key a git+ssh pull authenticates with
	"PTAH_GIT_USERNAME",                      // Git username for a git+https pull
	"PTAH_HTTPS_PASSWORD",                    // password for an https:// pull, used with PTAH_HTTPS_USERNAME
	"PTAH_HTTPS_TOKEN",                       // Bearer token for an https:// pull
	"PTAH_HTTPS_USERNAME",                    // username for an https:// pull
	"PTAH_JSON",                              // no command reads it; a native run names it as without effect
	"PTAH_LOG_FORMAT",                        // log format name
	"PTAH_LOG_LEVEL",                         // log level name
	"PTAH_MIGRATIONS_DIR",                    // native migration directory path
	"PTAH_RETAIN_CLICKHOUSE_PROFILE_SETTING", // names of profile settings for a compatibility replay
	"PTAH_LOCKS",                             // Oracle lock table identifier in SQL
	"PTAH_MIGRATIONS_ENGINE",                 // storage engine for the revision table (ClickHouse)
	"PTAH_OCI_BUILD_RUN",                     // build identifier recorded on a published artifact
	"PTAH_OCI_CA_FILE",                       // PEM bundle trusted in addition to the system roots
	"PTAH_OCI_CLIENT_CERT",                   // mutual-TLS client certificate
	"PTAH_OCI_CLIENT_KEY",                    // mutual-TLS client key
	"PTAH_OCI_CONFIG",                        // path to Ptah's own registry credential file
	// The value is `file`, not a boolean: a keychain, a file, and any store
	// added later are more than two answers, and a boolean would have to be
	// renamed the first time a third appears.
	"PTAH_OCI_CREDENTIAL_STORE", // `file` keeps the credential out of the platform keychain
	"PTAH_OCI_PASSWORD",         // registry password, used with PTAH_OCI_USERNAME
	"PTAH_OCI_REGISTRY",         // registry host the environment credential is scoped to
	"PTAH_OCI_REFERRER_POLICY",  // referrer publish policy: auto, api, required-api, tag
	"PTAH_OCI_REVISION",         // commit recorded on a published artifact
	"PTAH_OCI_SOURCE",           // repository recorded on a published artifact
	"PTAH_OCI_TOKEN",            // registry identity token, used on its own
	"PTAH_OCI_USERNAME",         // registry username
	"PTAH_OUT",                  // no command reads it; a run names it as without effect
	"PTAH_OUT_DIR",              // no command reads it; a run names it as without effect
	"PTAH_OUTPUT",               // path of a result, named in the note of a variable without effect
	"PTAH_PLAN",                 // path to a saved schema plan
	"PTAH_PROVIDER_CONFIG",      // provider manifest path read by the compatibility surface only
	"PTAH_PROVIDER_",            // reserved bootstrap namespace checked against explicit environment entries
	"PTAH_PROVIDER_BOOTSTRAP",   // experimental protocol bootstrap cookie
	"PTAH_PROVIDER_PARENT_PID",  // parent process identity for provider lifetime monitoring
	"PTAH_REPORT",               // report format of the ptah-compat test verbs; a native run names it as without effect
	"PTAH_RUNNER",               // runner name, the twin of --runner
	"PTAH_SEEDS_DIR",            // seed directory, named in the note of a variable without effect
	"PTAH_SEED_DIR",             // no command reads it; a run names it as without effect
	"PTAH_SQLSERVER_TEST_URL",   // SQL Server address for the live test contour
	"PTAH_TARGET_VERSION",       // migration version, passed to preflight hooks
	"PTAH_TARGET_VERSION_KEY",   // migration version key, passed to preflight hooks
	"PTAH_TO_TAG",               // tag name, an Atlas capability Ptah refuses
	"PTAH_URL",                  // database URL, the twin of the compatibility surface's --url
	"PTAH_VAR",                  // repeatable name=value assignment
	"PTAH_VISUALIZATION_FORMAT", // no command reads it; a native run names it as without effect

	// The reference tests' realm-scoped PostgreSQL dev database, an engine
	// internal/dbtarget declares, so its name is in a file the scan reads.
	"PTAH_ATLAS_REFERENCE_POSTGRES_REALM_DEV_URL", // dev database address with no search_path

	// The provider SDK's conformance command reads its live addresses from
	// the environment, so that a credential in one never reaches a process
	// list.
	"PTAH_CONFORMANCE_ADDRESS",            // database the suite may change
	"PTAH_CONFORMANCE_CREDENTIAL_ADDRESS", // address carrying the suite's canary as its credential

	// `ptah-compat migrate diff` registers no --exclude flag, so its exclusion
	// has a variable of its own rather than a flag twin.
	"PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE", // selectors to exclude, comma-separated
	"PTAH_ATLAS_MIGRATE_DIFF_INCLUDE", // selectors to keep, comma-separated

	// `ptah-compat security scan` registers none of the scan's own options as
	// flags, so its help names the variables of `ptah db vulnerabilities` that
	// carry them.
	"PTAH_ADVISORIES",      // local advisory snapshot JSON file
	"PTAH_ADVISORY_SOURCE", // where the scan reads reviewed advisory snapshots
	"PTAH_DEPLOYMENT",      // who patches the server: self-managed or managed
	"PTAH_FAIL_ON",         // CI failure policy name
	"PTAH_FAIL_SEVERITY",   // lowest severity a finding needs to fail the run
	"PTAH_IGNORE",          // advisory identifiers recorded as suppressed
	"PTAH_MIN_SEVERITY",    // lowest severity reported
	"PTAH_SUPPRESSIONS",    // suppression file path
}

// ptahVarPattern finds a variable name anywhere inside a string literal, so
// `"PTAH_DB_URL="` and "`PTAH_ATLAS_LINT_ALL_VERSIONS=1`" are both recognized
// as naming their variable. A bare `"PTAH_"` prefix used for name construction
// matches nothing, which is correct: it names no variable.
var ptahVarPattern = regexp.MustCompile(`PTAH_[A-Z0-9]+[A-Z0-9_]*`)

// booleanLiterals are the values a hand-rolled truthiness test compares against.
// `""` is deliberately absent: comparing an environment value with the empty
// string is a presence test, not a boolean parse, and several non-boolean
// variables legitimately do it.
var booleanLiterals = []string{
	"0", "1", "f", "F", "false", "False", "FALSE", "t", "T", "true", "True", "TRUE",
}

// TestNoDirectBooleanEnvironmentParsing is the shape guard.
//
// A function that reads the environment AND parses a boolean is the pattern
// this change removed, whichever way the two are spelled -- nested in one
// expression, or split across a `LookupEnv` and a later `ParseBool` the way the
// three already-strict readers spelled it. Both forms are one function, so one
// rule catches both.
func TestNoDirectBooleanEnvironmentParsing(t *testing.T) {
	c := qt.New(t)
	root := repositoryRoot(c)

	var violations []string
	for _, path := range goSourceFiles(c, root) {
		violations = append(violations, scanFile(c, root, path)...)
	}

	c.Assert(violations, qt.HasLen, 0, qt.Commentf(
		"route the read through ptah.run/internal/envbool instead:\n%s",
		strings.Join(violations, "\n")))
}

// TestGuardCatchesTheShapesItClaimsTo is the guard's own control.
//
// A scanner that selected nothing would pass TestNoDirectBooleanEnvironmentParsing
// on any tree at all, including the one this change started from. Each fixture
// is a shape the guard has to reject, and the last one is a shape it must NOT
// reject -- a non-boolean variable compared with the empty string, which is how
// several string variables legitimately test for presence.
func TestGuardCatchesTheShapesItClaimsTo(t *testing.T) {
	tests := []struct {
		name   string
		source string
		want   int
	}{
		{
			name: "the nested form",
			source: `package p

import (
	"os"
	"strconv"
)

func Allowed() bool {
	v, err := strconv.ParseBool(os.Getenv("PTAH_ENVBOOLGUARD_PROBE"))
	return err == nil && v
}
`,
			want: 1,
		},
		{
			name: "the split form",
			source: `package p

import (
	"os"
	"strconv"
)

func Allowed() (bool, error) {
	value, ok := os.LookupEnv("PTAH_ENVBOOLGUARD_PROBE")
	if !ok {
		return false, nil
	}
	return strconv.ParseBool(value)
}
`,
			want: 1,
		},
		{
			name: "a manual truthiness test",
			source: `package p

import "os"

func Allowed() bool {
	return os.Getenv("PTAH_ENVBOOLGUARD_PROBE") == "1"
}
`,
			want: 1,
		},
		{
			// Two comparisons, two reports: the guard names every offending
			// expression rather than the first one, so a partial fix stays red.
			name: "a manual truthiness test through a local",
			source: `package p

import "os"

func Allowed() bool {
	value := os.Getenv("PTAH_ENVBOOLGUARD_PROBE")
	return value == "true" || value == "TRUE"
}
`,
			want: 2,
		},
		{
			// The shape the function-level rule alone would have missed, and the
			// one internal/cli/internal/cmdflags actually had: the read and the parse are
			// two functions apart.
			name: "the read and the parse in separate functions",
			source: `package p

import (
	"os"
	"strconv"
)

func value() (string, bool) {
	return os.LookupEnv("PTAH_ENVBOOLGUARD_PROBE")
}

func parse(raw string) (bool, error) {
	return strconv.ParseBool(raw)
}
`,
			want: 1,
		},
		{
			name: "a read of a variable this contract does not govern is left alone",
			source: `package p

import (
	"os"
	"strconv"
)

func Verbose() bool {
	v, err := strconv.ParseBool(os.Getenv("SHOW_DETAILS"))
	return err == nil && v
}
`,
			want: 0,
		},
		{
			name: "a presence test against the empty string is left alone",
			source: `package p

import "os"

func Configured() bool {
	return os.Getenv("PTAH_ENVBOOLGUARD_PROBE") != ""
}
`,
			want: 0,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := t.TempDir()
			path := filepath.Join(dir, "probe.go")
			writeFile(c, path, test.source)

			got := scanFile(c, dir, path)

			c.Assert(got, qt.HasLen, test.want, qt.Commentf("%v", got))
		})
	}
}

// TestEveryPtahVariableIsClassified is the enumeration guard.
//
// It derives the names from the source rather than trusting a list, because a
// list is exactly what goes stale the next time a variable is added. Every name
// the tree mentions has to be either a declared boolean or a written-down
// non-boolean; a name that is neither is a variable nobody decided about.
func TestEveryPtahVariableIsClassified(t *testing.T) {
	c := qt.New(t)

	mentioned := ptahVarNames(c, repositoryRoot(c))

	c.Assert(len(mentioned) > 10, qt.IsTrue, qt.Commentf(
		"found %d names; a scan that finds nothing is also green", len(mentioned)))
	unclassified := namesOutsideBothClassifications(mentioned)
	c.Assert(unclassified, qt.HasLen, 0, qt.Commentf(
		"declare each through ptah.run/internal/envbool, or record it in"+
			" nonBooleanPtahVars: %v", unclassified))
}

// TestPtahVarNamesIn_HappyPath holds the enumeration to every spelling a
// string literal can give a name: outright, and through each escape that can
// spell one of its letters.
func TestPtahVarNamesIn_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		source string
		want   []string
	}{
		{name: "spelled outright", source: `const name = "PTAH_PLAIN"`, want: []string{"PTAH_PLAIN"}},
		{name: "in a raw string", source: "const name = `PTAH_RAW=1`", want: []string{"PTAH_RAW"}},
		{name: "a hex escape", source: `const name = "\x50TAH_HEX"`, want: []string{"PTAH_HEX"}},
		{name: "an octal escape", source: `const name = "\120TAH_OCTAL"`, want: []string{"PTAH_OCTAL"}},
		{name: "a short Unicode escape", source: `const name = "P\u0054AH_SHORT"`, want: []string{"PTAH_SHORT"}},
		{name: "a long Unicode escape", source: `const name = "PTA\U00000048_LONG"`, want: []string{"PTAH_LONG"}},
		{name: "an escaped underscore", source: `const name = "PTAH\x5fUNDERSCORE"`, want: []string{"PTAH_UNDERSCORE"}},
		{name: "only in a comment", source: "// PTAH_PROSE\nconst name = \"x\"", want: nil},
		{name: "no name and no escape", source: `const name = "x"`, want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(t.TempDir(), "probe.go")
			writeFile(c, path, "package p\n\n"+test.source+"\n")

			got, err := ptahVarNamesIn(path)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestPtahVarNamesIn_FailurePath holds the shortcut to its claim: a file whose
// text can hold no such literal is not parsed, so it cannot fail to parse,
// and a file that can is parsed and can.
func TestPtahVarNamesIn_FailurePath(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "probe.go")
	writeFile(c, path, "package p\n\nconst name = \"PTAH_BROKEN\"\nfunc {\n")

	got, err := ptahVarNamesIn(path)

	c.Assert(err, qt.ErrorMatches, `.*probe\.go:4:6: expected .*`)
	c.Assert(got, qt.IsNil)
}

// TestPtahVarNamesIn_ReadsNoFileThatCannotNameOne is the control for the test
// above: the same broken file with no name and no escape is left unparsed.
func TestPtahVarNamesIn_ReadsNoFileThatCannotNameOne(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "probe.go")
	writeFile(c, path, "package p\n\nconst name = \"x\"\nfunc {\n")

	got, err := ptahVarNamesIn(path)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.IsNil)
}

// TestNoVariableIsClassifiedTwice keeps the two classifications from disagreeing.
// A name in both lists would make the enumeration guard pass whichever way the
// variable is actually read.
func TestNoVariableIsClassifiedTwice(t *testing.T) {
	c := qt.New(t)

	both := namesInBothClassifications()

	c.Assert(both, qt.HasLen, 0)
}

// TestEveryDeclaredVariableIsNamedAndDefaultedSafely pins two properties of the
// registry at once.
//
// The prefix is the namespace this contract governs. The default is the more
// interesting half: every boolean toggle in this tree opts IN to the more
// permissive side, so a typo lands on the strict default and fails CLOSED. The
// first variable to default true would invert that, and a typo on it would open
// the gate it guards. Reading the defaults back from the registry is what turns
// "we checked once" into a standing assertion.
func TestEveryDeclaredVariableIsNamedAndDefaultedSafely(t *testing.T) {
	c := qt.New(t)

	registered := envbool.Registered()

	c.Assert(len(registered) > 0, qt.IsTrue, qt.Commentf(
		"the registry is empty, so every assertion over it is vacuous"))
	for _, variable := range registered {
		t.Run(variable.Name(), func(t *testing.T) {
			c := qt.New(t)
			c.Assert(strings.HasPrefix(variable.Name(), envbool.Prefix), qt.IsTrue)
			c.Assert(variable.Default(), qt.IsFalse, qt.Commentf(
				"a boolean PTAH_* variable defaulting to the permissive side turns a typo"+
					" into an open gate; see the reasoning in internal/envbool"))
		})
	}
}

// TestEveryDeclaredVariableStatesAClassification is the classification guard.
//
// Strict Atlas Community Edition compatibility derives its refusals from
// [envbool.Registered], so a declaration that states no class is a variable
// nobody decided about -- and the runtime answer for it, refusal, is a guess
// made on the operator's behalf rather than a decision somebody wrote down.
// Refusal is the right guess, which is why it is the default; it is not a
// substitute for the sentence in the declaration saying which side the variable
// is on and why.
//
// It reads the class off the registry rather than off a list, for the reason
// this whole package exists: a list is what goes stale the next time a variable
// is added.
func TestEveryDeclaredVariableStatesAClassification(t *testing.T) {
	c := qt.New(t)

	registered := envbool.Registered()

	c.Assert(len(registered) > 0, qt.IsTrue, qt.Commentf(
		"the registry is empty, so every assertion over it is vacuous"))
	for _, variable := range registered {
		t.Run(variable.Name(), func(t *testing.T) {
			c := qt.New(t)
			c.Assert(variable.Class(), qt.Not(qt.Equals), envbool.Unclassified, qt.Commentf(
				"state envbool.Gated or envbool.Retained at the envbool.New call for %s,"+
					" and say in a comment which capability the pinned community binary"+
					" does or does not have", variable.Name()))
		})
	}
}

// TestExactlyOneVariableSelectsThePolicy keeps [envbool.Selector] from becoming
// a second retained bucket.
//
// Selector is the one class strict mode never refuses regardless of value, so a
// second variable wearing it would be an unrefusable extension. There is one
// policy selector, and this is what says so.
func TestExactlyOneVariableSelectsThePolicy(t *testing.T) {
	c := qt.New(t)

	var selectors []string
	for _, variable := range envbool.Registered() {
		selectors = append(selectors, namesWithClass(variable, envbool.Selector)...)
	}

	c.Assert(selectors, qt.DeepEquals, []string{atlascompatpolicy.StrictCompatEnvVar})
}

// namesWithClass returns the variable's name when it carries class, and nothing
// otherwise, so the caller collects without a branch in a test body.
func namesWithClass(variable envbool.Var, class envbool.Class) []string {
	if variable.Class() != class {
		return nil
	}
	return []string{variable.Name()}
}

// TestNoVariableIsDeclaredTwice keeps one name from being declared with two
// defaults in two packages, which would make the answer depend on which reader
// ran.
func TestNoVariableIsDeclaredTwice(t *testing.T) {
	c := qt.New(t)

	duplicated := duplicateRegisteredNames()

	c.Assert(duplicated, qt.HasLen, 0)
}

// registeredNames returns the declared variable names, sorted and deduplicated.
func registeredNames() []string {
	var names []string
	for _, variable := range envbool.Registered() {
		names = append(names, variable.Name())
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// duplicateRegisteredNames returns the names declared more than once.
func duplicateRegisteredNames() []string {
	seen := make(map[string]int)
	for _, variable := range envbool.Registered() {
		seen[variable.Name()]++
	}
	var duplicated []string
	for name, count := range seen {
		if count > 1 {
			duplicated = append(duplicated, name)
		}
	}
	slices.Sort(duplicated)
	return duplicated
}

// namesOutsideBothClassifications returns the mentioned names that are neither
// declared through the shared package nor recorded as non-boolean.
func namesOutsideBothClassifications(mentioned []string) []string {
	declared := registeredNames()
	var unclassified []string
	for _, name := range mentioned {
		if slices.Contains(declared, name) || slices.Contains(nonBooleanPtahVars, name) || secretValueVariable(name) {
			continue
		}
		unclassified = append(unclassified, name)
	}
	return unclassified
}

// secretValuePrefix is the prefix every YDB secret's value variable carries;
// the YDB provider reads the variable, and its value is not a boolean.
const secretValuePrefix = "PTAH_SECRET_"

// secretValueVariable reports a name under the prefix every YDB secret's value
// variable carries. The operator chooses the rest of the name, so the prefix
// classifies every one of them at once.
func secretValueVariable(name string) bool {
	return strings.HasPrefix(name, secretValuePrefix)
}

// namesInBothClassifications returns the names claimed by both classifications.
func namesInBothClassifications() []string {
	var both []string
	for _, name := range registeredNames() {
		if slices.Contains(nonBooleanPtahVars, name) {
			both = append(both, name)
		}
	}
	return both
}

// scanFile reports the guard violations in one Go source file, as
// "path:line: reason" strings.
//
// The guard matches call shapes by name and never asks what an identifier
// resolves to, so the parse skips object resolution, which is most of its
// cost. Every violation reads the environment through os.Getenv or
// os.LookupEnv, so a file whose text names neither function is not parsed.
func scanFile(c *qt.C, root, path string) []string {
	c.Helper()
	source, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	if !bytes.Contains(source, []byte("Getenv")) && !bytes.Contains(source, []byte("LookupEnv")) {
		return nil
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, source, parser.SkipObjectResolution)
	c.Assert(err, qt.IsNil)

	relative, err := filepath.Rel(root, path)
	c.Assert(err, qt.IsNil)

	var violations []string
	parsedInAFunction := false
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		found := scanFunc(fset, relative, fn)
		parsedInAFunction = parsedInAFunction || slices.ContainsFunc(found, func(v string) bool {
			return strings.Contains(v, "parses a boolean itself")
		})
		violations = append(violations, found...)
	}

	// The file-level fallback exists because one shape survived the
	// function-level rule: internal/cli/internal/cmdflags read the value in `applyEnv`
	// and parsed it in `setEnvValue`, two functions apart. That is the same
	// defect split across a call, and a rule that stopped at the function
	// boundary would have let the next copy of it in.
	if !parsedInAFunction && fileReadsPtahEnv(file) && fileParsesBool(file) {
		violations = append(violations, fmt.Sprintf(
			"%s: reads a PTAH_ environment value and parses a boolean in the same file", relative))
	}
	return violations
}

// fileReadsPtahEnv reports whether anything in the file reads an environment
// variable this contract governs.
func fileReadsPtahEnv(file *ast.File) bool {
	found := false
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := selectorName(call.Fun)
		if (name == "os.Getenv" || name == "os.LookupEnv") && readsPtahVariable(call) {
			found = true
		}
		return true
	})
	return found
}

// fileParsesBool reports whether anything in the file calls strconv.ParseBool.
func fileParsesBool(file *ast.File) bool {
	found := false
	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && selectorName(call.Fun) == "strconv.ParseBool" {
			found = true
		}
		return true
	})
	return found
}

// scanFunc applies both shape rules to one function body.
//
// The unit is the function rather than the expression because the split form --
// `LookupEnv` here, `ParseBool` three lines down -- is the same defect as the
// nested one and has to fail the same way.
func scanFunc(fset *token.FileSet, path string, fn *ast.FuncDecl) []string {
	var (
		readsEnv     bool
		parsesBool   bool
		comparisons  []ast.Node
		envPositions []token.Pos
	)
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			name := selectorName(call.Fun)
			if (name == "os.Getenv" || name == "os.LookupEnv") && readsPtahVariable(call) {
				readsEnv = true
				envPositions = append(envPositions, call.Pos())
			}
			if name == "strconv.ParseBool" {
				parsesBool = true
			}
		}
		if binary, ok := node.(*ast.BinaryExpr); ok &&
			(binary.Op == token.EQL || binary.Op == token.NEQ) &&
			(isBooleanLiteral(binary.X) || isBooleanLiteral(binary.Y)) {
			comparisons = append(comparisons, binary)
		}
		return true
	})

	var violations []string
	if readsEnv && parsesBool {
		violations = append(violations, fmt.Sprintf(
			"%s:%d: %s reads the environment and parses a boolean itself",
			path, fset.Position(envPositions[0]).Line, fn.Name.Name))
	}
	if readsEnv {
		for _, comparison := range comparisons {
			violations = append(violations, fmt.Sprintf(
				"%s:%d: %s compares an environment value with a boolean literal",
				path, fset.Position(comparison.Pos()).Line, fn.Name.Name))
		}
	}
	return violations
}

// readsPtahVariable reports whether an environment read is one this contract
// governs.
//
// A read whose argument is a string literal is judged by the name in it, which
// keeps `os.Getenv("VISUAL")` and `os.Getenv("CLICKHOUSE_URL")` out of a rule
// that has nothing to say about them. A read whose argument is anything else --
// a constant, a computed name -- is IN scope, because that is how every reader
// this change touched spells its own variable, and a rule that needed a literal
// would have matched none of them.
func readsPtahVariable(call *ast.CallExpr) bool {
	if len(call.Args) != 1 {
		return true
	}
	literal, ok := call.Args[0].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return true
	}
	value, err := strconv.Unquote(literal.Value)
	if err != nil {
		return true
	}
	return strings.HasPrefix(value, envbool.Prefix)
}

// isBooleanLiteral reports whether expression is one of the string spellings a
// hand-rolled truthiness test compares against.
func isBooleanLiteral(expression ast.Expr) bool {
	literal, ok := expression.(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return false
	}
	value, err := strconv.Unquote(literal.Value)
	if err != nil {
		return false
	}
	return slices.Contains(booleanLiterals, value)
}

// selectorName renders a package-qualified call target, or "" for anything else.
func selectorName(expression ast.Expr) string {
	selector, ok := expression.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg, ok := selector.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return pkg.Name + "." + selector.Sel.Name
}

// ptahVarNames returns every PTAH_* name mentioned in a string literal in the
// tree's non-test Go source, sorted and deduplicated.
//
// Only string literals count. A name in a comment is prose; a name in a literal
// is the program naming a variable.
func ptahVarNames(c *qt.C, root string) []string {
	c.Helper()
	var names []string
	for _, path := range goSourceFiles(c, root) {
		found, err := ptahVarNamesIn(path)
		c.Assert(err, qt.IsNil)
		names = append(names, found...)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// ptahVarNamesIn returns the PTAH_* names the string literals in one Go file
// mention, in source order.
//
// It parses the file only when its text can hold such a literal, see
// [mayNameAVariable]: parsing is nearly all of what the scan costs, and most
// files name no variable.
func ptahVarNamesIn(path string) ([]string, error) {
	source, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if !mayNameAVariable(source) {
		return nil, nil
	}
	file, err := parser.ParseFile(token.NewFileSet(), path, source, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var names []string
	ast.Inspect(file, func(node ast.Node) bool {
		literal, ok := node.(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING {
			return true
		}
		value, err := strconv.Unquote(literal.Value)
		if err != nil {
			return true
		}
		names = append(names, ptahVarPattern.FindAllString(value, -1)...)
		return true
	})
	return names, nil
}

// mayNameAVariable reports whether a file's text can hold a string literal
// whose value names a PTAH_* variable.
//
// Such a literal spells PTAH_ in the file, or holds an escape: \x, \u, \U or
// an octal escape can spell any of its letters, and no other escape can.
func mayNameAVariable(source []byte) bool {
	if bytes.Contains(source, []byte(envbool.Prefix)) {
		return true
	}
	for rest := source; ; {
		at := bytes.IndexByte(rest, '\\')
		if at < 0 || at+1 == len(rest) {
			return false
		}
		if strings.IndexByte(`xuU01234567`, rest[at+1]) >= 0 {
			return true
		}
		rest = rest[at+1:]
	}
}

// goSourceFiles lists the repository's non-test Go files, excluding the shared
// package itself and this guard's own fixtures.
//
// git is the path source for the reason scripts/check-test-style.sh gives: a
// filesystem walk descends into every linked worktree parked under the
// repository, and judges code that is not in this working tree at all.
func goSourceFiles(c *qt.C, root string) []string {
	c.Helper()
	files, err := sourceguard.GoFiles(root)
	c.Assert(err, qt.IsNil)
	var paths []string
	for _, line := range files {
		if strings.HasSuffix(line, "_test.go") {
			continue
		}
		if strings.HasPrefix(line, "internal/envbool/") || strings.HasPrefix(line, "internal/cli/internal/envboolguard/") {
			continue
		}
		paths = append(paths, filepath.Join(root, line))
	}
	c.Assert(len(paths) > 100, qt.IsTrue, qt.Commentf(
		"selected %d files; a guard that scans nothing is also green", len(paths)))
	return paths
}

func repositoryRoot(c *qt.C) string {
	c.Helper()
	root, err := sourceguard.Root()
	c.Assert(err, qt.IsNil)
	return root
}

// writeFile writes a fixture, failing the test rather than the scanner.
func writeFile(c *qt.C, path, content string) {
	c.Helper()
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
}
