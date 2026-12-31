package dataset_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"

	"ptah.run/migration/internal/dataset"
)

// testSalt is long enough for a HASH mask.
const testSalt = "a-salt-of-at-least-sixteen-bytes"

// writeDataset writes files into a directory of their own and returns the
// path of manifest.yaml there.
func writeDataset(c *qt.C, files map[string]string) string {
	dir := c.TempDir()
	for name, body := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		c.Assert(os.MkdirAll(filepath.Dir(path), 0o755), qt.IsNil)
		c.Assert(os.WriteFile(path, []byte(body), 0o600), qt.IsNil)
	}
	return filepath.Join(dir, "manifest.yaml")
}

func TestOpen_HappyPath(t *testing.T) {
	c := qt.New(t)
	manifest := "seed: 42\ntables:\n  - table: customers\n    csv: customers.csv\n  - table: events\n    generate:\n" +
		"      rows: 3\n      columns:\n        - {column: id, sequence: {}}\n"
	path := writeDataset(c, map[string]string{
		"manifest.yaml": manifest, "customers.csv": "id,email\n1,a@example.com\n",
	})

	opened, err := dataset.Open(path)

	c.Assert(err, qt.IsNil)
	sum := sha256.Sum256([]byte(manifest))
	c.Assert(opened.SHA256(), qt.Equals, hex.EncodeToString(sum[:]))
	c.Assert(opened.Seed(), qt.Equals, int64(42))
	c.Assert(opened.Path(), qt.Equals, path)
	c.Assert(opened.TableNames(), qt.DeepEquals, []string{"customers", "events"})
}

// TestOpen_AcceptsTheMostFieldsALineMayHold reads a file with 4096 columns, the
// first of which holds many more commas in quotes.
func TestOpen_AcceptsTheMostFieldsALineMayHold(t *testing.T) {
	c := qt.New(t)
	var header strings.Builder
	header.WriteString("c0")
	for i := range 4095 {
		fmt.Fprintf(&header, ",c%d", i+1)
	}
	record := `"` + strings.Repeat(",", 10_000) + `"` + strings.Repeat(",", 4095)

	opened, err := dataset.Open(writeDataset(c, map[string]string{
		"manifest.yaml": "tables:\n  - {table: t, csv: t.csv}\n",
		"t.csv":         header.String() + "\n" + record + "\n" + record + "\n",
	}))

	c.Assert(err, qt.IsNil)
	c.Assert(opened.TableNames(), qt.DeepEquals, []string{"t"})
}

// TestOpen_AcceptsASaltOfItsOwn reads salts a user can choose: 16 random
// decimal digits, which the byte rules refuse once in more than a billion
// draws, among them one that happens to hold only five different digits, and
// a variable of the user's own whose name starts with CI_, which GitLab does
// not set.
func TestOpen_AcceptsASaltOfItsOwn(t *testing.T) {
	salts := []struct{ name, variable, value string }{
		{name: "random digits", variable: "PTAH_DATASET_TEST_SALT", value: "4807136529173480"},
		{name: "random digits, five of them different", variable: "PTAH_DATASET_TEST_SALT", value: "5205116022515060"},
		{name: "a user variable named CI_", variable: "CI_MASK_SALT", value: "s3cret-Salt-0123456"},
	}
	for _, salt := range salts {
		t.Run(salt.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(salt.variable, salt.value)
			path := writeDataset(c, map[string]string{
				"manifest.yaml": "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: " + salt.variable + "}]}\n",
				"t.csv":         "id,email\n1,a@example.com\n",
			})

			opened, err := dataset.Open(path)

			c.Assert(err, qt.IsNil)
			c.Assert(opened.TableNames(), qt.DeepEquals, []string{"t"})
		})
	}
}

// TestOpen_FailurePath covers every refusal [dataset.Open] makes without a
// database. Each row is one rule; the message names the file, the table and
// the rule, and never a value of the file.
func TestOpen_FailurePath(t *testing.T) {
	csv := "id,email\n1,a@example.com\n2,b@example.com\n"
	sum := sha256.Sum256([]byte(csv))
	tests := []struct {
		name     string
		manifest string
		files    map[string]string
		env      map[string]string
		wantErr  string
	}{
		{
			name:     "an unknown key",
			manifest: "tables:\n  - {table: t, csv: t.csv, colour: red}\n",
			wantErr:  `(?s).*manifest.yaml: parse the manifest: .*field colour not found.*`,
		},
		{
			name:     "two documents",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n---\nseed: 1\n",
			wantErr:  `.*manifest.yaml: a manifest is one YAML document`,
		},
		{
			name:     "no table",
			manifest: "seed: 1\n",
			wantErr:  `.*manifest.yaml: the manifest lists no table`,
		},
		{
			name:     "a table listed twice",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n  - {table: t, csv: t.csv}\n",
			wantErr:  `.*manifest.yaml: table t is listed twice`,
		},
		{
			name:     "neither csv nor generate",
			manifest: "tables:\n  - {table: t}\n",
			wantErr:  `.*: table t: a table sets exactly one of csv and generate`,
		},
		{
			name:     "a row ceiling above the fixed one",
			manifest: "limits: {max_rows: 1000001}\ntables:\n  - {table: t, csv: t.csv}\n",
			wantErr:  `.*: limits.max_rows must be between 1 and 1000000; 0 or no value keeps 1000000`,
		},
		{
			name:     "a file ceiling above the fixed one",
			manifest: "limits: {max_file_bytes: 67108865}\ntables:\n  - {table: t, csv: t.csv}\n",
			wantErr:  `.*: limits.max_file_bytes must be between 1 and 67108864; 0 or no value keeps 67108864`,
		},
		{
			name:     "a file over its byte limit",
			manifest: "limits: {max_file_bytes: 20}\ntables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: csv t.csv is larger than the limit of 20 bytes`,
		},
		{
			name:     "line break normalized inside a field",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "id,note\r\n1,\"a\r\nb\"\r\n"},
			wantErr:  `.*csv t.csv: line 2: .*CRLF.*`,
		}, {
			name:     "empty record",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "note\na\n\nb\n"},
			wantErr:  `.*csv t.csv: line 3: .*empty line.*`,
		}, {
			name:     "a header of more fields than a line may hold",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "a" + strings.Repeat(",a", 4096) + "\n"},
			wantErr:  `.*: table t: csv t.csv: line 1: more than 4096 fields`,
		}, {
			name:     "a record of more fields than a line may hold",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "a\n\"1\n\"" + strings.Repeat(",", 1<<20) + "\n"},
			wantErr:  `.*: table t: csv t.csv: line 3: more than 4096 fields`,
		}, {
			name:     "a file over its row limit",
			manifest: "limits: {max_rows: 1}\ntables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: csv t.csv has more than the limit of 1 rows`,
		},
		{
			name:     "generated rows over the row limit",
			manifest: "limits: {max_rows: 5}\ntables:\n  - table: t\n    generate: {rows: 6, columns: [{column: id, sequence: {}}]}\n",
			wantErr:  `.*: table t: generate.rows 6 is above the limit of 5 rows`,
		},
		{
			name: "more rows together than one manifest may hold",
			manifest: "tables:\n" +
				"  - {table: a, generate: {rows: 1000000, columns: [{column: id, sequence: {}}]}}\n" +
				"  - {table: b, generate: {rows: 1000000, columns: [{column: id, sequence: {}}]}}\n" +
				"  - {table: c, generate: {rows: 1, columns: [{column: id, sequence: {}}]}}\n",
			wantErr: `.*: the tables read or generate more than 2000000 rows together`,
		},
		{
			name:     "a checksum that does not match its pin",
			manifest: "tables:\n  - {table: t, csv: t.csv, sha256: " + strings.Repeat("0", 64) + "}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: t.csv has sha256 ` + hex.EncodeToString(sum[:]) + `, and the manifest pins 0{64}`,
		},
		{
			name:     "a pin that is not a digest",
			manifest: "tables:\n  - {table: t, csv: t.csv, sha256: abc}\n",
			wantErr:  `.*: table t: sha256 must be 64 hexadecimal digits`,
		},
		{
			name:     "a salt written in the manifest",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt: pepper}]}\n",
			wantErr:  `.*: table t: a salt written in the manifest is in every copy of it; .*salt_env`,
		},
		{
			name:     "a HASH mask without salt_env",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH}]}\n",
			wantErr:  `.*: table t: salt_env keys a HASH mask, and a HASH mask needs one`,
		},
		{
			name:     "salt_env on another method",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: REDACT, salt_env: X}]}\n",
			wantErr:  `.*: table t: salt_env keys a HASH mask, and a HASH mask needs one`,
		},
		{
			name:     "a salt variable that is not set",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: PTAH_DATASET_TEST_UNSET}]}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: salt_env PTAH_DATASET_TEST_UNSET is not set`,
		},
		{
			name:     "a salt variable that is too short",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: PTAH_DATASET_TEST_SALT}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"PTAH_DATASET_TEST_SALT": "short"},
			wantErr:  `.*: table t: salt_env PTAH_DATASET_TEST_SALT holds fewer than 16 bytes`,
		},
		{
			name:     "a salt variable with too few different bytes",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: PTAH_DATASET_TEST_SALT}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"PTAH_DATASET_TEST_SALT": strings.Repeat("ab", 10)},
			wantErr:  `.*: table t: salt_env PTAH_DATASET_TEST_SALT holds fewer than 3 different bytes`,
		},
		{
			name:     "a near-constant salt",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: PTAH_DATASET_TEST_SALT}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"PTAH_DATASET_TEST_SALT": strings.Repeat("a", 13) + "bcd"},
			wantErr:  `.*: table t: salt_env PTAH_DATASET_TEST_SALT repeats one byte in more than 3/4 of it`,
		},
		{
			name:     "a salt variable GitLab sets",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: CI_JOB_TOKEN}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"CI_JOB_TOKEN": "glcbt-0123456789abcdef"},
			wantErr:  `.*: table t: salt_env CI_JOB_TOKEN names a variable the CI service sets to a credential that changes with every job or run, so the digests would change with it; .*`,
		},
		{
			name:     "a salt variable GitLab sets to a job's registry password",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: ci_registry_password}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"ci_registry_password": "glcbt-0123456789abcdef"},
			wantErr:  `.*: table t: salt_env ci_registry_password names a variable the CI service sets to a credential that changes with every job or run, so the digests would change with it; .*`,
		},
		{
			name:     "a salt variable GitHub Actions sets to a run's runtime token",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: ACTIONS_RUNTIME_TOKEN}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"ACTIONS_RUNTIME_TOKEN": "run-0123456789abcdef"},
			wantErr:  `.*: table t: salt_env ACTIONS_RUNTIME_TOKEN names a variable the CI service sets to a credential that changes with every job or run, so the digests would change with it; .*`,
		},
		{
			name:     "a salt variable GitHub Actions sets for its cache service",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: ACTIONS_CACHE_URL}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"ACTIONS_CACHE_URL": "https://artifactcache.example/abcdef/"},
			wantErr:  `.*: table t: salt_env ACTIONS_CACHE_URL names a variable the CI service sets, whose value anyone who can read the build log knows; .*`,
		},
		{
			name:     "a salt variable a locale sets",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: LC_ALL}]}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: salt_env LC_ALL names a variable the operating system sets, whose value anyone who knows the host knows; .*`,
		},
		{
			name:     "a salt variable Buildkite sets",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: BUILDKITE_COMMIT}]}\n",
			files:    map[string]string{"t.csv": csv},
			env:      map[string]string{"BUILDKITE_COMMIT": "0123456789abcdef0123"},
			wantErr:  `.*: table t: salt_env BUILDKITE_COMMIT names a variable the CI service sets, whose value anyone who can read the build log knows; .*`,
		},
		{
			name:     "a salt variable the system sets",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: PATH}]}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: salt_env PATH names a variable the operating system sets, whose value anyone who knows the host knows; .*`,
		},
		{
			name:     "a salt variable a CI service sets",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: HASH, salt_env: github_sha}]}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: salt_env github_sha names a variable the CI service sets, whose value anyone who can read the build log knows; .*`,
		},
		{
			name:     "an unknown mask method",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: SHRED}]}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: mask \(inline\): unknown method "SHRED"`,
		},
		{
			name:     "a mask naming no column",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{method: REDACT}]}\n",
			wantErr:  `.*: table t: a mask names no column`,
		},
		{
			name:     "a column under two masks",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [email], method: REDACT}, {columns: [email], method: REDACT}]}\n",
			wantErr:  `.*: table t: column email is named by two masks`,
		},
		{
			name:     "a mask naming a column the file lacks",
			manifest: "tables:\n  - {table: t, csv: t.csv, masks: [{columns: [phone], method: REDACT}]}\n",
			files:    map[string]string{"t.csv": csv},
			wantErr:  `.*: table t: a mask names column phone, which t.csv has no header for`,
		},
		{
			name:     "a mask on a generated table",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: id, sequence: {}}]}, masks: [{columns: [id], method: REDACT}]}\n",
			wantErr:  `.*: table t: masks rewrite rows read from a file; a generated table has none`,
		},
		{
			name:     "a file outside the manifest's directory",
			manifest: "tables:\n  - {table: t, csv: ../t.csv}\n",
			wantErr:  `.*: table t: open csv ../t.csv: .*`,
		},
		{
			name:     "an absolute file",
			manifest: "tables:\n  - {table: t, csv: /etc/passwd}\n",
			wantErr:  `.*: table t: (csv /etc/passwd is absolute; name a file in the manifest's directory|open csv /etc/passwd: .*)`,
		},
		{
			name:     "an empty file",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": ""},
			wantErr:  `.*: table t: csv t.csv is empty; its first line names the columns`,
		},
		{
			name:     "a header naming a column twice",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "id,id\n1,2\n"},
			wantErr:  `.*: table t: csv t.csv: the header names a column twice or leaves one unnamed`,
		},
		{
			name:     "a row with another number of fields",
			manifest: "tables:\n  - {table: t, csv: t.csv}\n",
			files:    map[string]string{"t.csv": "id,email\n1,secret@example.com,extra\n"},
			wantErr:  `.*: table t: csv t.csv: record on line 2: wrong number of fields`,
		},
		{
			name:     "a sample with both rules",
			manifest: "tables:\n  - {table: t, csv: t.csv, sample: {rows: 1, fraction: 0.5}}\n",
			wantErr:  `.*: table t: sample sets exactly one of rows and fraction`,
		},
		{
			name:     "a fraction of zero",
			manifest: "tables:\n  - {table: t, csv: t.csv, sample: {fraction: 0}}\n",
			wantErr:  `.*: table t: sample.fraction must be greater than 0 and at most 1`,
		},
		{
			name:     "a sample of a generated table",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: id, sequence: {}}]}, sample: {rows: 1}}\n",
			wantErr:  `.*: table t: sample selects rows of a file; a generated table sets generate.rows instead`,
		},
		{
			name:     "a column with two generators",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: id, sequence: {}, uuid: {}}]}}\n",
			wantErr:  `.*: table t: column id: a generated column sets exactly one of .*`,
		},
		{
			name:     "a null rate above 1",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: id, text: {length: 3}, null_rate: 1.5}]}}\n",
			wantErr:  `.*: table t: column id: null_rate must be between 0 and 1`,
		},
		{
			name:     "choice weights that do not pair with the values",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: k, choice: {values: [a, b], weights: [1]}}]}}\n",
			wantErr:  `.*: table t: column k: choice has 2 values and 1 weights`,
		},
		{
			name:     "a zipf reference without skew",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: k, reference: {distribution: zipf}}]}}\n",
			wantErr:  `.*: table t: column k: a zipf reference needs a finite s above 1`,
		},
		{
			name:     "a normal generator without spread",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: k, normal: {mean: 3}}]}}\n",
			wantErr:  `.*: table t: column k: normal needs a finite mean and a stddev above 0`,
		},
		{
			name:     "a normal generator without a mean",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: k, normal: {mean: .nan, stddev: 1}}]}}\n",
			wantErr:  `.*: table t: column k: normal needs a finite mean and a stddev above 0`,
		},
		{
			name:     "a normal generator around infinity",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: k, normal: {mean: -.inf, stddev: 1}}]}}\n",
			wantErr:  `.*: table t: column k: normal needs a finite mean and a stddev above 0`,
		},
		{
			name:     "a normal generator whose spread is no number",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: k, normal: {mean: 1, stddev: .nan}}]}}\n",
			wantErr:  `.*: table t: column k: normal needs a finite mean and a stddev above 0`,
		},
		{
			name:     "a normal generator with an infinite spread",
			manifest: "tables:\n  - {table: t, generate: {rows: 1, columns: [{column: k, normal: {mean: 1, stddev: .inf}}]}}\n",
			wantErr:  `.*: table t: column k: normal.stddev must be finite`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			for name, value := range test.env {
				t.Setenv(name, value)
			}
			files := map[string]string{"manifest.yaml": test.manifest}
			maps.Copy(files, test.files)
			path := writeDataset(c, files)

			opened, err := dataset.Open(path)

			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err.Error(), qt.Not(qt.Contains), "@example.com")
			c.Assert(opened, qt.IsNil)
		})
	}
}

// sequenceManifest generates rows rows of table t, whose column id is a
// sequence with the parameters given.
func sequenceManifest(rows int, parameters string) string {
	return fmt.Sprintf("tables:\n  - {table: t, generate: {rows: %d, columns: [{column: id, sequence: {%s}}]}}\n", rows, parameters)
}

// TestOpen_SequenceAtTheEdgeOfItsRange_HappyPath reads sequences whose last
// value is the largest or the smallest a 64-bit integer holds.
func TestOpen_SequenceAtTheEdgeOfItsRange_HappyPath(t *testing.T) {
	tests := []struct {
		name, parameters string
		rows             int
	}{
		{"the largest value alone", "start: 9223372036854775807, step: 9223372036854775807", 1},
		{"the smallest value alone", "start: -9223372036854775808, step: -9223372036854775808", 1},
		{"up to the largest", "start: 9223372036854775805", 3},
		{"down to the smallest", "start: -9223372036854775806, step: -1", 3},
		{"from the smallest to the largest", "start: -9223372036854775807, step: 9223372036854775807", 3},
		{"many small steps", "start: 9223372036853775808", 1_000_000},
		{"a start and a step written as floats", "start: 1e3, step: -2.0", 1_000_000},
		{"a start past the integers of a float64", "start: 10000000000000001.0", 1},
		{"the largest power of ten", "start: 1e18", 1},
		{"a start and a step left empty", "start: , step: ~", 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			opened, err := dataset.Open(writeDataset(c, map[string]string{"manifest.yaml": sequenceManifest(test.rows, test.parameters)}))

			c.Assert(err, qt.IsNil)
			c.Assert(opened.TableNames(), qt.DeepEquals, []string{"t"})
		})
	}
}

// TestOpen_SequenceAtTheEdgeOfItsRange_FailurePath reads sequences one of whose
// values a 64-bit integer does not hold, and a start or a step that is no
// integer the manifest could mean.
func TestOpen_SequenceAtTheEdgeOfItsRange_FailurePath(t *testing.T) {
	tests := []struct {
		name, parameters string
		rows             int
		wantErr          string
	}{
		{"one past the largest", "start: 9223372036854775806", 3, `.*: table t: column id: a sequence of 3 rows from ` +
			`9223372036854775806 by 1 ends at 9223372036854775808, outside the range of a 64-bit integer`},
		{"one past the smallest", "start: -9223372036854775807, step: -1", 3, `.*: a sequence of 3 rows from ` +
			`-9223372036854775807 by -1 ends at -9223372036854775809, outside the range of a 64-bit integer`},
		{"a step past the range from the start", "start: -9223372036854775808, step: 9223372036854775807", 4,
			`.* ends at 18446744073709551613, outside the range of a 64-bit integer`},
		{"a wrap back into the range", "start: 0, step: 4611686018427387904", 5,
			`.* ends at 18446744073709551616, outside the range of a 64-bit integer`},
		{"a downward wrap back into the range", "start: 0, step: -9223372036854775808", 3,
			`.* ends at -18446744073709551616, outside the range of a 64-bit integer`},
		{"text with a number past the largest", "start: 9223372036854775807, prefix: u", 2,
			`.* ends at 9223372036854775808, outside the range of a 64-bit integer`},
		{"many small steps", "start: 9223372036853775809", 1_000_000, `.* ends at 9223372036854775808, .*`},
		{"no step", "step: 0", 1, `.*: sequence.step must not be 0`},
		{"a start past the largest", "start: 9223372036854775808", 1, `(?s).*: parse the manifest: .*line 2: cannot unmarshal !!int .* into int64`},
		{"a start past the smallest", "start: -9223372036854775809", 1,
			`(?s).*: parse the manifest: line 2: -9223372036854775809 is not a whole number of 64 bits`},
		{"a start past the smallest as a float", "start: -1e30", 1, `(?s).*: parse the manifest: .*-1e30 is not a whole number of 64 bits`},
		{"an infinite start", "start: -.inf", 1, `(?s).*: parse the manifest: .*-.inf is not a whole number of 64 bits`},
		{"a fraction", "step: 1.5", 1, `(?s).*: parse the manifest: .*1.5 is not a whole number of 64 bits`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			opened, err := dataset.Open(writeDataset(c, map[string]string{"manifest.yaml": sequenceManifest(test.rows, test.parameters)}))

			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(opened, qt.IsNil)
		})
	}
}

// TestOpen_ManifestOverItsCeiling reads one byte past the fixed manifest
// ceiling and refuses the file.
func TestOpen_ManifestOverItsCeiling(t *testing.T) {
	c := qt.New(t)
	path := writeDataset(c, map[string]string{
		"manifest.yaml": "seed: 1\n#" + strings.Repeat("x", int(dataset.MaxManifestBytes)) + "\n",
	})

	opened, err := dataset.Open(path)

	c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
	c.Assert(err, qt.ErrorMatches, `the manifest .*manifest.yaml is larger than 1048576 bytes`)
	c.Assert(opened, qt.IsNil)
}

// TestOpen_MissingManifest is not a refusal of a dataset but a file that is
// not there, and says so with the operating system's error.
func TestOpen_MissingManifest(t *testing.T) {
	c := qt.New(t)

	opened, err := dataset.Open(filepath.Join(c.TempDir(), "absent.yaml"))

	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	c.Assert(err, qt.Not(qt.ErrorIs), dataset.ErrRefused)
	c.Assert(opened, qt.IsNil)
}

// pinnedManifest names a file and a generated table, so a pin carries a file
// digest and an empty one.
const pinnedManifest = "seed: 3\ntables:\n  - table: customers\n    csv: customers.csv\n  - table: events\n    generate:\n" +
	"      rows: 2\n      columns:\n        - {column: id, sequence: {}}\n"

// TestReopen_HappyPath reads a pinned dataset again from unchanged bytes,
// including a file rewritten with the same bytes, and gets the dataset the
// pin was taken from.
func TestReopen_HappyPath(t *testing.T) {
	c := qt.New(t)
	path := writeDataset(c, map[string]string{"manifest.yaml": pinnedManifest, "customers.csv": "id,email\n1,a@example.com\n"})
	opened, err := dataset.Open(path)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(filepath.Dir(path), "customers.csv"), []byte("id,email\n1,a@example.com\n"), 0o600), qt.IsNil)

	reopened, err := dataset.Reopen(opened.Pin())

	c.Assert(err, qt.IsNil)
	c.Assert(reopened.SHA256(), qt.Equals, opened.SHA256())
	c.Assert(reopened.Pin(), qt.CmpEquals(cmp.AllowUnexported(dataset.Pin{})), opened.Pin())
}

// TestReopen_FailurePath changes the bytes a pin was taken from and expects
// a refusal that names what changed.
func TestReopen_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		body    string
		wantErr string
	}{
		{
			name: "a file", file: "customers.csv", body: "id,email\n1,b@example.com\n",
			wantErr: `.*manifest.yaml: table customers: customers.csv changed after the run validated it: ` +
				`it has sha256 [0-9a-f]{64}, and the run validated [0-9a-f]{64}`,
		},
		{
			name: "the manifest", file: "manifest.yaml", body: strings.Replace(pinnedManifest, "seed: 3", "seed: 4", 1),
			wantErr: `.*manifest.yaml: the manifest changed after the run validated it: ` +
				`it has sha256 [0-9a-f]{64}, and the run validated [0-9a-f]{64}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := writeDataset(c, map[string]string{"manifest.yaml": pinnedManifest, "customers.csv": "id,email\n1,a@example.com\n"})
			opened, err := dataset.Open(path)
			c.Assert(err, qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(filepath.Dir(path), test.file), []byte(test.body), 0o600), qt.IsNil)

			reopened, err := dataset.Reopen(opened.Pin())

			c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(reopened, qt.IsNil)
		})
	}
}

// TestReopen_RefusesAManifestThatIsGone moves the manifest away after the
// pin was taken. Reading it again is refused like a changed file, and the
// operating system's error stays reachable.
func TestReopen_RefusesAManifestThatIsGone(t *testing.T) {
	c := qt.New(t)
	path := writeDataset(c, map[string]string{"manifest.yaml": pinnedManifest, "customers.csv": "id,email\n1,a@example.com\n"})
	opened, err := dataset.Open(path)
	c.Assert(err, qt.IsNil)
	c.Assert(os.Rename(path, path+".moved"), qt.IsNil)

	reopened, err := dataset.Reopen(opened.Pin())

	c.Assert(err, qt.ErrorIs, dataset.ErrRefused)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	c.Assert(reopened, qt.IsNil)
}
