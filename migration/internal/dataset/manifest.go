package dataset

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	yaml "go.yaml.in/yaml/v3"

	"ptah.run/internal/datamask"
)

// manifest is the YAML document a dataset step names.
type manifest struct {
	Seed   int64       `yaml:"seed"`
	Limits limits      `yaml:"limits"`
	Tables []tableSpec `yaml:"tables"`
}

// limits lowers the fixed ceilings for one manifest.
type limits struct {
	MaxRows      int   `yaml:"max_rows"`
	MaxFileBytes int64 `yaml:"max_file_bytes"`
}

type tableSpec struct {
	Table    string        `yaml:"table"`
	CSV      string        `yaml:"csv"`
	SHA256   string        `yaml:"sha256"`
	Null     *string       `yaml:"null"`
	Sample   *sampleSpec   `yaml:"sample"`
	Masks    []maskSpec    `yaml:"masks"`
	Generate *generateSpec `yaml:"generate"`
}

type sampleSpec struct {
	Rows     *int     `yaml:"rows"`
	Fraction *float64 `yaml:"fraction"`
}

type maskSpec struct {
	Columns   []string `yaml:"columns"`
	Method    string   `yaml:"method"`
	SaltEnv   string   `yaml:"salt_env"`
	Salt      string   `yaml:"salt"`
	Token     string   `yaml:"token"`
	KeepRight int      `yaml:"keep_right"`
	Match     string   `yaml:"match"`
	With      string   `yaml:"with"`
}

type generateSpec struct {
	Rows    int          `yaml:"rows"`
	Columns []columnSpec `yaml:"columns"`

	// derive has the plan generate the columns the list leaves out. A manifest
	// never sets it: it lists every column it writes.
	derive bool
}

type columnSpec struct {
	Column    string         `yaml:"column"`
	NullRate  float64        `yaml:"null_rate"`
	Sequence  *sequenceSpec  `yaml:"sequence"`
	Uniform   *uniformSpec   `yaml:"uniform"`
	Normal    *normalSpec    `yaml:"normal"`
	Choice    *choiceSpec    `yaml:"choice"`
	Text      *textSpec      `yaml:"text"`
	UUID      *struct{}      `yaml:"uuid"`
	Reference *referenceSpec `yaml:"reference"`

	// expression writes the column of a [Definition].
	expression *DefinedColumn
}

type sequenceSpec struct {
	Start  *wholeNumber `yaml:"start"`
	Step   *wholeNumber `yaml:"step"`
	Prefix string       `yaml:"prefix"`
}

// wholeNumber is an integer read as the manifest writes it. The YAML decoder
// cuts the fraction off 1.5 and reads a number below the range of an int64 as
// the smallest one in it, and either starts another sequence than the one
// written.
type wholeNumber int64

// UnmarshalYAML refuses a number an int64 does not hold as written. A number
// written as a float, such as 1e18, is read from its text, because a float64 does
// not hold every integer of 64 bits.
func (n *wholeNumber) UnmarshalYAML(node *yaml.Node) error {
	var value int64
	if err := node.Decode(&value); err != nil {
		return err
	}
	if node.ShortTag() != "!!int" {
		exact, read := new(big.Rat).SetString(node.Value)
		if !read || !exact.IsInt() || !exact.Num().IsInt64() {
			return fmt.Errorf("line %d: %s is not a whole number of 64 bits", node.Line, node.Value)
		}
		value = exact.Num().Int64()
	}
	*n = wholeNumber(value)
	return nil
}

type uniformSpec struct {
	Min string `yaml:"min"`
	Max string `yaml:"max"`
}

type normalSpec struct {
	Mean   float64 `yaml:"mean"`
	Stddev float64 `yaml:"stddev"`
}

type choiceSpec struct {
	Values  []string  `yaml:"values"`
	Weights []float64 `yaml:"weights"`
}

type textSpec struct {
	Length int `yaml:"length"`
}

type referenceSpec struct {
	Distribution string  `yaml:"distribution"`
	S            float64 `yaml:"s"`
}

// The reference distributions.
const (
	distributionUniform = "uniform"
	distributionZipf    = "zipf"
)

// Dataset is a manifest and every file it names, read once and validated as
// far as possible without a database. It is immutable, so several cases may
// load the same Dataset.
type Dataset struct {
	path          string
	sha256        string
	archiveDigest string
	seed          int64
	tables        []*sourceTable
	// partial marks a dataset whose files can name tables and columns the
	// database does not have; see [Definition].
	partial bool
}

// sourceTable is one table entry with its file read.
type sourceTable struct {
	spec tableSpec
	// header and rows hold a CSV file; line[i] is the file line of rows[i].
	header []string
	rows   []row
	line   []int
	sha256 string
	// skipped are the columns of the file that the table does not have, for a
	// source that [sourceTable.fitted] returned.
	skipped []string
	// size is the number of bytes read from the file.
	size  int64
	masks []datamask.Mask
	// maxRows is the row ceiling the manifest set for this table.
	maxRows int
}

// Path returns the manifest path as [Open] received it.
func (d *Dataset) Path() string { return d.path }

// SHA256 returns the hex digest of the manifest bytes.
func (d *Dataset) SHA256() string { return d.sha256 }

// Seed returns the selection and generation seed.
func (d *Dataset) Seed() int64 { return d.seed }

// TableNames returns the table names the manifest lists, as written, in
// manifest order.
func (d *Dataset) TableNames() []string {
	names := make([]string, 0, len(d.tables))
	for _, table := range d.tables {
		names = append(names, table.spec.Table)
	}
	return names
}

// Open reads the manifest at path and every CSV file it names, relative to
// the manifest's directory and confined to it. It refuses, wrapping
// [ErrRefused], a file over its byte ceiling, files over their common one, a
// table over its row ceiling, a checksum that does not match its pin, a missing
// or short salt, and every manifest error that does not need the database to
// find.
func Open(path string) (*Dataset, error) {
	data, err := readBounded(path, MaxManifestBytes, "the manifest")
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("%s: open the manifest directory: %w", path, err)
	}
	defer root.Close()
	return openManifest(path, data, root.FS())
}

func openManifest(path string, data []byte, root fs.FS) (*Dataset, error) {
	var parsed manifest
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&parsed); err != nil {
		return nil, refusef("%s: parse the manifest: %v", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, refusef("%s: a manifest is one YAML document", path)
	}
	sum := sha256.Sum256(data)
	return parsed.open(path, hex.EncodeToString(sum[:]), root)
}

// open reads the files the tables name, within the limits, and checks what does
// not need the database. path names the dataset in messages, and digest
// identifies its declaration.
func (m *manifest) open(path, digest string, root fs.FS) (*Dataset, error) {
	dataset := &Dataset{path: path, sha256: digest, seed: m.Seed}
	if err := m.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	total := 0
	unread := MaxManifestFileBytes
	for _, spec := range m.Tables {
		table, err := m.openTable(root, spec, unread)
		if err != nil {
			return nil, fmt.Errorf("%s: table %s: %w", path, spec.Table, err)
		}
		unread -= table.size
		total += table.rowCount()
		if total > MaxManifestRows {
			return nil, refusef("%s: the tables read or generate more than %d rows together", path, MaxManifestRows)
		}
		dataset.tables = append(dataset.tables, table)
	}
	return dataset, nil
}

// Pin names a dataset by its bytes without holding its rows: the manifest
// path, the manifest's digest, and the digest of every file it read. A run
// validates each dataset before its first case and keeps the Pin, so it
// holds the rows of one dataset at a time; [Reopen] reads them again.
type Pin struct {
	path          string
	sha256        string
	archiveDigest string
	archiveSource string
	files         []string
	// definition is set for a dataset a [Definition] declares.
	definition *Definition
}

// Pin returns the dataset's path and digests.
func (d *Dataset) Pin() Pin {
	files := make([]string, len(d.tables))
	for i, table := range d.tables {
		files[i] = table.sha256
	}
	return Pin{path: d.path, sha256: d.sha256, archiveDigest: d.archiveDigest, files: files}
}

// Reopen reads the dataset the pin names again, as [Open] does, and refuses
// it, wrapping [ErrRefused], when the manifest or a file it names holds other
// bytes than the ones the pin was taken from. Every error it returns wraps
// [ErrRefused]: a manifest or file that cannot be read again, such as one
// moved away, is input that changed after the run validated it, and the
// operating system's error stays reachable through errors.Is.
func Reopen(pin Pin) (*Dataset, error) {
	opened, err := Open(pin.path)
	if err != nil {
		return nil, &unreadable{err: err}
	}
	return verifyPin(opened, pin)
}

func verifyPin(opened *Dataset, pin Pin) (*Dataset, error) {
	if opened.archiveDigest != pin.archiveDigest {
		return nil, refusef("%s: the dataset snapshot changed after the run validated it", pin.path)
	}
	if opened.sha256 != pin.sha256 {
		return nil, refusef("%s: the manifest changed after the run validated it: it has sha256 %s, and the run validated %s",
			pin.path, opened.sha256, pin.sha256)
	}
	// The manifest is the one validated, so it lists the same tables.
	for i, table := range opened.tables {
		if table.sha256 != pin.files[i] {
			return nil, refusef("%s: table %s: %s changed after the run validated it: it has sha256 %s, and the run validated %s",
				pin.path, table.spec.Table, table.spec.CSV, table.sha256, pin.files[i])
		}
	}
	return opened, nil
}

// unreadable refuses a dataset that cannot be read again, keeping the
// reason it could not.
type unreadable struct{ err error }

func (u *unreadable) Error() string { return u.err.Error() }

func (u *unreadable) Unwrap() error { return u.err }

func (u *unreadable) Is(target error) bool { return target == ErrRefused }

// rowCount is the number of rows the table reads or generates.
func (t *sourceTable) rowCount() int {
	if t.spec.Generate != nil {
		return t.spec.Generate.Rows
	}
	return len(t.rows)
}

func refusef(format string, args ...any) error {
	return &refusal{reason: fmt.Sprintf(format, args...)}
}

// readBounded reads a whole file that may not exceed limit bytes.
func readBounded(path string, limit int64, what string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", what, err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read %s %s: %w", what, path, err)
	}
	if int64(len(data)) > limit {
		return nil, refusef("%s %s is larger than %d bytes", what, path, limit)
	}
	return data, nil
}

func (m *manifest) validate() error {
	if m.Limits.MaxRows < 0 || m.Limits.MaxRows > MaxTableRows {
		return refusef("limits.max_rows must be between 1 and %d; 0 or no value keeps %d", MaxTableRows, MaxTableRows)
	}
	if m.Limits.MaxFileBytes < 0 || m.Limits.MaxFileBytes > MaxFileBytes {
		return refusef("limits.max_file_bytes must be between 1 and %d; 0 or no value keeps %d", MaxFileBytes, MaxFileBytes)
	}
	if len(m.Tables) == 0 {
		return refusef("the manifest lists no table")
	}
	seen := make(map[string]bool)
	for _, spec := range m.Tables {
		name := strings.TrimSpace(spec.Table)
		if name == "" {
			return refusef("a table entry names no table")
		}
		if seen[name] {
			return refusef("table %s is listed twice", name)
		}
		seen[name] = true
		if err := spec.validate(); err != nil {
			return fmt.Errorf("table %s: %w", name, err)
		}
	}
	return nil
}

func (s *tableSpec) validate() error {
	if (s.CSV == "") == (s.Generate == nil) {
		return refusef("a table sets exactly one of csv and generate")
	}
	if s.Generate != nil {
		switch {
		case s.Sample != nil:
			return refusef("sample selects rows of a file; a generated table sets generate.rows instead")
		case len(s.Masks) > 0:
			return refusef("masks rewrite rows read from a file; a generated table has none")
		case s.SHA256 != "" || s.Null != nil:
			return refusef("sha256 and null describe a file; a generated table reads none")
		}
		return s.Generate.validate()
	}
	if s.SHA256 != "" && !isHexDigest(s.SHA256) {
		return refusef("sha256 must be 64 hexadecimal digits")
	}
	if s.Sample != nil {
		if err := s.Sample.validate(); err != nil {
			return err
		}
	}
	return validateMasks(s.Masks)
}

func isHexDigest(text string) bool {
	if len(text) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(text)
	return err == nil
}

func (s *sampleSpec) validate() error {
	switch {
	case (s.Rows == nil) == (s.Fraction == nil):
		return refusef("sample sets exactly one of rows and fraction")
	case s.Rows != nil && *s.Rows < 1:
		return refusef("sample.rows must be at least 1")
	case s.Fraction != nil && !(*s.Fraction > 0 && *s.Fraction <= 1):
		return refusef("sample.fraction must be greater than 0 and at most 1")
	}
	return nil
}

// rule renders the selection rule for the record.
func (s *sampleSpec) rule() string {
	switch {
	case s == nil:
		return ""
	case s.Rows != nil:
		return "rows " + strconv.Itoa(*s.Rows)
	default:
		return "fraction " + strconv.FormatFloat(*s.Fraction, 'g', -1, 64)
	}
}

func validateMasks(masks []maskSpec) error {
	masked := make(map[string]bool)
	for _, mask := range masks {
		if len(mask.Columns) == 0 {
			return refusef("a mask names no column")
		}
		for _, column := range mask.Columns {
			if masked[column] {
				return refusef("column %s is named by two masks", column)
			}
			masked[column] = true
		}
		if mask.Salt != "" {
			return refusef("a salt written in the manifest is in every copy of it; " +
				"name an environment variable that holds it with salt_env")
		}
		hashed := datamask.Method(mask.Method) == datamask.Hash
		if hashed != (mask.SaltEnv != "") {
			return refusef("salt_env keys a HASH mask, and a HASH mask needs one")
		}
	}
	return nil
}

// compileMasks builds the masks of a table, reading each salt from the
// environment. A salt is never part of a message.
func compileMasks(specs []maskSpec) ([]datamask.Mask, error) {
	masks := make([]datamask.Mask, 0, len(specs))
	for _, spec := range specs {
		mask := datamask.Mask{
			Method: datamask.Method(spec.Method), Columns: spec.Columns,
			Token: spec.Token, KeepRight: spec.KeepRight, Match: spec.Match, With: spec.With,
		}
		if spec.SaltEnv != "" {
			salt, err := readSalt(spec.SaltEnv)
			if err != nil {
				return nil, err
			}
			mask.Salt = salt
		}
		if err := mask.Compile(); err != nil {
			return nil, &refusal{reason: err.Error()}
		}
		masks = append(masks, mask)
	}
	return masks, nil
}

// saltFamily is a set of environment variables a HASH salt may not name,
// with the reason, which completes the sentence "names a variable ...".
// Every name and prefix is matched without regard to case, as Windows reads
// them.
type saltFamily struct {
	reason   string
	names    []string
	prefixes []string
}

func (f saltFamily) holds(upper string) bool {
	return slices.Contains(f.names, upper) ||
		slices.ContainsFunc(f.prefixes, func(prefix string) bool { return strings.HasPrefix(upper, prefix) })
}

// refusedSalts are the variables the operating system or a CI service sets.
// A job token is secret but changes with every job or run, so the digests
// keyed by it would not repeat; the rest are known to anyone who can read a
// build log or knows the host, and a digest keyed by one is as easy to
// reverse as an unkeyed one. The first family that holds a name gives the
// reason.
//
// GitHub Actions sets GITHUB_*, RUNNER_* and ACTIONS_*, GitLab sets
// GITLAB_* and the CI_* names and families its predefined variables reference
// lists, and Buildkite sets BUILDKITE_*. A user may name a variable of their
// own CI_*, so only GitLab's names and families are refused, not the prefix
// CI_.
var refusedSalts = []saltFamily{
	{
		reason: "the CI service sets to a credential that changes with every job or run, so the digests would change with it",
		names: []string{
			"CI_JOB_TOKEN", "CI_JOB_JWT", "CI_JOB_JWT_V1", "CI_JOB_JWT_V2", "CI_REGISTRY_PASSWORD",
			"CI_DEPENDENCY_PROXY_PASSWORD", "GITHUB_TOKEN", "ACTIONS_RUNTIME_TOKEN",
			"ACTIONS_ID_TOKEN_REQUEST_TOKEN", "BUILDKITE_AGENT_ACCESS_TOKEN",
		},
	},
	{
		reason: "the operating system sets, whose value anyone who knows the host knows",
		names: []string{
			"PATH", "HOME", "USER", "USERNAME", "LOGNAME", "SHELL", "PWD", "OLDPWD", "HOSTNAME",
			"TMPDIR", "TMP", "TEMP", "LANG", "LANGUAGE", "TERM", "USERPROFILE", "COMPUTERNAME",
			"SYSTEMROOT", "WINDIR", "KUBECONFIG",
		},
		prefixes: []string{"LC_"},
	},
	{
		reason: "the CI service sets, whose value anyone who can read the build log knows",
		names: []string{
			"CI", "BUILDKITE", "TRIGGER_PAYLOAD", "CHAT_CHANNEL", "CHAT_INPUT", "CHAT_USER_ID",
			"CI_BUILDS_DIR", "CI_CONFIG_PATH", "CI_DEFAULT_BRANCH", "CI_DEFAULT_BRANCH_SLUG",
			"CI_DISPOSABLE_ENVIRONMENT", "CI_GITLAB_FIPS_MODE", "CI_HAS_OPEN_REQUIREMENTS",
			"CI_KUBERNETES_ACTIVE", "CI_OPEN_MERGE_REQUESTS", "CI_REPOSITORY_URL", "CI_SHARED_ENVIRONMENT",
			"CI_TEMPLATE_REGISTRY_HOST",
		},
		prefixes: []string{
			"GITHUB_", "RUNNER_", "ACTIONS_", "GITLAB_", "BUILDKITE_",
			"CI_API_", "CI_COMMIT_", "CI_CONCURRENT_", "CI_DEBUG_", "CI_DEPENDENCY_PROXY_", "CI_DEPLOY_",
			"CI_ENVIRONMENT_", "CI_EXTERNAL_PULL_REQUEST_", "CI_JOB_", "CI_MERGE_REQUEST_", "CI_NODE_",
			"CI_PAGES_", "CI_PIPELINE_", "CI_PROJECT_", "CI_REGISTRY", "CI_RELEASE_", "CI_RUNNER_",
			"CI_SERVER", "CI_TRIGGER_",
		},
	},
}

// readSalt reads a HASH mask's salt from the environment variable name and
// refuses one that is not a secret: a variable the system sets, or a value
// too short or too uniform to key a digest.
func readSalt(name string) (string, error) {
	upper := strings.ToUpper(name)
	if index := slices.IndexFunc(refusedSalts, func(f saltFamily) bool { return f.holds(upper) }); index >= 0 {
		return "", refusef("salt_env %s names a variable %s; name a variable that holds a secret of its own",
			name, refusedSalts[index].reason)
	}
	salt, found := os.LookupEnv(name)
	switch {
	case !found:
		return "", refusef("salt_env %s is not set", name)
	case len(salt) < MinSaltBytes:
		return "", refusef("salt_env %s holds fewer than %d bytes", name, MinSaltBytes)
	}
	distinct, most := byteCounts(salt)
	switch {
	case distinct < MinSaltDistinctBytes:
		return "", refusef("salt_env %s holds fewer than %d different bytes", name, MinSaltDistinctBytes)
	case most*maxSaltShareDen > len(salt)*maxSaltShareNum:
		return "", refusef("salt_env %s repeats one byte in more than %d/%d of it", name, maxSaltShareNum, maxSaltShareDen)
	}
	return salt, nil
}

// byteCounts returns how many different bytes text holds and how often the
// most frequent of them occurs.
func byteCounts(text string) (distinct, most int) {
	var counts [256]int
	for i := range len(text) {
		counts[text[i]]++
		if counts[text[i]] == 1 {
			distinct++
		}
		most = max(most, counts[text[i]])
	}
	return distinct, most
}

func (g *generateSpec) validate() error {
	if g.Rows < 1 {
		return refusef("generate.rows must be at least 1")
	}
	if len(g.Columns) == 0 && !g.derive {
		return refusef("generate lists no column")
	}
	seen := make(map[string]bool)
	for _, column := range g.Columns {
		if column.Column == "" {
			return refusef("a generated column has no name")
		}
		if seen[column.Column] {
			return refusef("column %s is generated twice", column.Column)
		}
		seen[column.Column] = true
		if err := column.validate(g.Rows); err != nil {
			return fmt.Errorf("column %s: %w", column.Column, err)
		}
	}
	return nil
}

// generator names the one generator a column sets, or "" with a count above
// one.
func (c *columnSpec) generator() (name string, count int) {
	for _, candidate := range []struct {
		name string
		set  bool
	}{
		{"sequence", c.Sequence != nil}, {"uniform", c.Uniform != nil}, {"normal", c.Normal != nil},
		{"choice", c.Choice != nil}, {"text", c.Text != nil}, {"uuid", c.UUID != nil},
		{"reference", c.Reference != nil}, {"expression", c.expression != nil},
	} {
		if candidate.set {
			name, count = candidate.name, count+1
		}
	}
	return name, count
}

func (c *columnSpec) validate(rows int) error {
	if _, count := c.generator(); count != 1 {
		return refusef("a generated column sets exactly one of sequence, uniform, normal, choice, text, uuid and reference")
	}
	if !(c.NullRate >= 0 && c.NullRate <= 1) {
		return refusef("null_rate must be between 0 and 1")
	}
	switch {
	case c.Sequence != nil:
		return c.Sequence.validate(rows)
	case c.Uniform != nil && (c.Uniform.Min == "" || c.Uniform.Max == ""):
		return refusef("uniform needs min and max")
	case c.Normal != nil:
		return c.Normal.validate()
	case c.Text != nil && (c.Text.Length < 1 || c.Text.Length > 1000):
		return refusef("text.length must be between 1 and 1000")
	case c.Choice != nil:
		return c.Choice.validate()
	case c.Reference != nil:
		return c.Reference.validate()
	}
	return nil
}

// bounds returns the first value of the sequence and the distance between two.
func (s *sequenceSpec) bounds() (start, step int64) {
	start, step = 1, 1
	if s.Start != nil {
		start = int64(*s.Start)
	}
	if s.Step != nil {
		step = int64(*s.Step)
	}
	return start, step
}

// validate refuses a sequence of rows values one of which an int64 does not
// hold. The values lie between the first and the last, so the last one decides.
func (s *sequenceSpec) validate(rows int) error {
	start, step := s.bounds()
	if step == 0 {
		return refusef("sequence.step must not be 0")
	}
	last := new(big.Int).Mul(big.NewInt(int64(rows)-1), big.NewInt(step))
	if !last.Add(last, big.NewInt(start)).IsInt64() {
		return refusef("a sequence of %d rows from %d by %d ends at %s, outside the range of a 64-bit integer", rows, start, step, last)
	}
	return nil
}

func (n *normalSpec) validate() error {
	if !(n.Stddev > 0) || math.IsNaN(n.Mean) || math.IsInf(n.Mean, 0) {
		return refusef("normal needs a finite mean and a stddev above 0")
	}
	if math.IsInf(n.Stddev, 0) {
		return refusef("normal.stddev must be finite")
	}
	return nil
}

func (c *choiceSpec) validate() error {
	if len(c.Values) == 0 {
		return refusef("choice lists no value")
	}
	if c.Weights == nil {
		return nil
	}
	if len(c.Weights) != len(c.Values) {
		return refusef("choice has %d values and %d weights", len(c.Values), len(c.Weights))
	}
	total := 0.0
	for _, weight := range c.Weights {
		if !(weight >= 0) || math.IsInf(weight, 0) {
			return refusef("a choice weight must be finite and not negative")
		}
		total += weight
	}
	if !(total > 0) {
		return refusef("the choice weights sum to 0")
	}
	return nil
}

func (r *referenceSpec) validate() error {
	switch r.Distribution {
	case "", distributionUniform:
		if r.S != 0 {
			return refusef("reference.s sets the skew of the zipf distribution")
		}
	case distributionZipf:
		if !(r.S > 1) || math.IsInf(r.S, 0) {
			return refusef("a zipf reference needs a finite s above 1")
		}
	default:
		return refusef("reference.distribution must be uniform or zipf")
	}
	return nil
}

// maxRows is the per-table row ceiling the manifest selects.
func (m *manifest) maxRows() int {
	if m.Limits.MaxRows > 0 {
		return m.Limits.MaxRows
	}
	return MaxTableRows
}

// maxFileBytes is the file ceiling the manifest selects.
func (m *manifest) maxFileBytes() int64 {
	if m.Limits.MaxFileBytes > 0 {
		return m.Limits.MaxFileBytes
	}
	return MaxFileBytes
}

// openTable reads the file of a CSV table, or checks the row count of a
// generated one. unread is how many bytes the tables may still read together.
func (m *manifest) openTable(root fs.FS, spec tableSpec, unread int64) (*sourceTable, error) {
	table := &sourceTable{spec: spec, maxRows: m.maxRows()}
	if spec.Generate != nil {
		if spec.Generate.Rows > table.maxRows {
			return nil, refusef("generate.rows %d is above the limit of %d rows", spec.Generate.Rows, table.maxRows)
		}
		return table, nil
	}
	masks, err := compileMasks(spec.Masks)
	if err != nil {
		return nil, err
	}
	table.masks = masks
	if err := table.readCSV(root, m.maxFileBytes(), unread); err != nil {
		return nil, err
	}
	if spec.SHA256 != "" && !strings.EqualFold(spec.SHA256, table.sha256) {
		return nil, refusef("%s has sha256 %s, and the manifest pins %s", spec.CSV, table.sha256, strings.ToLower(spec.SHA256))
	}
	for _, mask := range spec.Masks {
		for _, column := range mask.Columns {
			if !slices.Contains(table.header, column) {
				return nil, refusef("a mask names column %s, which %s has no header for", column, spec.CSV)
			}
		}
	}
	return table, nil
}

// readCSV reads the table's file through the root, within limit bytes, the
// unread bytes the manifest's tables have left and the table's row ceiling, and
// digests the bytes it read.
func (t *sourceTable) readCSV(root fs.FS, limit, unread int64) error {
	name := filepath.FromSlash(t.spec.CSV)
	if filepath.IsAbs(name) || filepath.VolumeName(name) != "" {
		return refusef("csv %s is absolute; name a file in the manifest's directory", t.spec.CSV)
	}
	file, err := root.Open(filepath.ToSlash(filepath.Clean(name)))
	if err != nil {
		return refusef("open csv %s: %v", t.spec.CSV, err)
	}
	defer file.Close()
	digest := sha256.New()
	ceiling := min(limit, unread)
	bounded := &limitedReader{reader: io.TeeReader(file, digest), remaining: ceiling}
	tooLarge := refusef("csv %s is larger than the limit of %d bytes", t.spec.CSV, limit)
	if unread < limit {
		tooLarge = refusef("csv %s: the tables read more than %d bytes of files together", t.spec.CSV, MaxManifestFileBytes)
	}
	check := csvLines{line: 1}
	reader := csv.NewReader(io.TeeReader(bounded, &check))
	if err := t.readRecords(reader); err != nil {
		if bounded.exceeded {
			return tooLarge
		}
		return err
	}
	if bounded.exceeded {
		return tooLarge
	}
	if check.cr {
		return refusef("csv %s: line %d: trailing carriage return", t.spec.CSV, check.line)
	}
	t.sha256 = digestHex(digest)
	t.size = ceiling - bounded.remaining
	return nil
}

func digestHex(digest hash.Hash) string { return hex.EncodeToString(digest.Sum(nil)) }

// readRecords reads the header and the rows. A parse error names the line;
// encoding/csv reports positions, not field text.
func (t *sourceTable) readRecords(reader *csv.Reader) error {
	header, err := reader.Read()
	if errors.Is(err, io.EOF) {
		return refusef("csv %s is empty; its first line names the columns", t.spec.CSV)
	}
	if err != nil {
		return refusef("csv %s: %v", t.spec.CSV, err)
	}
	// A byte order mark is an encoding marker, not part of the first
	// column's name.
	header[0] = strings.TrimPrefix(header[0], "\ufeff")
	seen := make(map[string]bool)
	for _, column := range header {
		if column == "" || seen[column] {
			return refusef("csv %s: the header names a column twice or leaves one unnamed", t.spec.CSV)
		}
		seen[column] = true
	}
	t.header = slices.Clone(header)
	null := ""
	if t.spec.Null != nil {
		null = *t.spec.Null
	}
	// The record's slice is reused; packFields copies the fields out of it.
	reader.ReuseRecord = true
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return refusef("csv %s: %v", t.spec.CSV, err)
		}
		if len(t.rows) == t.maxRows {
			return refusef("csv %s has more than the limit of %d rows", t.spec.CSV, t.maxRows)
		}
		line, _ := reader.FieldPos(0)
		t.rows = append(t.rows, packFields(record, null))
		t.line = append(t.line, line)
	}
}

// limitedReader reads at most remaining bytes and records whether the source
// had more, so a file over its ceiling is refused rather than cut short.
type limitedReader struct {
	reader    io.Reader
	remaining int64
	exceeded  bool
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.remaining <= 0 {
		var probe [1]byte
		n, err := l.reader.Read(probe[:])
		if n > 0 {
			l.exceeded = true
			return 0, errors.New("file over its byte limit")
		}
		return 0, err
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err := l.reader.Read(p)
	l.remaining -= int64(n)
	return n, err
}

// maxLineFields is the most fields one line of a CSV file may hold. It is above
// the 1,600 columns a PostgreSQL table has at most. The CSV reader keeps about
// 40 bytes for each field of the line it reads, so a file of separators alone
// would take many times its size in memory before the reader compares the line
// with the header.
const maxLineFields = 4096

// csvLines checks the original stream for records encoding/csv would change,
// skip or hold at many times their size. A Write returns the first one it finds
// as an error, which ends the read. The reader validates quote placement. In
// valid CSV a doubled quote leaves the field's quoted state unchanged.
type csvLines struct {
	line, separators    int
	quoted, cr, content bool
}

func (c *csvLines) Write(data []byte) (int, error) {
	for i, b := range data {
		switch {
		case b != '\n':
			c.content = c.content || c.cr || b != '\r'
			if b == '"' {
				c.quoted = !c.quoted
			}
			if b == ',' && !c.quoted {
				c.separators++
			}
			if c.separators >= maxLineFields {
				return i, fmt.Errorf("line %d: more than %d fields", c.line, maxLineFields)
			}
		case c.quoted && c.cr:
			return i, fmt.Errorf("line %d: CRLF inside a quoted field would lose its carriage return", c.line)
		case !c.quoted && !c.content:
			return i, fmt.Errorf("line %d: an empty line would skip a record", c.line)
		default:
			c.line++
			c.content = false
			if !c.quoted {
				c.separators = 0
			}
		}
		c.cr = b == '\r'
	}
	return len(data), nil
}
