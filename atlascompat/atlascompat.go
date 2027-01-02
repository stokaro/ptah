package atlascompat

import (
	"context"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/hclext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemaprojection"
	"ptah.run/core/schemaproperties"
	"ptah.run/core/sqlext"
	"ptah.run/internal/astspelling"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtinlowering"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/modelast"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlsyntax"
	"ptah.run/migration/migrationfile"
)

// PtahSumFileName is the conventional Ptah migration-directory integrity file.
const PtahSumFileName = "ptah.sum"

// AtlasSumFileName is the conventional Atlas migration-directory integrity file.
const AtlasSumFileName = "atlas.sum"

// ParseAtlasHCL parses an Atlas schema HCL document into Ptah's Go schema IR.
// It uses variable defaults and refuses required variables. To supply values,
// use [ParseAtlasHCLWithOptions].
//
// errors.As finds a [ptah.run/core/ptaherr.ParseError] in the refusal of a
// document, with File when filename is not empty, and with Line, Column and
// Offset where the refusal names a position. A canceled context and a variable
// without a usable value are errors of the caller and hold none.
//
// A document carrying a top-level env block is an atlas.hcl project file, not a
// schema file, and is refused with an error naming the block and its position.
// Parsing one as a schema would yield an empty IR, which a caller diffing
// against a live database cannot tell apart from "drop everything".
//
// It selects no feature owner, so a block only an owner reads is refused as
// an unsupported block: a `synonym`, a `hypertable`, a
// `continuous_aggregate`, an `extended_property`, a `coordination_node`, a
// `policy`, and a `row_security` block inside a table. So is an attribute
// only an owner reads, such as a YDB vector or partitioning setting on an
// `index`, and a `ptah:feature-coverage` header, which only the YDB owner
// reads. The result carries no owner's claim either, such as that the
// document's indexes have no MySQL block size. Read a document with
// [ParseAtlasHCLWithOptions] and the HCL set of a runtime, such as the bundled
// one engine/builtin.Bundled returns, for both.
func ParseAtlasHCL(ctx context.Context, data []byte, filename string) (*schemamodel.Database, error) {
	return atlashcl.Parse(ctx, data, filename)
}

// ParseAtlasHCLFile parses an Atlas schema HCL file into Ptah's Go schema IR.
// It uses variable defaults and refuses required variables. To supply values,
// use [ParseAtlasHCLWithOptions].
// It refuses project files, and selects no owner, on the same terms as
// [ParseAtlasHCL]: a file carrying an owner's block, such as a `synonym` or a
// `hypertable`, needs [ParseAtlasHCLWithOptions] with a runtime's HCL set.
func ParseAtlasHCLFile(ctx context.Context, path string) (*schemamodel.Database, error) {
	return atlashcl.ParseFile(ctx, path)
}

// ParseHCLOptions configures [ParseAtlasHCLWithOptions].
type ParseHCLOptions struct {
	// Variables supplies decoded values by declaration name. Commas and
	// quotes are literal, and the text keeps its characters as they are
	// encoded. A nil map leaves all defaults in effect.
	Variables map[string]string

	// Dialect selects the default owner of a target-scoped block. A block's
	// explicit dialect attribute takes precedence. Empty uses the selected
	// HCL set's default, which is unscoped for a fresh set.
	Dialect string

	// HCL selects the feature owners whose blocks the document may carry,
	// usually the HCL set of the caller's runtime, such as a SQL Server
	// synonym. The zero value selects none, as [ParseAtlasHCL] does.
	HCL hclext.Set
}

// ParseAtlasHCLWithOptions is [ParseAtlasHCL] with the owners whose blocks
// the document may carry.
func ParseAtlasHCLWithOptions(ctx context.Context, data []byte, filename string, opts ParseHCLOptions) (*schemamodel.Database, error) {
	owners := opts.HCL
	if !owners.Selected() {
		owners = hclext.None()
	}
	return atlashcl.ParseWithOptions(ctx, data, filename, atlashcl.Options{HCL: owners, Dialect: opts.Dialect, VarTexts: opts.Variables})
}

// ParseSQLOptions configures ParseSQL.
type ParseSQLOptions struct {
	// Dialect selects dialect-specific parsing behavior. It accepts every
	// spelling core/platform.NormalizeDialect resolves, and a name outside
	// that set selects nothing in particular — pass one Ptah resolves.
	// Empty means compatibility-oriented best effort.
	Dialect string
	// Capabilities selects dialect capabilities for syntax where the same
	// dialect has version-dependent behavior.
	Capabilities capability.Capabilities
	// Timeout caps parser work. Zero keeps Ptah's parser default.
	Timeout time.Duration
	// SQL selects the owners whose syntax the input carries beside the
	// shared grammar, usually the SQL set of the caller's runtime, such as
	// ClickHouse's data-skipping index. The zero value reads the shared
	// grammar alone.
	SQL sqlext.Set
}

// ParseSQL parses SQL DDL into Ptah AST statements.
//
// A single name, such as a column, constraint, index or role, is returned as
// the name it spells: `"Order"` is Order, since a renderer writes a name as it
// stands. A table reference, or another name that may carry a schema, keeps
// the quotes written, which the renderers read. A parse for a target that
// folds unquoted names, such as Oracle, keeps every spelling.
//
// Input holding no DDL — empty text, or only whitespace, comments, and
// semicolons — returns an empty StatementList and a nil error. Statements
// that do not describe schema, such as DML and transaction control, are
// skipped and contribute no node. A syntax error, an unsupported statement,
// and an expired Timeout each return a nil list and an error saying what
// stopped the parse. The package exports no sentinel for these errors: the
// refusal is the contract, and the message is diagnostic text rather than
// something to branch on. A refusal that states where it stopped is a
// [ptah.run/core/ptaherr.ParseError] with Line, Column and Offset set, counted
// in sql.
func ParseSQL(sql string, opts ParseSQLOptions) (*ast.StatementList, error) {
	parserOpts := make([]parser.Option, 0, 3)
	if opts.Capabilities.Len() > 0 {
		parserOpts = append(parserOpts, parser.WithCapabilities(opts.Capabilities))
	}
	if opts.Timeout > 0 {
		parserOpts = append(parserOpts, parser.WithTimeout(opts.Timeout))
	}
	parserOpts = append(parserOpts, parser.WithSQL(opts.SQL))
	list, err := sqlsyntax.Parse(sql, opts.Dialect, parserOpts...)
	if err != nil {
		return nil, err
	}
	astspelling.Decode(opts.Dialect, list)
	return list, nil
}

// SchemaToAST converts Ptah's Go schema IR into SQL AST statements for the
// selected target platform.
//
// Each supported declared object is appended as its own statement or carried
// inline by the statement that
// declares it. Which of the two applies is a deliberate per-platform
// modeling decision rather than an accident — a dialect that has no
// standalone enum type takes the enum on the referencing column instead, so
// an enum nothing references contributes no DDL there, and a dialect that
// cannot add a foreign key once the table exists keeps it inside CREATE
// TABLE. The platform also selects naming and qualification, such as default
// foreign-key constraint names and user-type qualification. Statement order
// is dependency-aware and deterministic: a definition precedes what
// references it, and the same input yields the same sequence. Whether a
// statement can be rendered on a concrete dialect is the renderer's
// capability decision, made downstream where a refusal can be reported.
//
// Invalid identities and feature state without a lowering path return an error
// and a nil list. No partial statement list is returned. Feature coverage records
// source knowledge; they do not become SQL or authorize deletion of absent objects.
// Table facets preserve their values and source target bindings on CREATE TABLE.
// The selected renderer decides support; other facet placements are refused.
//
// The caller supplies context, a selected runtime, and target capabilities.
// The target's source properties are decoded into their owners' facets first,
// so a ClickHouse index's `type` and platform properties lower to the same
// settings a rendered schema carries. Standalone objects are planned by their
// owners and scheduled with common creation operations before any statements
// are returned.
// Canonical platform names are declared in core/platform.
func SchemaToAST(ctx context.Context, runtime LoweringRuntime, database schemamodel.Database, targetPlatform string, caps capability.Capabilities) (*ast.StatementList, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, err
	}
	decoded, err := schemaproperties.Decode(ctx, &database, targetPlatform, runtime)
	if err != nil {
		return nil, err
	}
	return modelast.CollectDatabase(*decoded, targetPlatform, builtinlowering.ForTarget(ctx, runtime, targetPlatform, caps))
}

// LoweringRuntime selects declaration planning and the owners of the target's
// source properties. SchemaToAST decodes those properties before lowering, as
// rendering and comparison do. *engine.Runtime satisfies it.
type LoweringRuntime interface {
	featureplan.DeclarationRuntime
	schemaproperties.Runtime
}

// DBSchemaToGoSchema converts an introspected database schema into Ptah's Go
// schema IR, so a live database can be compared and planned against like an
// authored schema. The conversion is faithful rather than lossy by design:
// what the reader observed — referential actions among them — survives into
// the IR, which is what lets a plan target the introspected database itself
// instead of a reduced copy of it.
//
// The caller supplies the target and the runtime that selected it. Conversion
// errors, including provider failures, an unregistered target and
// cancellation, return no schema.
func DBSchemaToGoSchema(ctx context.Context, dbSchema *catalog.Database, dialect string, runtime ConversionRuntime) (*schemamodel.Database, error) {
	return dbschematogo.ConvertDBSchemaToGoSchema(ctx, dbSchema, dialect, runtime)
}

// ConversionRuntime selects the feature conversion of the target a catalog was
// read from, and the comparison rules through which a default its catalog
// reports reads back as a value. *engine.Runtime satisfies it.
type ConversionRuntime interface {
	schemaext.TargetResolver
	schemaext.ConversionRuntime
	schemacomparison.Runtime
	schemaprojection.ReadBackRuntime
}

// SumEntry is one migration file and its content hash.
type SumEntry struct {
	// Name is the slash-separated path of the file relative to the migrations
	// directory.
	Name string
	// Hash is the h1: content hash of the file.
	Hash string
}

// SumFile is a migration-directory integrity file.
type SumFile struct {
	// DirHash is the directory-level hash.
	DirHash string
	// Entries are per-file hashes sorted by name.
	Entries []SumEntry
}

// Bytes renders the sum file in its on-disk form. It returns nil for a nil
// receiver.
func (s *SumFile) Bytes() []byte {
	internal := toInternalSum(s)
	if internal == nil {
		return nil
	}
	return internal.Bytes()
}

// ParseSum parses a Ptah or Atlas h1 migration sum file.
//
// A trailing newline and CRLF line endings are tolerated — a checkout on
// Windows must not report false drift — while structurally malformed content
// (a bad hash, a malformed entry line, a duplicate entry) is an explicit
// error rather than a silent mismatch.
func ParseSum(data []byte) (*SumFile, error) {
	sum, err := migratesum.Parse(data)
	if err != nil {
		return nil, err
	}
	return fromInternalSum(sum), nil
}

// ComputeSum computes a migration-directory sum over fsys.
//
// The sum covers exactly the migration files the selected format recognizes;
// the integrity file itself and non-migration files contribute nothing.
// Entries are sorted by name, so the result is deterministic for a given
// tree. DirFormatPtah computes Ptah's own integrity file. DirFormatAtlas —
// or DirFormatAuto over a directory that carries an atlas.sum — computes the
// Atlas migration-directory integrity format instead, byte for byte, so
// Atlas tooling validates the same directory. An unrecognized format is an
// error.
func ComputeSum(fsys fs.FS, format migrationfile.DirFormat) (*SumFile, error) {
	sum, err := migratesum.ComputeWithFormat(fsys, format)
	if err != nil {
		return nil, err
	}
	return fromInternalSum(sum), nil
}

// SumFileNameForFormat returns the integrity file name for a migration
// directory format: atlas.sum for DirFormatAtlas, ptah.sum for DirFormatPtah
// and DirFormatAuto. An unrecognized format is an error.
func SumFileNameForFormat(format migrationfile.DirFormat) (string, error) {
	return migratesum.FileNameForFormat(format)
}

// WriteSum computes and writes a migration-directory sum file. The sum is
// computed as by [ComputeSum], written atomically to the integrity file
// [SumFileNameForFormat] names for format, and returned.
//
// A failed write leaves the previous file as it was, with one exception: when
// the new file is in place and only syncing the directory fails, the error
// follows a completed replacement, and a crash can still bring the old file
// back. Reading the file again tells the two apart.
func WriteSum(dir string, format migrationfile.DirFormat) (*SumFile, error) {
	sum, err := migratesum.WriteWithFormat(dir, format)
	if err != nil {
		return nil, err
	}
	return fromInternalSum(sum), nil
}

// VerifySum verifies a migration-directory sum over fsys.
//
// Drift is reported in the SumResult rather than as an error, so callers
// choose the exit code. An error is reserved for a directory that cannot be
// verified at all: a missing integrity file, and one that cannot be parsed.
// The package exports no sentinel for either, so the refusal is the contract
// and the message is diagnostic text rather than something to branch on.
//
// An explicit format checks only its own integrity file: ptah.sum for
// DirFormatPtah, atlas.sum for DirFormatAtlas. DirFormatAuto selects
// atlas.sum when it is the only integrity file present, ptah.sum otherwise,
// and refuses a directory carrying both. SumResult.SumFileName reports which
// file was compared.
func VerifySum(fsys fs.FS, format migrationfile.DirFormat) (*SumResult, error) {
	result, err := migratesum.VerifyWithFormat(fsys, format)
	if err != nil {
		return nil, err
	}
	return fromInternalResult(result), nil
}

// VerifySumDir verifies a migration-directory sum on disk. It is [VerifySum]
// over the directory at dir, with the same error and drift contracts.
func VerifySumDir(dir string, format migrationfile.DirFormat) (*SumResult, error) {
	result, err := migratesum.VerifyDirWithFormat(dir, format)
	if err != nil {
		return nil, err
	}
	return fromInternalResult(result), nil
}

// SumResult is the outcome of a migration-directory integrity verification.
type SumResult struct {
	// Added are migration files present on disk but absent from the sum file.
	Added []string
	// Removed are files recorded in the sum file but missing on disk.
	Removed []string
	// Changed are files whose content hash no longer matches the sum file.
	Changed []string
	// DirHashMismatch is set when the directory hash differs while per-file
	// entries match.
	DirHashMismatch bool
	// SumFileName is the integrity file this result was compared against.
	SumFileName string
}

// OK reports whether the directory matches its recorded sum exactly. A nil
// result reports false.
func (r *SumResult) OK() bool {
	return r != nil &&
		len(r.Added) == 0 &&
		len(r.Removed) == 0 &&
		len(r.Changed) == 0 &&
		!r.DirHashMismatch
}

// Describe renders a drift result as human-readable lines. It returns the
// empty string when the result is nil or OK.
func (r *SumResult) Describe() string {
	if r == nil || r.OK() {
		return ""
	}
	name := r.SumFileName
	if name == "" {
		name = PtahSumFileName
	}
	lines := []string{"migration directory does not match " + name + ":"}
	for _, changed := range r.Changed {
		lines = append(lines, "  changed: "+changed)
	}
	for _, added := range r.Added {
		lines = append(lines, "  added (not in "+name+"): "+added)
	}
	for _, removed := range r.Removed {
		lines = append(lines, "  removed (still in "+name+"): "+removed)
	}
	if r.DirHashMismatch {
		lines = append(lines, "  directory hash mismatch ("+name+" was hand-edited)")
	}
	return strings.Join(lines, "\n")
}

func fromInternalSum(sum *migratesum.SumFile) *SumFile {
	if sum == nil {
		return nil
	}
	entries := make([]SumEntry, len(sum.Entries))
	for i, entry := range sum.Entries {
		entries[i] = SumEntry{Name: entry.Name, Hash: entry.Hash}
	}
	return &SumFile{DirHash: sum.DirHash, Entries: entries}
}

func toInternalSum(sum *SumFile) *migratesum.SumFile {
	if sum == nil {
		return nil
	}
	entries := make([]migratesum.Entry, len(sum.Entries))
	for i, entry := range sum.Entries {
		entries[i] = migratesum.Entry{Name: entry.Name, Hash: entry.Hash}
	}
	return &migratesum.SumFile{DirHash: sum.DirHash, Entries: entries}
}

func fromInternalResult(result *migratesum.Result) *SumResult {
	if result == nil {
		return nil
	}
	return &SumResult{
		Added:           append([]string(nil), result.Added...),
		Removed:         append([]string(nil), result.Removed...),
		Changed:         append([]string(nil), result.Changed...),
		DirHashMismatch: result.DirHashMismatch,
		SumFileName:     result.SumFileName,
	}
}

// WriteSumBytes writes sum to dir/name. It is useful for tools that need to
// materialize a sum produced elsewhere while keeping Ptah's on-disk format.
//
// The file is replaced atomically, as [WriteSum] replaces it: a reader sees the
// old file or the new one, and a failed write leaves the old one as it was. An
// error can follow a completed replacement here too, when only syncing the
// directory fails.
func WriteSumBytes(dir, name string, sum *SumFile) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("sum file name is required")
	}
	if sum == nil {
		return fmt.Errorf("sum file is required")
	}
	return migratesum.WriteNamed(dir, name, toInternalSum(sum))
}
