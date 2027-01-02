// Package atlashcl parses HCL schema files into Ptah's schema IR.
package atlashcl

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"

	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintkind"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/pgindexstorage"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableref"
	"ptah.run/internal/temporalkeys"
)

// Options configures HCL schema parsing.
type Options struct {
	// ProjectVars contains typed values from the selected project environment.
	// They override flag values for files without a data-source scope.
	ProjectVars map[string]cty.Value
	// Dialect selects the default model for scoped owner blocks. An explicit
	// block dialect takes precedence. Empty uses the owner set's default.
	Dialect string

	// IgnoreUnknownNames accepts and drops HCL names this parser does not
	// model instead of refusing the whole file.
	//
	// Off by default. It is opt-in because three callers depend on the
	// refusal: Ptah's own schema loading and the native `ptah schema`
	// commands, where an unmodeled name is a user error worth naming, and
	// internal/goannotationexport, which re-parses HCL Ptah itself rendered as
	// a round-trip fidelity check -- tolerance there would let a renderer typo
	// pass unnoticed.
	//
	// Turning it on does not make the body of a dropped name unchecked: see
	// tolerateUnknownBlock.
	IgnoreUnknownNames bool

	// RecordIgnored receives every name dropped under IgnoreUnknownNames, in
	// the order the parser reached them. Optional; nil discards them, which is
	// what the community binary does.
	RecordIgnored func(IgnoredName)

	// RecordSchemaBlock receives every TOP-LEVEL `schema` block the document
	// declares, in file order, one call per block. Optional; nil discards them.
	//
	// It reports blocks rather than schemas because those are two different
	// numbers and the caller needs the first: `schemamodel.Finalize` folds two
	// `schema "main"` blocks into one schema, and the pinned Atlas community
	// binary counts that document as two. See [declaredSchemaBlocks].
	//
	// The recorder fires for a document that parses, whatever the caller then
	// does with the count. Deciding what "too many" means needs facts this
	// parser does not have -- which URL the run is limited to -- so the rule
	// lives with the caller that knows them
	// (ptah.run/internal/schemafile.Options.SchemaScope).
	RecordSchemaBlock func(SchemaBlock)

	// SchemaNames are the names the `schema` blocks of the other files of the
	// same source declare, for a caller that reads one schema from several
	// files: a reference in one file may name a block of another. The zero
	// value reads this document alone. See [ReadSchemaNames].
	SchemaNames SchemaNames

	// DeferTableSettings, when set, receives every table setting a block of
	// its own declares -- a `hypertable` block -- instead of the parse
	// attaching it to its table. It is for a caller that assembles one schema
	// from several documents, where a block and its table may sit in
	// different files: it calls [AttachTableSettings] once all are read.
	DeferTableSettings func(TableSetting)

	// Vars supplies values for the file's `variable` blocks, spelled the way
	// `--var` spells them: one entry per flag occurrence, each entry a
	// comma-separated list of name=value assignments.
	//
	// A name with no matching variable block is ignored, matching the pinned
	// Atlas community binary: `--var nosuch=1` against a file declaring
	// `variable "v"` still fails with `missing value for required variable
	// "v"` rather than complaining about the unused override.
	Vars []string

	// VarValues supplies the same overrides already decoded, for a caller that
	// holds structured values rather than flag text.
	//
	// It exists because [Options.Vars] carries the `--var` GRAMMAR, not just its
	// data: one entry is read as a CSV record, so a value containing a comma
	// comes back split in two. The atlas.hcl `data "hcl_schema" { vars }` map is
	// already decoded when Ptah reaches it, and re-spelling it as flag text to
	// have this package parse it again would corrupt exactly those values.
	//
	// An entry here wins over the same name in Vars. Nothing in Ptah sets both
	// today -- a schema file selected by a data source takes that block's vars
	// and no `--var` at all, which is what the pinned community binary
	// does -- but the rule has to be stated for the field to mean anything.
	//
	// The variable's declared type converts each value, so a list reaches a
	// list(string) variable element by element.
	VarValues map[string]cty.Value

	// VarTexts supplies overrides that are plain text, each for the declared type
	// to convert. The text reaches the document as it is, character for
	// character, where a [cty.StringVal] in VarValues holds it in Unicode NFC. An
	// entry wins over the same name in VarValues.
	VarTexts map[string]string

	// CoverageVocabulary is the coverage kinds the document's
	// `ptah:not-described` header may name: the common kinds and those of the
	// run's selected owners, such as a YDB changefeed. The zero value holds
	// the common kinds only, so a header naming an owner's kind is refused.
	CoverageVocabulary coverage.Vocabulary

	// HCL selects the owners whose blocks the document may carry, usually
	// the HCL set of the runtime the caller renders and compares with. The
	// zero value is refused; hclext.None reads this package's own blocks
	// alone.
	HCL hclext.Set
}

// ParseFile parses an HCL schema file into the same Database IR used by
// Go annotations and YAML schema files. It selects no owner, so it reads this
// package's own blocks alone; [ParseFileWithOptions] takes the owners whose
// blocks a document carries.
func ParseFile(ctx context.Context, path string) (*schemamodel.Database, error) {
	return ParseFileWithOptions(ctx, path, Options{HCL: hclext.None()})
}

// Parse parses HCL schema text into the same Database IR used by Go
// annotations and YAML schema files. It selects no owner, so it reads this
// package's own blocks alone; [ParseWithOptions] takes the owners whose
// blocks a document carries.
func Parse(ctx context.Context, data []byte, filename string) (*schemamodel.Database, error) {
	return ParseWithOptions(ctx, data, filename, Options{HCL: hclext.None()})
}

// ParseFileWithOptions parses an HCL schema file under the given options.
func ParseFileWithOptions(ctx context.Context, path string, opts Options) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read HCL schema file: %w", err)
	}

	return ParseWithOptions(ctx, data, path, opts)
}

// ParseWithOptions parses HCL schema text under the given options.
func ParseWithOptions(ctx context.Context, data []byte, filename string, opts Options) (*schemamodel.Database, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	database, err := parseSchemaDocument(ctx, data, filename, opts)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return database, nil
}

func parseSchemaDocument(ctx context.Context, data []byte, filename string, opts Options) (*schemamodel.Database, error) {
	if !opts.HCL.Selected() {
		return nil, hclext.ErrUnselected
	}
	if filename == "" {
		filename = "schema.hcl"
	}
	body, err := parseDocumentBody(data, filename)
	if err != nil {
		return nil, err
	}

	p := parser{requestCtx: ctx,
		src:             data,
		filename:        filename,
		sourceDir:       filepath.Dir(filename),
		db:              &schemamodel.Database{},
		tolerant:        opts.IgnoreUnknownNames,
		recordIgnored:   opts.RecordIgnored,
		declaredSchemas: schemaBlockLabels(body),
		schemaNames:     opts.SchemaNames.Clone(),
		vocabulary:      opts.CoverageVocabulary,
		owners:          opts.HCL.ForDialect(cmp.Or(opts.Dialect, opts.HCL.Dialect())),
		dialect:         cmp.Or(opts.Dialect, opts.HCL.Dialect()),
	}
	p.typeSyntax = typeSyntaxFor(p.owners.Dialect())
	// Classify before validating the schema body. A file carrying a project-file
	// marker is the wrong kind of file, and that verdict must not depend on
	// whether some unrelated block later in the file also happens to be invalid.
	// Measured on a fixture holding both an env block and a bogus table block:
	// the pinned Atlas community binary reports the project-file error, not the
	// block error, so the classification has to run ahead of the body walk.
	if err := classifyProjectFile(body, filename); err != nil {
		return nil, err
	}
	// The evaluation context is built from the document's variable and locals
	// blocks, so it has to exist before any attribute is read -- including the
	// sql() arguments the next guard evaluates.
	evalCtx, err := newEvalContext(body, opts, p.printLine)
	if err != nil {
		return nil, err
	}
	p.ctx = evalCtx
	// Refuse malformed sql() calls before the body walk, not during it. Every
	// value helper below falls back to an attribute's source text when the
	// expression will not evaluate, so a call this guard let through would be
	// rendered into DDL verbatim -- issue #1106.
	if err := p.rejectMalformedSQLRawExprs(body); err != nil {
		return nil, err
	}
	// Same reason, for the expressions the context above was built to resolve:
	// an unresolved var. reference would otherwise reach DDL as its own source
	// text -- issue #926.
	if err := p.rejectUnresolvedExprs(body); err != nil {
		return nil, err
	}
	if err := p.readSchemaNames(body); err != nil {
		return nil, err
	}
	// After the project-file verdict, so a document that is not a schema file at
	// all never contributes a schema block to a caller's count.
	if opts.RecordSchemaBlock != nil {
		for _, block := range p.declaredSchemaBlocks(body) {
			opts.RecordSchemaBlock(block)
		}
	}
	// Read once, for the two readers of a repeat: this package's ledger and
	// the owners' objects the walk adds.
	if p.redeclarations, err = resolveRedeclarationPolicy(); err != nil {
		return nil, err
	}
	// The walk is the one pass whose evaluations are the document's own. The two
	// guards above evaluate every expression as well, to refuse a malformed
	// sql() call and an unresolved var. reference before either can reach DDL,
	// and a `print` call would otherwise fire once per pass -- three lines for
	// one call. That binary prints one (stokaro/ptah#1627).
	if err := p.walk(body); err != nil {
		return nil, err
	}
	// After the walk, because a reference may name a block declared further
	// down the file, and before Finalize, which reads schemas off the same
	// blocks for the positions it covers.
	p.resolveDocumentTableRefs()
	if err := p.inferDataKeys(); err != nil {
		return nil, err
	}
	// Same reason, for the function a trigger's execute block names: the
	// reference carries the function's label and not its schema, and the
	// function block may sit further down the file.
	p.resolveTriggerExecuteFunctions()
	if err := p.applyTriggerOrder(); err != nil {
		return nil, err
	}
	// After the walk, because a name a later block declares is taken too, and
	// before the redeclaration check, which would refuse the derived name as a
	// second declaration of the one it repeats.
	p.numberUnlabeledChecks()
	// Before Finalize, which folds a repeated declaration into the first one and
	// is what turned a document the pinned binary refuses into exit 0.
	if err := p.rejectRedeclarations(); err != nil {
		return nil, err
	}
	// After the redeclaration check: an owner's refusal of the document as a
	// whole, such as two policy blocks that declare one policy, names no
	// block, so this package's own checks of the whole document come first.
	if refused := cmp.Or(p.schemaNameErr, p.documentErr); refused != nil {
		return nil, fmt.Errorf("parse HCL schema %s: %w", p.filename, refused)
	}
	return p.finishDocument(opts)
}

// readHeader reads the document's account of its own limits into the
// description, and with it the document's coverage of the owners' models. The
// account is part of the document. It rides in the leading comment header
// rather than in a block, because it has to survive being read by tools that
// are not Ptah -- the pinned Atlas community binary reads a document
// carrying it at exit 0 -- and because a block would need a name that binary
// refuses.
func (p *parser) readHeader() error {
	var owned []coverage.Object
	notDescribed, err := coverage.DecodeHeader(string(p.src), p.vocabulary, func(object coverage.Object) (bool, error) {
		if !p.owners.ReadsHeader(object.Kind) {
			return false, nil
		}
		owned = append(owned, object)
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("parse HCL schema %s: %w", p.filename, err)
	}
	p.db.NotDescribed = notDescribed.With(p.storageUndescribed...)
	p.db.FeatureCoverage, err = documentCoverage(string(p.src), owned, p.db.FeatureObjects, p.ownerMatches, p.owners)
	return err
}

// documentCoverage is what a document knows about the owned models: the
// claims of the owners whose blocks it may carry, each limited by the header
// entries the owner reads and, for the owner that reads one, by the captured
// feature coverage header, and each handed the objects the document declares;
// and the models the format's own blocks declare.
//
// A captured header no selected owner reads is refused rather than ignored:
// it is an exact claim an export wrote, and dropping it would read the
// document as claiming nothing.
func documentCoverage(data string, owned []coverage.Object, objects schemaext.Objects, matches []hclext.Match, owners hclext.Set) (schemaext.Coverage, error) {
	captured := schemaext.CoverageHeaderBodies(data)
	if len(captured) > 0 && !owners.ReadsCapturedCoverage() {
		return schemaext.Coverage{}, fmt.Errorf("%w: the document carries a %s header, and none of the selected owners reads one",
			ptaherr.ErrUnsupportedFeature, schemaext.CoverageHeaderMarker)
	}
	known, err := owners.Coverage(hclext.CoverageRequest{Limits: owned, Captured: captured, Declared: objects, Matches: matches})
	if err != nil {
		return schemaext.Coverage{}, err
	}
	if known.Representation() == "" {
		return schemaext.NewCoverage(schemaext.Desired, nil, nil)
	}
	return known, nil
}

// projectFileBlocks names the top-level blocks that mark an HCL file as an Atlas
// project file (atlas.hcl) rather than a schema file. Handing a project file to a
// schema source is a wrong-kind-of-file mistake: it has no schema objects, so
// parsing it as a schema silently yields an EMPTY desired state, and the caller
// plans to drop everything the real schema contains.
//
// The set is deliberately exactly one name. It comes from a measurement, not a
// guess: each of ten top-level block names was prepended to a valid schema file
// and run through `schema inspect` on the pinned Atlas community binary (v1.3.0).
// Only `env` made it refuse the file. `atlas`, `lint`, `diff`, `format`,
// `docker`, `run` and `locals` are accepted and silently dropped there; Ptah
// already rejects those as unsupported top-level blocks, which is stricter and
// safe, so they are not added here. `variable` is a legitimate schema-file
// construct -- see the case arm in parseTopLevelBlock.
//
// Extend this set only from a new measurement against the pinned binary.
var projectFileBlocks = map[string]bool{"env": true}

// classifyProjectFile refuses a schema file that carries a project-file marker.
//
// It inspects TOP-LEVEL blocks only, which is what makes the three neighboring
// shapes behave correctly: a nested `env` block inside a table keeps its existing
// "unsupported table block" error, an `env = "x"` ATTRIBUTE is not a block at all
// and never triggers, and only a file-scope `env` block is classified. Contents
// and labels are irrelevant -- an unlabeled env, an empty body and a body full of
// nonsense all mark the file, matching the measured trigger.
func classifyProjectFile(body *hclsyntax.Body, filename string) error {
	for _, block := range body.Blocks {
		if projectFileBlocks[block.Type] {
			return projectFileError(filename, block)
		}
	}
	return nil
}

// projectFileError builds the refusal. The leading sentence is the one the Atlas
// community binary emits, kept verbatim so existing scripts that match on it keep
// working; the clause after the colon is Ptah going past that binary, which names
// the file but never the construct, leaving a user who pasted a fragment with
// nothing to act on. Naming the offending block and its position is additive.
//
// The quoted path is spelled the way the caller handed it to Parse. Ptah's
// schema-file loader resolves paths before parsing, so in practice this prints an
// absolute path where the community binary prints the path as typed.
func projectFileError(filename string, block *hclsyntax.Block) error {
	return fmt.Errorf(
		"cannot parse project file %q as a schema file: top-level %q block at %s is a project-file construct",
		filename, block.Type, block.TypeRange.String(),
	)
}

type parser struct {
	triggerOrder []triggerOrder
	// roleExternal records both declarations so a managed block cannot
	// override an external reference, in either document order.
	roleExternal map[string]bool
	userLabels   map[string]bool
	requestCtx   context.Context
	// redeclarations is how the document treats an object it declares
	// twice; see [resolveRedeclarationPolicy].
	redeclarations redeclarationPolicy
	src            []byte
	filename       string
	sourceDir      string
	db             *schemamodel.Database
	vocabulary     coverage.Vocabulary
	// storageUndescribed records each materialized view the document
	// declares, whose storage parameters no attribute of the block can state;
	// see [coverage.MaterializedViewOptions]. readHeader adds them to what the
	// header says the document does not describe.
	storageUndescribed []coverage.Object

	// ctx carries the var. and local. namespaces and the function set every
	// attribute is evaluated against. It is never nil once Parse has built it.
	ctx        *hcl.EvalContext
	typeSyntax typeSyntax
	// textValueErr records the first failure to evaluate a compound expression
	// read by a text attribute during the body walk.
	textValueErr error

	// tolerant enables the unknown-name policy described on Options.
	tolerant bool
	// recordIgnored receives the names dropped under that policy. Nil discards
	// them.
	recordIgnored func(IgnoredName)
	// declaredSchemas holds the labels of the file's top-level `schema`
	// blocks, collected before the walk so a dropped body can name one that is
	// declared further down -- see droppedSchemaRoot.
	declaredSchemas []string
	// schemaNames is the schema each label of a `schema` block stands for,
	// read before the walk. Every place that reads a label as a schema asks
	// it through [parser.schemaOf]; see [SchemaNames].
	schemaNames SchemaNames
	// schemaNameErr is the first reference to a label the documents of the run
	// give two names, held as documentErr is.
	schemaNameErr error
	// pendingForeignRefs holds the foreign key targets that can only be read
	// once every table block is known; see [parser.resolveDocumentTableRefs].
	pendingForeignRefs []pendingForeignRef
	// tableSettings holds the blocks that declare a setting of a table they
	// name, attached once every table block is known; see
	// [AttachTableSettings].
	tableSettings []TableSetting
	// emitting is true only during the body walk, which is the pass whose
	// evaluations produce the document. See [parser.printLine].
	emitting bool

	// owners are the owners whose blocks the document may carry, and
	// ownerClaims the blocks of theirs the walk claimed; see
	// [parser.claimOwnerBlock].
	dialect     string
	owners      hclext.Set
	ownerClaims []ownerClaim
	// ownerMatches are the claims decodeOwnerClaims handed the owners, with
	// their references resolved, which the coverage claim reads too.
	ownerMatches []hclext.Match
	// documentErr is an owner's refusal of the document as a whole, held
	// until this package's own checks of the whole document pass; see
	// [parser.decodeOwnerClaims].
	documentErr error

	// dynamicIterators names the iteration roots bound by the dynamic blocks
	// currently being expanded, outermost first. See [parser.expandDynamic].
	dynamicIterators []string

	// declaredForeignKeys holds one entry per `foreign_key` block the document
	// declared, recorded at the block because a single-column key leaves no
	// distinguishable trace in the IR; see [parser.recordForeignKey].
	declaredForeignKeys []declaration
}

// walk is the body walk, the one pass whose evaluations are the document's
// own, followed by the owners' reading of the blocks the walk claimed: after
// the walk, so each owner reads every block of its in one call. Of a refusal
// of the walk and one of an owner, the one earlier in the document is
// returned; see [earliestError]. What the owners declare is added only to a
// document the walk read whole, and an owner's refusal of the document as a
// whole is held in documentErr; see [parser.decodeOwnerClaims].
func (p *parser) walk(body *hclsyntax.Body) error {
	p.emitting = true
	p.userLabels = make(map[string]bool)
	for _, block := range body.Blocks {
		if block.Type == "user" && len(block.Labels) == 1 {
			p.userLabels[block.Labels[0]] = true
		}
	}
	walkErr := p.parseBody(body)
	if p.textValueErr != nil {
		// A required text reader can report its value as missing after an
		// evaluation failed. Keep the diagnostic for the expression itself.
		walkErr = p.textValueErr
	}
	p.emitting = false
	// The owners read the blocks the walk claimed even when the walk was
	// refused: an owner's refusal of an earlier block is the document's
	// first mistake.
	declarations, documentErr, ownerErr := p.decodeOwnerClaims()
	if walkErr != nil || ownerErr != nil {
		return earliestError(walkErr, ownerErr)
	}
	if p.documentErr = documentErr; documentErr != nil {
		return nil
	}
	return p.addOwnerDeclarations(declarations)
}

func (p *parser) parseBody(body *hclsyntax.Body) error {
	if attr := body.Attributes[renameAttribute]; attr != nil {
		return misplacedRenameAttribute(attr)
	}
	attrs := slices.Collect(maps.Values(body.Attributes))
	slices.SortFunc(attrs, func(a, b *hclsyntax.Attribute) int {
		return cmp.Compare(a.NameRange.Start.Byte, b.NameRange.Start.Byte)
	})
	// Keep warnings and the first diagnostic in document order, including
	// attributes placed between blocks.
	next := 0
	for _, block := range body.Blocks {
		for next < len(attrs) && attrs[next].NameRange.Start.Byte < block.TypeRange.Start.Byte {
			if err := p.topLevelAttribute(attrs[next]); err != nil {
				return err
			}
			next++
		}
		if block.Type == dynamicBlockType {
			if err := p.expandDynamic(block, p.parseTopLevelBlock); err != nil {
				return err
			}
			continue
		}
		if err := p.parseTopLevelBlock(block); err != nil {
			return err
		}
	}
	for _, attr := range attrs[next:] {
		if err := p.topLevelAttribute(attr); err != nil {
			return err
		}
	}
	return nil
}

func (p *parser) topLevelAttribute(attr *hclsyntax.Attribute) error {
	if !p.tolerant {
		return p.attributeError(attr, "unsupported top-level attribute %q", attr.Name)
	}
	return p.tolerateUnknownAttr(TopLevelScope, attr)
}

// objectBlockParsers is the one-to-one half of the top-level dispatch: a block
// type Ptah models, and the method that reads it.
//
// It is a table rather than a run of switch arms so that the arms which are NOT
// one-to-one keep their explanations legible. `env`, `variable` and `locals`
// each carry a measurement of the pinned Atlas community binary, and eighteen
// two-line arms above them buried it.
var objectBlockParsers = map[string]func(*parser, *hclsyntax.Block) error{
	"schema":           (*parser).parseSchema,
	"enum":             (*parser).parseEnum,
	"sequence":         (*parser).parseSequence,
	"table":            (*parser).parseTable,
	"function":         (*parser).parseFunction,
	"fulltext_catalog": (*parser).parseFullTextCatalog,
	"dictionary":       (*parser).parseDictionary,
	"type_alias":       (*parser).parseDefinedType,
	"type_table":       (*parser).parseDefinedType,
	"procedure":        (*parser).parseProcedure,
	"view":             (*parser).parseView,
	"materialized":     (*parser).parseMaterializedView,
	"trigger":          (*parser).parseTrigger,
	"role":             (*parser).parseRole,
	"user":             (*parser).parseRole,
	"permission":       (*parser).parsePermission,
	"revoke":           (*parser).parseRevoke,
	"data":             (*parser).parseManagedData,
}

func (p *parser) parseTopLevelBlock(block *hclsyntax.Block) error {
	if p.mergeTreeStorage() && (block.Type == "resource" || block.Type == "workload") {
		return p.blockError(block, "unsupported %s block on a MergeTree target", block.Type)
	}
	if parse, modeled := objectBlockParsers[block.Type]; modeled {
		if p.owners.Scoped(hclext.TopLevel, block.Type) {
			return p.parseSharedBlock(block, parse)
		}
		return parse(p, block)
	}
	switch block.Type {
	case "env":
		// Parse classifies a file carrying a top-level env block before the body
		// walk begins, so this arm is a guard rather than the usual path. It
		// returns the identical error so the message cannot drift between the
		// two routes.
		return projectFileError(p.filename, block)
	case variableBlockType, localsBlockType:
		// Consumed already; do not fold either name into the env arm.
		//
		// Both are genuine schema-file constructs in Atlas: the community
		// binary accepts them, EVALUATES var.X and local.X references against
		// them, and fails with `missing value for required variable %q` only
		// when a typed variable has neither a default nor a --var override.
		// Measured on the pinned binary, a schema file whose column default is
		// var.status:
		//
		//   variable "status" { type = string, default = "active" }
		//     -> exit 0, renders `default = "active"`
		//
		// The `type` argument carries the example. Drop it and the same file
		// exits 1 with `The argument "type" is required`, which would argue for
		// refusing `variable` -- the exact conclusion this comment exists to
		// prevent. Quote the typed spelling or the measurement says the opposite
		// of what it is cited for.
		//
		// newEvalContext read both block kinds before this walk started, which
		// is where their validation and their `missing value` refusal live.
		// Reaching them again here would parse a type constraint as a value.
		return nil
	default:
		return p.parseOwnerTopBlock(block)
	}
}

// parseSharedBlock reads a block of a type an owner scopes by dialect and this
// package also reads. The owner reads it in a document of one of its dialects,
// or where the block's own `dialect` names one; this package reads it for
// every other target.
func (p *parser) parseSharedBlock(block *hclsyntax.Block, parse func(*parser, *hclsyntax.Block) error) error {
	dialect, err := p.ownerDialect(block)
	if err != nil {
		return err
	}
	if _, owned := p.owners.ForDialect(dialect).Lookup(hclext.TopLevel, block.Type); owned {
		return p.parseOwnerTopBlock(block)
	}
	return parse(p, block)
}

func (p *parser) parseSchema(block *hclsyntax.Block) error {
	if len(block.Labels) != 1 {
		return p.blockError(block, "schema block requires exactly one label")
	}
	if err := p.rejectUnsupportedSchemaBody(block); err != nil {
		return err
	}
	name, err := p.schemaBlockName(block)
	if err != nil {
		return err
	}
	engine := ""
	if p.readsMergeTree() {
		engine = p.optionalString(block.Body.Attributes["engine"])
	}
	p.db.Schemas = append(p.db.Schemas, schemamodel.Schema{
		Name:    name,
		Engine:  engine,
		Comment: p.optionalString(block.Body.Attributes["comment"]),
		Charset: p.optionalString(block.Body.Attributes["charset"]),
		Collate: firstNonEmpty(p.optionalString(block.Body.Attributes["collate"]), p.optionalString(block.Body.Attributes["collation"])),
	})
	return nil
}

// enumLabels reads an `enum` block's labels the way [parser.tableLabels] reads a
// table's: one label names the enum, two name its schema and then the enum.
//
// The two-label spelling is not a Ptah invention. It is what the pinned Atlas
// community binary v1.3.0 WRITES when one bare enum name is ambiguous in a
// realm: measured on PostgreSQL 17.10, its `schema inspect` of a database
// holding public.mood and other.mood emits `enum "other" "mood"` and
// `enum "public" "mood"`, and it reads a document holding a single two-label
// block at exit 0. Ptah refused that document with "enum block requires exactly
// one label", so a file that binary wrote was unreadable here.
//
// A schema label that contradicts an explicit `schema =` attribute is an error
// rather than a precedence question, which is the rule `table` already applies.
func (p *parser) enumLabels(block *hclsyntax.Block) (tableLabels, error) {
	schemaAttr := p.optionalRefName(block.Body.Attributes["schema"])
	switch len(block.Labels) {
	case 1:
		return tableLabels{schema: schemaAttr, name: block.Labels[0]}, nil
	case 2:
		schema := p.schemaOf(block.Labels[0])
		if schemaAttr != "" && schemaAttr != schema {
			return tableLabels{}, p.blockError(
				block,
				"enum %q schema label conflicts with schema attribute %q",
				block.Labels[1], schemaAttr,
			)
		}
		return tableLabels{schema: schema, name: block.Labels[1]}, nil
	default:
		return tableLabels{}, p.blockError(block, "enum block requires one or two labels")
	}
}

func (p *parser) parseEnum(block *hclsyntax.Block) error {
	labels, err := p.enumLabels(block)
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedEnumAttrs(block); err != nil {
		return err
	}
	values, err := p.stringListAttr(block, "values")
	if err != nil {
		return err
	}
	// An empty list declares a type whose values are added later. A block that
	// leaves the list out says nothing about them.
	if values == nil {
		return p.blockError(block, "enum %q requires values", labels.name)
	}
	comment, err := p.stringAttr(block, "comment", "enum")
	if err != nil {
		return err
	}
	// The `schema` attribute is read rather than merely tolerated. It was
	// accepted by rejectUnsupportedEnumAttrs and then discarded, so a document
	// declaring `enum "mood" { schema = schema.extra }` was read back as an
	// enum belonging to nothing, and applying it created the type in whatever
	// schema the connection defaulted to (stokaro/ptah#1276). A `function`
	// block's schema has always been read here; an enum's is the same fact.
	p.db.Enums = append(p.db.Enums, schemamodel.Enum{
		Name:    labels.name,
		Schema:  labels.schema,
		Values:  values,
		Comment: comment,
	})
	return nil
}

func (p *parser) parseTable(block *hclsyntax.Block) error {
	labels, err := p.tableLabels(block)
	if err != nil {
		return err
	}
	renamedFrom, err := p.renamedFrom(block)
	if err != nil {
		return err
	}

	checks, err := p.stringListAttr(block, "checks")
	if err != nil {
		return err
	}
	customSQL, err := p.stringAttr(block, "custom", "table")
	if err != nil {
		return err
	}
	overrides, platforms, err := p.parseTablePlatforms(block)
	if err != nil {
		return err
	}
	strict, err := p.tableOptionProperty(block, "strict")
	if err != nil {
		return err
	}
	withoutRowID, err := p.tableOptionProperty(block, "without_rowid")
	if err != nil {
		return err
	}

	apiName, err := p.stringAttr(block, "api_name", "table")
	if err != nil {
		return err
	}
	apiNames, err := p.targetNames(block, "table")
	if err != nil {
		return err
	}
	if err := p.checkTableQualifier(block, labels); err != nil {
		return err
	}

	dependsOn, err := p.objectRefListAttr(block, "depends_on")
	if err != nil {
		return err
	}
	table := schemamodel.Table{
		StructName:  schemamodel.QualifyTableName(labels.schema, labels.name),
		Name:        labels.name,
		RenamedFrom: renamedFrom,
		Schema:      labels.schema,
		APIName:     apiName,
		APINames:    apiNames,
		Engine:      p.optionalString(block.Body.Attributes["engine"]),
		Collate:     firstNonEmpty(p.optionalString(block.Body.Attributes["collate"]), p.optionalString(block.Body.Attributes["collation"])),
		Comment:     p.optionalString(block.Body.Attributes["comment"]),
		Checks:      checks,
		CustomSQL:   customSQL,
		Overrides: atlasProperties(overrides, tableProperties, map[string]string{
			"auto_increment": p.optionalString(block.Body.Attributes["auto_increment"]),
			"charset":        p.optionalString(block.Body.Attributes["charset"]),
			"strict":         strict,
			"without_rowid":  withoutRowID,
			// Atlas writes the engine as a bare word, secondary_engine = RAPID.
			secondaryEngineAttribute: rawIdentifierOrString(p.optionalRawExpr(block.Body.Attributes[secondaryEngineAttribute])),
		}),
		DependsOn: dependsOn,
	}

	if p.mergeTreeStorage() {
		if err := p.mergeTreeTable(&table, block); err != nil {
			return err
		}
	}
	if p.transactSQL() {
		if err := p.readTableMode(&table, block); err != nil {
			return err
		}
	}
	if err := p.parseTableChildren(&table, block); err != nil {
		return err
	}
	if err := p.rejectUnsupportedTableAttrs(block); err != nil {
		return err
	}
	p.db.Tables = append(p.db.Tables, table)
	p.claimOwnerPlatforms(table, len(p.db.Tables)-1, platforms)
	return p.claimOwnerTable(block, len(p.db.Tables)-1)
}

func (p *parser) parseTableChildren(table *schemamodel.Table, block *hclsyntax.Block) error {
	fieldsStart := len(p.db.Fields)
	unlabeledCheckOrdinal := 0
	var foreignKeys []foreignKeySpec
	parseNested := func(nested *hclsyntax.Block) error {
		switch nested.Type {
		case "check":
			if len(nested.Labels) == 0 {
				unlabeledCheckOrdinal++
			}
		case "foreign_key":
			spec, err := p.parseForeignKey(nested, table.QualifiedName())
			if err != nil {
				return err
			}
			p.recordForeignKey(*table, spec.name)
			foreignKeys = append(foreignKeys, spec)
			return nil
		}
		return p.parseTableBlock(table, unlabeledCheckOrdinal, nested)
	}
	for _, nested := range block.Body.Blocks {
		if nested.Type == dynamicBlockType {
			if err := p.expandDynamic(nested, parseNested); err != nil {
				return err
			}
			continue
		}
		if err := parseNested(nested); err != nil {
			return err
		}
	}
	// The catalog adapter gives the column the first eligible key by name.
	// Use the same order here, so the shape does not depend on file order.
	slices.SortStableFunc(foreignKeys, func(a, b foreignKeySpec) int { return strings.Compare(a.name, b.name) })
	for _, spec := range foreignKeys {
		if err := p.requireForeignKeyLocalColumns(fieldsStart, spec.block, spec); err != nil {
			return err
		}
		p.applyForeignKey(*table, fieldsStart, spec)
	}
	markPrimaryFields(p.db.Fields[fieldsStart:], table.PrimaryKey)
	return nil
}

type tableLabels struct {
	schema string
	name   string
}

func (p *parser) tableLabels(block *hclsyntax.Block) (tableLabels, error) {
	schemaAttr := p.optionalRefName(block.Body.Attributes["schema"])
	switch len(block.Labels) {
	case 1:
		return tableLabels{schema: schemaAttr, name: block.Labels[0]}, nil
	case 2:
		schema := p.schemaOf(block.Labels[0])
		if schemaAttr != "" && schemaAttr != schema {
			return tableLabels{}, p.blockError(block, "table %q schema label conflicts with schema attribute %q", block.Labels[1], schemaAttr)
		}
		return tableLabels{schema: schema, name: block.Labels[1]}, nil
	default:
		return tableLabels{}, p.blockError(block, "table block requires one or two labels")
	}
}

func (p *parser) parseTableBlock(table *schemamodel.Table, unlabeledCheckOrdinal int, block *hclsyntax.Block) error {
	switch block.Type {
	case "column":
		field, err := p.parseColumn(table.StructName, block)
		if err != nil {
			return err
		}
		p.db.Fields = append(p.db.Fields, field)
		if err := p.claimOwnerColumn(block, table, len(p.db.Fields)-1); err != nil {
			return err
		}
	case "primary_key":
		primaryKey, err := p.parsePrimaryKey(block)
		if err != nil {
			return err
		}
		table.PrimaryKey = primaryKey.columns
		table.PrimaryKeyName = primaryKey.name
		table.PrimaryKeyParts = primaryKey.parts
		table.PrimaryKeyInclude = primaryKey.include
		table.PrimaryKeyMethod = primaryKey.method
		table.PrimaryKeyWithoutOverlaps = primaryKey.withoutOverlaps
		return p.claimOwnerKey(block, table, len(p.db.Tables), primaryKey.name, "PRIMARY KEY", primaryKey.columns)
	case "index":
		index, err := p.parseIndex(table.StructName, table.Name, block)
		if err != nil {
			return err
		}
		index.TableName = table.QualifiedName()
		// An index of a type an owner reads in place of the frontend is the
		// owner's: no common index is built, and the owner reads the block.
		if shape, owned, err := p.owners.IndexShape(index.Type); err != nil {
			return p.blockError(block, "%v", err)
		} else if owned {
			return p.claimOwnedIndex(block, index, len(p.db.Tables), shape)
		}
		p.db.Indexes = append(p.db.Indexes, index)
		if err := p.claimOwnerIndex(block, len(p.db.Indexes)-1); err != nil {
			return err
		}
	case "unique":
		constraint, err := p.parseUnique(table.StructName, table.Name, block)
		if err != nil {
			return err
		}
		constraint.Table = table.QualifiedName()
		p.db.Constraints = append(p.db.Constraints, constraint)
		return p.claimOwnerKey(block, table, len(p.db.Constraints)-1, constraint.Name, constraint.Type, constraint.Columns)
	case "check":
		constraint, err := p.parseCheck(table.StructName, table.Name, unlabeledCheckOrdinal, block)
		if err != nil {
			return err
		}
		constraint.Table = table.QualifiedName()
		p.db.Constraints = append(p.db.Constraints, constraint)
	default:
		return p.parseAdditionalTableBlock(table, block)
	}
	return nil
}

func (p *parser) parseAdditionalTableBlock(table *schemamodel.Table, block *hclsyntax.Block) error {
	if p.transactSQL() && block.Type == "fulltext" {
		return p.parseFullText(table, block)
	}
	if p.transactSQL() && (block.Type == "period" || block.Type == "system_versioned") {
		return nil
	}
	if p.mergeTreeStorage() {
		switch block.Type {
		case "sort", "partition":
			return p.mergeTreeKey(table, block)
		case "projection":
			return p.mergeTreeProjection(table, block)
		}
	}
	switch block.Type {
	case "constraint":
		constraint, err := p.parseConstraint(table, block)
		if err != nil {
			return err
		}
		p.db.Constraints = append(p.db.Constraints, constraint)
		return p.claimOwnerKey(block, table, len(p.db.Constraints)-1, constraint.Name, constraint.Type, constraint.Columns)
	case "platform":
		// Parsed before the child walk so duplicate dialect/key pairs are
		// detected across all platform blocks on the table.
	default:
		// The table is appended to the document's tables once its blocks
		// are read, so its position is the next one.
		if shape, owned := p.owners.Lookup(hclext.InTable, block.Type); owned {
			return p.claimOwnerTableBlock(table, len(p.db.Tables), block, shape)
		}
		return p.rejectUnsupportedBlock(block, "table")
	}
	return nil
}

func (p *parser) applyColumnDefault(field *schemamodel.Field, block *hclsyntax.Block) error {
	if err := p.columnDefault(field, block); err != nil {
		return err
	}
	if p.mergeTreeStorage() {
		return p.mergeTreeDefault(field, block)
	}
	return nil
}

func (p *parser) parseColumn(structName string, block *hclsyntax.Block) (schemamodel.Field, error) {
	if len(block.Labels) != 1 {
		return schemamodel.Field{}, p.blockError(block, "column block requires exactly one label")
	}
	name := block.Labels[0]
	typeAttr, ok := block.Body.Attributes["type"]
	if !ok {
		return schemamodel.Field{}, p.blockError(block, "column %q requires type", name)
	}
	if err := p.rejectUnsupportedColumnAttrs(block); err != nil {
		return schemamodel.Field{}, err
	}
	renamedFrom, err := p.renamedFrom(block)
	if err != nil {
		return schemamodel.Field{}, err
	}
	// Once, here, rather than in each of the two body walks below: they both
	// iterate the same blocks, so leaving the gate in their default arms would
	// report a dropped name twice.
	if err := p.rejectUnsupportedColumnBlocks(block); err != nil {
		return schemamodel.Field{}, err
	}
	desired, err := p.parseGeneratedColumn(block)
	if err != nil {
		return schemamodel.Field{}, err
	}
	identity, err := p.parseIdentityColumn(block)
	if err != nil {
		return schemamodel.Field{}, err
	}
	if desired.expression != "" && identity.generation != "" {
		return schemamodel.Field{}, p.blockError(block, "column cannot mix as and identity blocks")
	}
	overrides, err := p.parsePlatformOverrides(block, "column")
	if err != nil {
		return schemamodel.Field{}, err
	}
	enumValues, err := p.stringListAttr(block, "enum")
	if err != nil {
		return schemamodel.Field{}, err
	}
	apiName, err := p.stringAttr(block, "api_name", "column")
	if err != nil {
		return schemamodel.Field{}, err
	}
	apiNames, err := p.targetNames(block, "column")
	if err != nil {
		return schemamodel.Field{}, err
	}
	apiType, err := p.stringAttr(block, "api_type", "column")
	if err != nil {
		return schemamodel.Field{}, err
	}
	apiExpose, err := p.stringAttr(block, "api_expose", "column")
	if err != nil {
		return schemamodel.Field{}, err
	}

	columnType, typeRawSQL, err := p.columnTypeName(block, typeAttr)
	if err != nil {
		return schemamodel.Field{}, err
	}
	flags, err := p.columnFlags(block)
	if err != nil {
		return schemamodel.Field{}, err
	}

	field := schemamodel.Field{
		StructName:          structName,
		FieldName:           name,
		Name:                name,
		RenamedFrom:         renamedFrom,
		APIName:             apiName,
		APINames:            apiNames,
		APIType:             apiType,
		APIExpose:           apiExpose,
		Type:                columnType,
		TypeRawSQL:          typeRawSQL,
		TypeIsDeclaredText:  p.typeAlias(typeAttr.Expr) != "",
		Nullable:            flags.nullable,
		AutoInc:             flags.autoIncrement || identity.generation != "",
		IdentityGeneration:  identity.generation,
		IdentityStart:       identity.start,
		IdentityIncrement:   identity.increment,
		Unique:              flags.unique,
		GeneratedExpression: desired.expression,
		GeneratedKind:       desired.kind,
		UniqueExpr:          p.optionalSQLExpression(block.Body.Attributes["unique_expr"]),
		Enum:                enumValues,
		Check:               p.optionalSQLExpression(block.Body.Attributes["check"]),
		CheckName:           p.optionalString(block.Body.Attributes["check_name"]),
		IdentityOptions:     identity.options,
		Collate:             firstNonEmpty(p.optionalString(block.Body.Attributes["collate"]), p.optionalString(block.Body.Attributes["collation"])),
		Comment:             p.optionalString(block.Body.Attributes["comment"]),
		Overrides:           overrides,
	}
	if err := p.applyColumnDefault(&field, block); err != nil {
		return schemamodel.Field{}, err
	}
	err = p.applyMySQLProperties(&field, block)
	return field, err
}

// applyMySQLProperties reads a column's charset and on_update, which are the
// MySQL family's, and its secondary, which is MySQL's: Atlas reads them from its
// MySQL driver only. They become the platform properties of the targets that
// read them, where their owner does.
func (p *parser) applyMySQLProperties(field *schemamodel.Field, block *hclsyntax.Block) error {
	secondary, err := p.boolProperty(block, secondaryAttribute, "column")
	if err != nil {
		return err
	}
	field.Overrides = atlasProperties(field.Overrides, columnProperties, map[string]string{
		"charset":          p.optionalString(block.Body.Attributes["charset"]),
		"on_update":        p.optionalSQLExpression(block.Body.Attributes["on_update"]),
		secondaryAttribute: secondary,
	})
	return nil
}

type generatedColumnSpec struct {
	expression string
	kind       string
}

func (p *parser) parseGeneratedColumn(block *hclsyntax.Block) (generatedColumnSpec, error) {
	attr := block.Body.Attributes["as"]
	var asBlocks []*hclsyntax.Block
	for _, nested := range block.Body.Blocks {
		switch nested.Type {
		case "as":
			asBlocks = append(asBlocks, nested)
		case "identity", "platform":
			continue
		default:
			// Already gated by rejectUnsupportedColumnBlocks.
			continue
		}
	}
	if attr != nil && len(asBlocks) > 0 {
		return generatedColumnSpec{}, p.blockError(asBlocks[0], "column cannot mix as attribute with as block")
	}
	if len(asBlocks) > 1 {
		return generatedColumnSpec{}, p.blockError(asBlocks[1], "column can contain at most one as block")
	}
	if attr != nil {
		return generatedColumnSpec{expression: p.exprString(attr)}, nil
	}
	if len(asBlocks) == 0 {
		return generatedColumnSpec{}, nil
	}

	asBlock := asBlocks[0]
	if err := p.rejectUnsupportedGeneratedColumnAttrs(asBlock); err != nil {
		return generatedColumnSpec{}, err
	}
	exprAttr := asBlock.Body.Attributes["expr"]
	if exprAttr == nil {
		return generatedColumnSpec{}, p.blockError(asBlock, "column as block requires expr")
	}
	return generatedColumnSpec{
		expression: p.exprString(exprAttr),
		kind:       strings.ToUpper(p.optionalString(asBlock.Body.Attributes["type"])),
	}, nil
}

type identityColumnSpec struct {
	generation string
	start      string
	increment  string
	options    string
}

func (p *parser) parseIdentityColumn(block *hclsyntax.Block) (identityColumnSpec, error) {
	var identityBlocks []*hclsyntax.Block
	for _, nested := range block.Body.Blocks {
		switch nested.Type {
		case "identity":
			identityBlocks = append(identityBlocks, nested)
		case "as", "platform":
			continue
		default:
			// Already gated by rejectUnsupportedColumnBlocks.
			continue
		}
	}
	if len(identityBlocks) == 0 {
		return identityColumnSpec{}, nil
	}
	if len(identityBlocks) > 1 {
		return identityColumnSpec{}, p.blockError(identityBlocks[1], "column can contain at most one identity block")
	}

	identityBlock := identityBlocks[0]
	if err := p.rejectUnsupportedIdentityColumnAttrs(identityBlock); err != nil {
		return identityColumnSpec{}, err
	}
	start := identityBlock.Body.Attributes["start"]
	if seed := identityBlock.Body.Attributes["seed"]; seed != nil {
		if start != nil {
			return identityColumnSpec{}, p.attributeError(seed, "identity cannot set both seed and start")
		}
		start = seed
	}
	desired := p.optionalString(identityBlock.Body.Attributes["generated"])
	generation := normalizeIdentityGeneration(desired)
	if generation == "" {
		if desired != "" {
			return identityColumnSpec{}, p.blockError(identityBlock, "unsupported identity generated value %q", desired)
		}
		generation = "BY_DEFAULT"
		if dialect, ok := platform.Lookup(p.dialect); ok && dialect.Atlas.HCL.IdentityDefaultsToAlways {
			generation = "ALWAYS"
		}
	}
	return identityColumnSpec{
		generation: generation,
		start:      p.optionalString(start),
		increment:  p.optionalString(identityBlock.Body.Attributes["increment"]),
		options:    p.optionalString(identityBlock.Body.Attributes["options"]),
	}, nil
}

func (p *parser) parseIndexKey(block *hclsyntax.Block) (schemamodel.Index, error) {
	// Gated before the mix check so a dropped block name does not read as an
	// `on` block and turn tolerance into "cannot mix columns with on blocks".
	onBlocks, err := p.indexOnBlocks(block)
	if err != nil {
		return schemamodel.Index{}, err
	}
	if block.Body.Attributes["columns"] != nil && len(onBlocks) > 0 {
		return schemamodel.Index{}, p.blockError(onBlocks[0], "index cannot mix columns attribute with on blocks")
	}
	columns, err := p.parseColumnsAttr(block, "columns")
	if err != nil {
		return schemamodel.Index{}, err
	}
	include, err := p.parseColumnsAttr(block, "include")
	if err != nil {
		return schemamodel.Index{}, err
	}
	var parts []schemamodel.IndexPart
	if len(columns) == 0 {
		columns, parts, err = p.parseIndexParts(onBlocks)
		if err != nil {
			return schemamodel.Index{}, err
		}
	}
	indexType := p.optionalString(block.Body.Attributes["type"])
	if p.transactSQL() {
		indexType, err = p.specialIndexKind(block, indexType, len(columns))
		if err != nil {
			return schemamodel.Index{}, err
		}
	}
	if len(columns) == 0 && !p.columnstoreTableIndex(indexType) {
		return schemamodel.Index{}, p.blockError(block, "index %q requires columns or parts", block.Labels[0])
	}
	return schemamodel.Index{Fields: columns, Parts: parts, Type: indexType, IncludeColumns: include}, nil
}

func (p *parser) parseIndex(structName, tableName string, block *hclsyntax.Block) (schemamodel.Index, error) {
	if len(block.Labels) != 1 {
		return schemamodel.Index{}, p.blockError(block, "index block requires exactly one label")
	}
	definition, err := p.parseIndexKey(block)
	if err != nil {
		return schemamodel.Index{}, err
	}
	indexType := definition.Type
	if err := p.rejectUnsupportedIndexAttrs(block); err != nil {
		return schemamodel.Index{}, err
	}
	storageParams, unstated, err := p.parseIndexStorage(block)
	if err != nil {
		return schemamodel.Index{}, err
	}
	operator, err := p.stringAttr(block, "ops", "index")
	if err != nil {
		return schemamodel.Index{}, err
	}
	nullsDistinct, err := p.optionalBoolPtr(block, "nulls_distinct", "index")
	if err != nil {
		return schemamodel.Index{}, err
	}
	parserName := p.optionalString(block.Body.Attributes["parser"])
	if parserName != "" && !strings.EqualFold(indexType, "FULLTEXT") {
		return schemamodel.Index{}, p.blockError(block, "index parser requires FULLTEXT type")
	}
	unique, err := p.optionalBool(block, "unique", "index", false)
	if err != nil {
		return schemamodel.Index{}, err
	}
	if nullsDistinct != nil && !unique {
		return schemamodel.Index{}, p.blockError(block, "index nulls_distinct requires unique = true")
	}
	overrides, err := p.parsePlatformOverrides(block, "index")
	if err != nil {
		return schemamodel.Index{}, err
	}
	if attr := block.Body.Attributes["granularity"]; p.mergeTreeStorage() && attr != nil {
		overrides, err = p.mergeTreeGranularity(block, overrides, attr)
		if err != nil {
			return schemamodel.Index{}, err
		}
	}
	return schemamodel.Index{
		StructName:     structName,
		Name:           block.Labels[0],
		Fields:         definition.Fields,
		Parts:          definition.Parts,
		Unique:         unique,
		NullsDistinct:  nullsDistinct,
		Type:           indexType,
		Operator:       operator,
		Condition:      p.optionalString(block.Body.Attributes["where"]),
		Comment:        p.optionalString(block.Body.Attributes["comment"]),
		IncludeColumns: definition.IncludeColumns,
		StorageParams:  storageParams,
		Unstated:       unstated,
		Overrides:      IndexOverrides(overrides, map[string]string{"parser": parserName}),
		TableName:      tableName,
	}, nil
}

// parseIndexStorage reads the storage parameters of an index block, and names
// the clauses the block has no attribute for. Where
// PTAH_POSTGRES_INDEX_STORAGE_PARAMS is on, a document states every storage
// parameter in storage_params, and one it leaves out is one the index has not.
func (p *parser) parseIndexStorage(block *hclsyntax.Block) (map[string]string, schemamodel.IndexUnstated, error) {
	unstated := schemamodel.UnstatedIndexClauses()
	params, err := p.parseIndexStorageParams(block)
	if err != nil {
		return nil, unstated, err
	}
	carriesStorage, err := pgindexstorage.CarryAll()
	unstated.StorageParams = !carriesStorage
	return params, unstated, err
}

func (p *parser) parseConstraint(table *schemamodel.Table, block *hclsyntax.Block) (schemamodel.Constraint, error) {
	constraintType, err := p.constraintKind(block)
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	columns, err := p.stringListAttr(block, "columns")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	include, err := p.stringListAttr(block, "include")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	foreignColumns, err := p.stringListAttr(block, "foreign_columns")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	nullsDistinct, err := p.optionalBoolPtr(block, "nulls_distinct", "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	usingMethod, err := p.stringAttr(block, "using", "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	checkExpression, err := p.stringAttr(block, "check", "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	foreignTable, err := p.stringAttr(block, "foreign_table", "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	onDelete, err := p.stringAttr(block, "on_delete", "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	onUpdate, err := p.stringAttr(block, "on_update", "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	comment, err := p.stringAttr(block, "comment", "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	withoutOverlaps, err := p.optionalBool(block, "without_overlaps", "constraint", false)
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	period, err := p.optionalBool(block, "period", "constraint", false)
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	// A CHECK or foreign key that does not fit its Atlas block is written
	// here, disabled or not; the renderer refuses the state on any other kind.
	disabled, err := p.optionalBool(block, "disabled", "constraint", false)
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	deferrable, initially, err := p.parseDeferral(block, "constraint")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	constraint := schemamodel.Constraint{
		StructName:      table.StructName,
		Name:            block.Labels[0],
		Type:            constraintType,
		Table:           table.QualifiedName(),
		UsingMethod:     usingMethod,
		CheckExpression: checkExpression,
		Columns:         columns,
		IncludeColumns:  include,
		NullsDistinct:   nullsDistinct,
		ForeignTable:    foreignTable,
		ForeignColumns:  foreignColumns,
		OnDelete:        onDelete,
		OnUpdate:        onUpdate,
		Comment:         comment,
		WithoutOverlaps: withoutOverlaps,
		Period:          period,
		Disabled:        disabled,
		Deferrable:      deferrable,
		Initially:       initially,
	}
	if err := temporalkeys.CheckConstraint(constraint); err != nil {
		return schemamodel.Constraint{}, p.blockError(block, "%v", err)
	}
	return constraint, nil
}

// constraintKind checks the shape of a constraint block, one label and only
// the attributes it takes, and returns the common kind its type attribute
// names, in upper case.
func (p *parser) constraintKind(block *hclsyntax.Block) (string, error) {
	if len(block.Labels) != 1 {
		return "", p.blockError(block, "constraint block requires exactly one label")
	}
	if err := p.rejectNestedBlocks(block, "constraint"); err != nil {
		return "", err
	}
	if err := p.rejectUnsupportedConstraintAttrs(block); err != nil {
		return "", err
	}
	constraintType, err := p.stringAttr(block, "type", "constraint")
	if err != nil {
		return "", err
	}
	constraintType = strings.ToUpper(strings.TrimSpace(constraintType))
	if constraintType == "" {
		return "", p.blockError(block, "constraint %q requires type", block.Labels[0])
	}
	if !constraintkind.Valid(constraintType) {
		return "", p.blockError(block, "constraint %q has unsupported common kind %q", block.Labels[0], constraintType)
	}
	return constraintType, nil
}

func (p *parser) parsePlatformOverrides(block *hclsyntax.Block, owner string) (map[string]map[string]string, error) {
	overrides := make(map[string]map[string]string)
	for _, platformBlock := range block.Body.Blocks {
		if platformBlock.Type != "platform" {
			continue
		}
		if err := p.parsePlatformBlock(overrides, platformBlock, owner); err != nil {
			return nil, err
		}
	}
	if len(overrides) == 0 {
		return nil, nil
	}
	return overrides, nil
}

func (p *parser) parsePlatformBlock(
	overrides map[string]map[string]string,
	block *hclsyntax.Block,
	owner string,
) error {
	if len(block.Labels) != 1 || strings.TrimSpace(block.Labels[0]) == "" {
		return p.blockError(block, "%s platform block requires exactly one dialect label", owner)
	}
	for name := range block.Body.Attributes {
		return p.blockError(block, "unsupported %s platform attribute %q", owner, name)
	}
	dialect := block.Labels[0]
	if overrides[dialect] == nil {
		overrides[dialect] = make(map[string]string)
	}
	for _, overrideBlock := range block.Body.Blocks {
		if overrideBlock.Type != "override" {
			if err := p.rejectUnsupportedBlock(overrideBlock, owner+" platform"); err != nil {
				return err
			}
			continue
		}
		override, err := p.parsePlatformOverride(overrideBlock, owner)
		if err != nil {
			return err
		}
		if _, exists := overrides[dialect][override.key]; exists {
			return p.blockError(
				overrideBlock,
				"%s platform override %q for dialect %q is duplicated",
				owner,
				override.key,
				dialect,
			)
		}
		overrides[dialect][override.key] = override.value
	}
	return nil
}

type platformOverride struct {
	key   string
	value string
}

// parsePlatformOverride parses one `override` block. The caller has already
// gated any other block type through the unknown-name policy.
func (p *parser) parsePlatformOverride(block *hclsyntax.Block, owner string) (platformOverride, error) {
	if len(block.Labels) != 1 || strings.TrimSpace(block.Labels[0]) == "" {
		return platformOverride{}, p.blockError(block, "%s platform override requires exactly one key label", owner)
	}
	if err := p.rejectNestedBlocks(block, owner+" platform override"); err != nil {
		return platformOverride{}, err
	}
	if err := p.rejectUnsupportedAttrs(
		block,
		map[string]bool{"value": true},
		owner+" platform override",
	); err != nil {
		return platformOverride{}, err
	}
	if block.Body.Attributes["value"] == nil {
		return platformOverride{}, p.blockError(block, "%s platform override %q requires value", owner, block.Labels[0])
	}
	value, err := p.stringAttr(block, "value", owner+" platform override")
	if err != nil {
		return platformOverride{}, err
	}
	return platformOverride{key: block.Labels[0], value: value}, nil
}

func (p *parser) parseUnique(structName, tableName string, block *hclsyntax.Block) (schemamodel.Constraint, error) {
	if len(block.Labels) != 1 {
		return schemamodel.Constraint{}, p.blockError(block, "unique block requires exactly one label")
	}
	if err := p.rejectUnsupportedUniqueAttrs(block); err != nil {
		return schemamodel.Constraint{}, err
	}
	columns, err := p.parseColumnsAttr(block, "columns")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	if len(columns) == 0 {
		return schemamodel.Constraint{}, p.blockError(block, "unique %q requires columns", block.Labels[0])
	}
	include, err := p.parseColumnsAttr(block, "include")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	nullsDistinct, err := p.optionalBoolPtr(block, "nulls_distinct", "unique")
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	// A unique block names no index of its own; GIST is the one a temporal
	// key is built on.
	withoutOverlaps, err := p.temporalKey(block, "unique", fmt.Sprintf("unique %q", block.Labels[0]))
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	if withoutOverlaps && len(columns) < 2 {
		return schemamodel.Constraint{}, p.blockError(block,
			"unique %q has without_overlaps and fewer than two columns", block.Labels[0])
	}
	return schemamodel.Constraint{
		StructName:      structName,
		Name:            block.Labels[0],
		Type:            "UNIQUE",
		Table:           tableName,
		Columns:         columns,
		IncludeColumns:  include,
		NullsDistinct:   nullsDistinct,
		WithoutOverlaps: withoutOverlaps,
	}, nil
}

func (p *parser) parseIndexStorageParams(block *hclsyntax.Block) (map[string]string, error) {
	pagePerRange := block.Body.Attributes["page_per_range"]
	pagesPerRange := block.Body.Attributes["pages_per_range"]
	if pagePerRange != nil && pagesPerRange != nil {
		return nil, p.blockError(block, "index cannot set both page_per_range and pages_per_range")
	}
	params := make(map[string]string)
	if pagePerRange != nil {
		params["pages_per_range"] = p.exprString(pagePerRange)
	}
	if pagesPerRange != nil {
		params["pages_per_range"] = p.exprString(pagesPerRange)
	}
	attr := block.Body.Attributes["storage_params"]
	var settings *hclsyntax.Block
	for _, child := range block.Body.Blocks {
		if child.Type != "storage_params" {
			continue
		}
		if attr != nil || settings != nil || len(child.Labels) != 0 || len(child.Body.Blocks) != 0 {
			return nil, p.blockError(child, "index allows one unlabeled storage_params block or object")
		}
		settings = child
	}
	if attr != nil || settings != nil {
		carryEverything, err := pgindexstorage.CarryAll()
		if err != nil {
			return nil, err
		}
		if !carryEverything {
			return nil, p.blockError(block,
				"index sets storage_params, which needs %s=true; without it a document states no storage "+
					"parameter but page_per_range, and one taken out of storage_params would stay on the index",
				pgindexstorage.EnvVar)
		}
		extra, err := p.indexStorageParamsMap(block, attr, settings)
		if err != nil {
			return nil, err
		}
		for name, value := range extra {
			if _, taken := params[name]; taken {
				return nil, p.blockError(block, "index sets %s both directly and in storage_params", name)
			}
			params[name] = value
		}
	}
	if len(params) == 0 {
		return nil, nil
	}
	return params, nil
}

// indexStorageParamsMap reads the `storage_params` object into the model's
// string map.
//
// Values are read as strings whatever they were written as, because that is
// what the model holds and what CREATE INDEX takes: `m = 32` and `m = "32"`
// both describe the same index, and accepting only one spelling would make a
// hand-written document fail for a reason about quoting rather than about
// PostgreSQL.
func (p *parser) indexStorageParamsMap(block *hclsyntax.Block, attr *hclsyntax.Attribute, settings *hclsyntax.Block) (map[string]string, error) {
	values := make(map[string]cty.Value)
	if settings != nil {
		for _, name := range sortedAttrNames(settings.Body.Attributes) {
			child := settings.Body.Attributes[name]
			value, diags := child.Expr.Value(p.ctx)
			if diags.HasErrors() {
				return nil, p.evaluationFailed(diags)
			}
			values[name] = value
		}
	} else {
		value, diags := attr.Expr.Value(p.ctx)
		if diags.HasErrors() || !value.IsKnown() || value.IsNull() || !value.Type().IsObjectType() {
			return nil, p.blockError(block, "storage_params must be an object of name = value pairs")
		}
		values = value.AsValueMap()
	}
	params := make(map[string]string)
	for _, key := range slices.Sorted(maps.Keys(values)) {
		item := values[key]
		name := unescapeText(key)
		if item.IsNull() {
			return nil, p.blockError(block, "storage_params %q has no value", name)
		}
		converted, err := convert.Convert(item, cty.String)
		if err != nil {
			return nil, p.blockError(block, "storage_params %q is not a value CREATE INDEX takes", name)
		}
		params[name] = textOf(converted)
	}
	return params, nil
}

// indexOnBlocks returns the index body's `on` blocks. Platform blocks are
// consumed by parsePlatformOverrides; unknown names pass through the gate.
func (p *parser) indexOnBlocks(block *hclsyntax.Block) ([]*hclsyntax.Block, error) {
	onBlocks := make([]*hclsyntax.Block, 0, len(block.Body.Blocks))
	for _, nested := range block.Body.Blocks {
		if nested.Type == "platform" || nested.Type == "storage_params" {
			continue
		}
		if nested.Type != "on" {
			if err := p.rejectUnsupportedBlock(nested, "index"); err != nil {
				return nil, err
			}
			continue
		}
		onBlocks = append(onBlocks, nested)
	}
	return onBlocks, nil
}

func (p *parser) parseIndexParts(onBlocks []*hclsyntax.Block) ([]string, []schemamodel.IndexPart, error) {
	var columns []string
	var parts []schemamodel.IndexPart
	for _, nested := range onBlocks {
		if err := p.rejectUnsupportedIndexOnAttrs(nested); err != nil {
			return nil, nil, err
		}
		columnAttr := nested.Body.Attributes["column"]
		exprAttr := nested.Body.Attributes["expr"]
		if columnAttr == nil && exprAttr == nil {
			return nil, nil, p.blockError(nested, "index on block requires column or expr")
		}
		if columnAttr != nil && exprAttr != nil {
			return nil, nil, p.blockError(nested, "index on block cannot set both column and expr")
		}
		desc, err := p.optionalBool(nested, "desc", "index on", false)
		if err != nil {
			return nil, nil, err
		}
		nullsOrder, err := p.indexPartNullsOrder(nested)
		if err != nil {
			return nil, nil, err
		}
		operator := p.optionalSQLExpression(nested.Body.Attributes["ops"])
		prefix := p.optionalRawExpr(nested.Body.Attributes["prefix"])
		if columnAttr != nil {
			column, err := p.columnNameFromExpr(nested, "index on", columnAttr)
			if err != nil {
				return nil, nil, err
			}
			columns = append(columns, column)
			parts = append(parts, schemamodel.IndexPart{
				Name:       column,
				Operator:   operator,
				Prefix:     prefix,
				Desc:       desc,
				NullsOrder: nullsOrder,
			})
			continue
		}
		if prefix != "" {
			return nil, nil, p.blockError(nested, "index on prefix requires column")
		}
		expr := p.exprString(exprAttr)
		columns = append(columns, expr)
		parts = append(parts, schemamodel.IndexPart{
			Expr:       expr,
			Operator:   operator,
			Desc:       desc,
			NullsOrder: nullsOrder,
		})
	}
	return columns, parts, nil
}

// indexPartNullsOrder reads the NULLS ordering of one index key.
//
// The two attributes are the spelling the community binary's own
// `schema inspect` emits for a PostgreSQL index, so a file it produced was
// reaching Ptah with the ordering silently dropped by the unknown-attribute
// tolerance -- the property was accepted and then ignored. Only an ordering
// that deviates from the direction's default is recorded, matching what
// #1271's reader does with pg_index.indoption, so an explicit
// `nulls_last = true` on an ascending key stays equal to an omitted one
// instead of planning a rebuild (issue #1272).
//
// Setting both to true is refused rather than resolved: a key has one NULLS
// ordering, and picking one of the two for the author would be a guess.
func (p *parser) indexPartNullsOrder(block *hclsyntax.Block) (string, error) {
	first, err := p.optionalBool(block, "nulls_first", "index on", false)
	if err != nil {
		return "", err
	}
	last, err := p.optionalBool(block, "nulls_last", "index on", false)
	if err != nil {
		return "", err
	}
	if first && last {
		return "", p.blockError(block, "index on cannot set both nulls_first and nulls_last")
	}
	if first {
		return schemamodel.NullsOrderFirst, nil
	}
	if last {
		return schemamodel.NullsOrderLast, nil
	}
	return "", nil
}

type primaryKeySpec struct {
	// name is the block's label, the name the author gave the key, empty
	// where the block has none. It reaches the comparison as a written name,
	// as a `check` or an `index` label does.
	name    string
	columns []string
	parts   []schemamodel.PrimaryKeyPart
	include []string
	// method is the `type` attribute, HASH or empty; see [mysqlindex.Method].
	// The pinned community binary writes `type = HASH` for a MariaDB
	// primary key built USING HASH (stokaro/ptah#3853).
	method string
	// withoutOverlaps is the `without_overlaps` attribute: WITHOUT OVERLAPS on
	// the last column, which a range or multirange carries (PostgreSQL 18).
	withoutOverlaps bool
}

func (p *parser) parsePrimaryKey(block *hclsyntax.Block) (primaryKeySpec, error) {
	if len(block.Labels) > 1 {
		return primaryKeySpec{}, p.blockError(block, "primary_key block accepts at most one label")
	}
	spec, err := p.parsePrimaryKeyBody(block)
	if err != nil {
		return primaryKeySpec{}, err
	}
	if len(block.Labels) == 1 {
		if err := p.refusePrimaryKeyLabel(block, block.Labels[0]); err != nil {
			return primaryKeySpec{}, err
		}
		spec.name = block.Labels[0]
	}
	return spec, nil
}

// refusePrimaryKeyLabel refuses a primary_key label on a dialect whose
// server cannot give the key that name, so the name would be dropped where
// the key is created, without a word ([schemaprep.PrimaryKeyNameRefusal]).
// The refusal is the parser's, with the block's position; every other schema
// format is refused by the same rule after it is read.
func (p *parser) refusePrimaryKeyLabel(block *hclsyntax.Block, label string) error {
	if reason := schemaprep.PrimaryKeyNameRefusal(p.dialect, label); reason != "" {
		return p.blockError(block, "primary_key label %q: %s, so the key cannot carry the name; remove the label", label, reason)
	}
	return nil
}

func (p *parser) parsePrimaryKeyBody(block *hclsyntax.Block) (primaryKeySpec, error) {
	if err := p.rejectUnsupportedPrimaryKeyAttrs(block); err != nil {
		return primaryKeySpec{}, err
	}
	withoutOverlaps, err := p.temporalKey(block, "primary_key", "primary_key", "BTREE", "HASH")
	if err != nil {
		return primaryKeySpec{}, err
	}
	include, err := p.parseColumnsAttr(block, "include")
	if err != nil {
		return primaryKeySpec{}, err
	}
	if block.Body.Attributes["columns"] != nil {
		if len(block.Body.Blocks) > 0 {
			return primaryKeySpec{}, p.blockError(block.Body.Blocks[0], "primary_key cannot mix columns attribute with on blocks")
		}
		columns, err := p.parseColumnsAttr(block, "columns")
		if err != nil {
			return primaryKeySpec{}, err
		}
		if withoutOverlaps && len(columns) < 2 {
			return primaryKeySpec{}, p.blockError(block, "primary_key has without_overlaps and fewer than two columns")
		}
		return primaryKeySpec{columns: columns, parts: primaryKeyParts(columns), include: include,
			method: p.primaryKeyMethod(block), withoutOverlaps: withoutOverlaps}, nil
	}

	parts, err := p.parsePrimaryKeyParts(block)
	if err != nil {
		return primaryKeySpec{}, err
	}
	columns := make([]string, 0, len(parts))
	for _, part := range parts {
		columns = append(columns, part.Name)
	}
	if withoutOverlaps && len(columns) < 2 {
		return primaryKeySpec{}, p.blockError(block, "primary_key has without_overlaps and fewer than two columns")
	}
	return primaryKeySpec{columns: columns, parts: parts, include: include,
		method: p.primaryKeyMethod(block), withoutOverlaps: withoutOverlaps}, nil
}

// primaryKeyMethod is the access method a primary_key block's `type` asks for,
// which [parser.temporalKey] has admitted. A temporal key records none: the
// GIST it may name is the index the clause builds, not a method to render.
func (p *parser) primaryKeyMethod(block *hclsyntax.Block) string {
	return mysqlindex.Method(p.optionalString(block.Body.Attributes["type"]))
}

// temporalKey reads the `without_overlaps` of a block of kind primary_key or
// unique, and admits the block's `type` against it. A temporal key is always
// backed by a GiST index, so it may name GIST or leave the type out, as the
// public Atlas HCL reference says; any other type on it is refused. A plain key
// takes one of the plain types or none, and GIST there describes a key
// PostgreSQL does not build, so the file is refused rather than read as one key
// or the other (stokaro/ptah#6330). owner names the block in a refusal.
func (p *parser) temporalKey(block *hclsyntax.Block, kind, owner string, plain ...string) (bool, error) {
	withoutOverlaps, err := p.optionalBool(block, "without_overlaps", kind, false)
	if err != nil {
		return false, err
	}
	keyType := strings.ToUpper(p.optionalString(block.Body.Attributes["type"]))
	switch {
	case keyType == "", keyType == "GIST" && withoutOverlaps:
		return withoutOverlaps, nil
	case keyType == "GIST":
		return false, p.blockError(block, "%s has type GIST and no without_overlaps; "+
			"PostgreSQL backs only a temporal key with a GiST index", owner)
	case !slices.Contains(plain, keyType):
		return false, p.blockError(block, "unsupported %s type %q", kind, keyType)
	case withoutOverlaps:
		return false, p.blockError(block, "%s has without_overlaps and type %s; "+
			"a temporal key is backed by a GiST index", owner, keyType)
	default:
		return false, nil
	}
}

func (p *parser) parsePrimaryKeyParts(block *hclsyntax.Block) ([]schemamodel.PrimaryKeyPart, error) {
	parts := make([]schemamodel.PrimaryKeyPart, 0, len(block.Body.Blocks))
	for _, nested := range block.Body.Blocks {
		if nested.Type != "on" {
			if err := p.rejectUnsupportedBlock(nested, "primary_key"); err != nil {
				return nil, err
			}
			continue
		}
		if err := p.rejectUnsupportedPrimaryKeyOnAttrs(nested); err != nil {
			return nil, err
		}
		attr := nested.Body.Attributes["column"]
		if attr == nil {
			return nil, p.blockError(nested, "primary_key on block requires column")
		}
		name, err := p.columnNameFromExpr(nested, "primary_key on", attr)
		if err != nil {
			return nil, err
		}
		desc, err := p.optionalBool(nested, "desc", "primary_key on", false)
		if err != nil {
			return nil, err
		}
		parts = append(parts, schemamodel.PrimaryKeyPart{
			Name:   name,
			Prefix: p.optionalRawExpr(nested.Body.Attributes["prefix"]),
			Desc:   desc,
		})
	}
	// Dropped block names leave no key parts behind.
	if len(parts) == 0 {
		return nil, p.blockError(block, "primary_key requires columns attribute or on blocks")
	}
	return parts, nil
}

func primaryKeyParts(columns []string) []schemamodel.PrimaryKeyPart {
	parts := make([]schemamodel.PrimaryKeyPart, 0, len(columns))
	for _, column := range columns {
		parts = append(parts, schemamodel.PrimaryKeyPart{Name: column})
	}
	return parts
}

type foreignKeySpec struct {
	block          *hclsyntax.Block
	name           string
	columns        []string
	foreignTable   string
	foreignColumns []string
	onDelete       string
	onUpdate       string
	deferrable     bool
	initially      string
	// period is the `period` attribute: PERIOD on the last column of each
	// side (PostgreSQL 18).
	period bool
	// disabled is the `disabled` attribute: a key the server keeps and checks
	// no row against (SQL Server NOCHECK CONSTRAINT).
	disabled bool
}

func (p *parser) parseForeignKey(block *hclsyntax.Block, owner string) (foreignKeySpec, error) {
	if len(block.Labels) != 1 {
		return foreignKeySpec{}, p.blockError(block, "foreign_key block requires exactly one label")
	}
	if err := p.rejectUnsupportedForeignKeyAttrs(block); err != nil {
		return foreignKeySpec{}, err
	}
	deferrable, initially, err := p.parseDeferral(block, "foreign_key")
	if err != nil {
		return foreignKeySpec{}, err
	}
	period, err := p.optionalBool(block, "period", "foreign_key", false)
	if err != nil {
		return foreignKeySpec{}, err
	}
	disabled, err := p.optionalBool(block, "disabled", "foreign_key", false)
	if err != nil {
		return foreignKeySpec{}, err
	}
	columns, err := p.parseColumnRefsAttr(block, "columns")
	if err != nil {
		return foreignKeySpec{}, err
	}
	refColumns, err := p.parseColumnRefsAttr(block, "ref_columns")
	if err != nil {
		return foreignKeySpec{}, err
	}
	if len(columns) == 0 || len(refColumns) == 0 {
		return foreignKeySpec{}, p.blockError(block, "foreign_key %q requires columns and ref_columns", block.Labels[0])
	}
	if len(columns) != len(refColumns) {
		return foreignKeySpec{}, p.blockError(block, "foreign_key %q requires matching columns and ref_columns counts", block.Labels[0])
	}
	if period && len(columns) < 2 {
		return foreignKeySpec{}, p.blockError(block, "foreign_key %q has period and fewer than two columns", block.Labels[0])
	}

	localColumns := make([]string, 0, len(columns))
	foreignColumns := make([]string, 0, len(refColumns))
	foreignTable := cmp.Or(refColumns[0].table, owner)
	for _, refColumn := range refColumns {
		if cmp.Or(refColumn.table, owner) != foreignTable {
			return foreignKeySpec{}, p.blockError(block, "foreign_key %q ref_columns must target one table", block.Labels[0])
		}
		foreignColumns = append(foreignColumns, refColumn.column)
	}
	for _, column := range columns {
		if column.column == "" {
			return foreignKeySpec{}, p.blockError(block, "foreign_key %q requires column refs", block.Labels[0])
		}
		localColumns = append(localColumns, column.column)
	}

	spec := foreignKeySpec{
		block:          block,
		name:           block.Labels[0],
		columns:        localColumns,
		foreignTable:   foreignTable,
		foreignColumns: foreignColumns,
		onDelete:       p.optionalString(block.Body.Attributes["on_delete"]),
		onUpdate:       p.optionalString(block.Body.Attributes["on_update"]),
		deferrable:     deferrable,
		initially:      initially,
		period:         period,
		disabled:       disabled,
	}
	// The shared check refuses the actions a PERIOD key cannot take, as it
	// does for the constraint block and the other sources.
	if err := temporalkeys.CheckConstraint(schemamodel.Constraint{
		Name: spec.name, Type: "FOREIGN KEY", Columns: spec.columns, ForeignTable: spec.foreignTable,
		ForeignColumns: spec.foreignColumns, OnDelete: spec.onDelete, OnUpdate: spec.onUpdate, Period: spec.period,
	}); err != nil {
		return foreignKeySpec{}, p.blockError(block, "%v", err)
	}
	return spec, nil
}

// parseDeferral reads the two attributes that decide when a foreign_key or a
// constraint block's constraint is checked. kind is the block, as an error
// names it.
//
// A timing alone implies deferrable. An explicit false allows only immediate
// checks. Omit that timing from the model because the renderer takes any
// timing on a foreign key to mean DEFERRABLE.
func (p *parser) parseDeferral(block *hclsyntax.Block, kind string) (deferrable bool, initially string, err error) {
	initially = strings.ToLower(strings.TrimSpace(p.optionalString(block.Body.Attributes["initially"])))
	switch initially {
	case "", "deferred", "immediate":
	default:
		return false, "", p.blockError(block,
			"%s %q initially %q is neither deferred nor immediate", kind, block.Labels[0], initially)
	}
	if attr := block.Body.Attributes["deferrable"]; kind == "foreign_key" && attr != nil {
		name, _ := rootTraversalName(attr.Expr)
		if name == "INITIALLY_DEFERRED" || name == "INITIALLY_IMMEDIATE" {
			timing := strings.ToLower(strings.TrimPrefix(name, "INITIALLY_"))
			if initially != "" && initially != timing {
				return false, "", p.attributeError(attr, "deferrable timing conflicts with initially")
			}
			return true, timing, nil
		}
	}
	deferrable, err = p.optionalBool(block, "deferrable", kind, initially != "")
	if err != nil {
		return false, "", err
	}
	if !deferrable {
		if initially == "deferred" {
			return false, "", p.blockError(block,
				"%s %q cannot be initially deferred with deferrable = false", kind, block.Labels[0])
		}
		return false, "", nil
	}
	return deferrable, initially, nil
}

func (p *parser) applyForeignKey(table schemamodel.Table, fieldsStart int, spec foreignKeySpec) {
	// A column carries at most one key, with no room for disabled state.
	// An anonymous table key has to remain anonymous. Rendering it as a
	// field declaration would supply a name the schema never declared.
	if len(spec.columns) == 1 && !spec.disabled && spec.name != "" {
		for i := fieldsStart; i < len(p.db.Fields); i++ {
			field := &p.db.Fields[i]
			if field.Name != spec.columns[0] {
				continue
			}
			// A repeated declaration of the same named key still replaces it
			// when the document elects to merge redeclarations.
			sameNamedKey := spec.name != "" && field.ForeignKeyName == spec.name
			if field.Foreign != "" && !sameNamedKey {
				continue
			}
			field.Foreign = spec.foreignTable + "(" + spec.foreignColumns[0] + ")"
			field.ForeignKeyName = spec.name
			field.OnDelete = spec.onDelete
			field.OnUpdate = spec.onUpdate
			field.Deferrable = spec.deferrable
			field.Initially = spec.initially
			p.pendingForeignRefs = append(p.pendingForeignRefs, pendingForeignRef{
				field:      i,
				constraint: -1,
				owner:      table,
				table:      spec.foreignTable,
				column:     spec.foreignColumns[0],
			})
			return
		}
	}

	p.pendingForeignRefs = append(p.pendingForeignRefs, pendingForeignRef{
		field:      -1,
		constraint: len(p.db.Constraints),
		owner:      table,
		table:      spec.foreignTable,
	})
	p.db.Constraints = append(p.db.Constraints, schemamodel.Constraint{
		StructName:     table.StructName,
		Name:           spec.name,
		Type:           "FOREIGN KEY",
		Table:          table.QualifiedName(),
		Columns:        spec.columns,
		ForeignTable:   spec.foreignTable,
		ForeignColumn:  spec.foreignColumns[0],
		ForeignColumns: spec.foreignColumns,
		OnDelete:       spec.onDelete,
		OnUpdate:       spec.onUpdate,
		Deferrable:     spec.deferrable,
		Initially:      spec.initially,
		Period:         spec.period,
		Disabled:       spec.disabled,
	})
}

func (p *parser) requireForeignKeyLocalColumns(fieldsStart int, block *hclsyntax.Block, spec foreignKeySpec) error {
	seen := make(map[string]bool, len(spec.columns))
	for i := fieldsStart; i < len(p.db.Fields); i++ {
		seen[p.db.Fields[i].Name] = true
	}
	for _, column := range spec.columns {
		if !seen[column] {
			return p.blockError(block, "foreign_key %q references unknown local column %q", spec.name, column)
		}
	}
	return nil
}

func (p *parser) parseCheck(
	structName, tableName string,
	unlabeledOrdinal int,
	block *hclsyntax.Block,
) (schemamodel.Constraint, error) {
	if len(block.Labels) > 1 {
		return schemamodel.Constraint{}, p.blockError(block, "check block accepts at most one label")
	}
	if err := p.rejectUnsupportedCheckAttrs(block); err != nil {
		return schemamodel.Constraint{}, err
	}
	expr := p.optionalString(block.Body.Attributes["expr"])
	if expr == "" {
		return schemamodel.Constraint{}, p.blockError(block, "check requires expr")
	}
	if assumed, err := p.assumedCheck(block); err != nil || assumed {
		return schemamodel.Constraint{StructName: structName, Name: blockLabel(block), Type: schemaext.AssumptionConstraint, Table: tableName, CheckExpression: expr}, err
	}
	disabled, err := p.optionalBool(block, "disabled", "check", false)
	if err != nil {
		return schemamodel.Constraint{}, err
	}
	var notEnforced bool
	if attr := block.Body.Attributes["enforced"]; attr != nil {
		if block.Body.Attributes["disabled"] != nil {
			return schemamodel.Constraint{}, p.attributeError(attr, "cannot combine disabled and enforced")
		}
		enforced, err := p.optionalBool(block, "enforced", "check", true)
		if err != nil {
			return schemamodel.Constraint{}, err
		}
		target, _ := platform.Lookup(p.dialect)
		if target.Atlas.HCL.CheckEnforcement {
			notEnforced = !enforced
		} else {
			disabled = !enforced
		}
	}
	// An unlabeled block takes a name Ptah derives, so a CHECK the server
	// named for the same condition answers for it. Taken as written, the name
	// renames a CHECK the server named, and a description of a SQL Server
	// database, which writes such a CHECK with no label, plans sp_rename
	// against the database it came from.
	name, derived := tableName+"_check", true
	if len(block.Labels) == 1 {
		name, derived = block.Labels[0], false
	} else if unlabeledOrdinal > 1 {
		name = fmt.Sprintf("%s_check_%d", tableName, unlabeledOrdinal)
	}
	return schemamodel.Constraint{
		StructName:      structName,
		Name:            name,
		NameDerived:     derived,
		NotEnforced:     notEnforced,
		Type:            "CHECK",
		Table:           tableName,
		CheckExpression: expr,
		Disabled:        disabled,
	}, nil
}

// numberUnlabeledChecks numbers the name of each CHECK an unlabeled check
// block declares ([parser.parseCheck]) past every name the constraints and the
// column CHECKs of the schema of its table declare, and past the names the
// blocks before it took: `t_check`, then `t_check_2` and on. A name that
// collides with none is kept.
//
// SQL Server keeps constraint names per schema, and schema inspect writes a
// CHECK the server named as an unlabeled block beside the CHECKs the author
// named. Named after its table alone, the block takes `t_check` beside a CHECK
// the author named `t_check`, and the document cannot be read back
// (stokaro/ptah#7385). Names compare without case, as SQL Server compares
// them under its default collation.
func (p *parser) numberUnlabeledChecks() {
	tables := make(map[string]schemamodel.Table, len(p.db.Tables))
	for _, table := range p.db.Tables {
		tables[table.StructName] = table
	}
	taken := make(map[string]map[string]bool)
	take := func(table, name string) {
		schema := strings.ToLower(tableSchema(table))
		if taken[schema] == nil {
			taken[schema] = make(map[string]bool)
		}
		taken[schema][strings.ToLower(name)] = true
	}
	for _, constraint := range p.db.Constraints {
		if !unlabeledCheck(constraint) && constraint.Name != "" {
			take(constraint.Table, constraint.Name)
		}
	}
	for _, field := range p.db.Fields {
		if table, ok := tables[field.StructName]; ok && field.Check != "" && field.CheckName != "" {
			take(table.QualifiedName(), field.CheckName)
		}
	}
	for i, constraint := range p.db.Constraints {
		if !unlabeledCheck(constraint) {
			continue
		}
		used := taken[strings.ToLower(tableSchema(constraint.Table))]
		leaf := tableLeaf(constraint.Table)
		name := schemaprep.FitCheckName(constraint.Name, "", p.dialect)
		for ordinal := 2; used[strings.ToLower(name)]; ordinal++ {
			name = schemaprep.FitCheckName(leaf+"_check", fmt.Sprintf("_%d", ordinal), p.dialect)
		}
		take(constraint.Table, name)
		p.db.Constraints[i].Name = name
	}
}

// unlabeledCheck reports a CHECK an unlabeled check block declares, under the
// name [parser.parseCheck] derives for it.
func unlabeledCheck(constraint schemamodel.Constraint) bool {
	return constraint.Type == "CHECK" && constraint.NameDerived
}

// tableSchema answers the schema of a table name the reader qualified, and
// empty for a name without one.
func tableSchema(table string) string {
	if ref, ok := tableref.Parse(table); ok {
		return ref.Schema
	}
	return ""
}

// tableLeaf answers the bare name of a table name the reader qualified.
func tableLeaf(table string) string {
	if ref, ok := tableref.Parse(table); ok {
		return ref.Name
	}
	return table
}

func (p *parser) parseColumnsAttr(block *hclsyntax.Block, attrName string) ([]string, error) {
	refs, err := p.parseColumnRefsAttr(block, attrName)
	if err != nil {
		return nil, err
	}
	columns := make([]string, len(refs))
	for i, ref := range refs {
		columns[i] = ref.column
	}
	return columns, nil
}

type columnRef struct {
	table  string
	column string
}

func (p *parser) parseColumnRefsAttr(block *hclsyntax.Block, attrName string) ([]columnRef, error) {
	attr := block.Body.Attributes[attrName]
	if attr == nil {
		return nil, nil
	}
	exprs := []hclsyntax.Expression{attr.Expr}
	if tuple, ok := attr.Expr.(*hclsyntax.TupleConsExpr); ok {
		exprs = tuple.Exprs
	}

	var refs []columnRef
	for _, expr := range exprs {
		table, column := p.tableColumnFromExpr(expr)
		if column == "" {
			return nil, p.blockError(block, "%s contains unsupported reference %q", attrName, p.rawExprNode(expr))
		}
		refs = append(refs, columnRef{table: table, column: column})
	}
	return refs, nil
}

func (p *parser) rejectUnsupportedSchemaBody(block *hclsyntax.Block) error {
	if attr := block.Body.Attributes["collation"]; attr != nil && block.Body.Attributes["collate"] != nil {
		return p.attributeError(attr, "cannot combine collate and collation")
	}
	if err := p.rejectNestedBlocks(block, "schema"); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"name":      true,
		"comment":   true,
		"charset":   true,
		"collate":   true,
		"collation": true,
		"engine":    p.readsMergeTree(),
	}, "schema")
}

func (p *parser) rejectUnsupportedEnumAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocks(block, "enum"); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"schema":  true,
		"values":  true,
		"comment": true,
	}, "enum")
}

func (p *parser) rejectUnsupportedTableAttrs(block *hclsyntax.Block) error {
	if attr := block.Body.Attributes["collation"]; attr != nil && block.Body.Attributes["collate"] != nil {
		return p.attributeError(attr, "cannot combine collate and collation")
	}
	allowed := map[string]bool{
		"schema":         true,
		renameAttribute:  true,
		"api_name":       true,
		"openapi_name":   true,
		"graphql_name":   true,
		"proto_name":     true,
		"engine":         true,
		"auto_increment": true,
		"charset":        true,
		"collate":        true,
		"collation":      true,
		"strict":         true,
		"without_rowid":  true,
		"depends_on":     true,
		"qualifier":      true,
		"comment":        true,
		"checks":         true,
		"custom":         true,
	}
	if shape, owned := p.owners.Lookup(hclext.TableAttributes, "table"); owned {
		for _, attribute := range shape.Block.Attributes {
			allowed[attribute.Name] = true
		}
	}
	if p.readsProperty(tableProperties, secondaryEngineAttribute) {
		allowed[secondaryEngineAttribute] = true
	}
	if p.mergeTreeStorage() {
		allowed["ttl"] = true
		allowed["settings"] = true
		allowed["projections"] = true
		allowed[assumptionsAttribute] = true
	}
	if p.transactSQL() {
		allowed["graph"] = true
		allowed["memory_optimized"] = true
		allowed["system_versioned"] = true
	}
	return p.rejectUnsupportedAttrs(block, allowed, "table")
}

func (p *parser) rejectUnsupportedPrimaryKeyAttrs(block *hclsyntax.Block) error {
	return p.rejectUnsupportedKeyAttrs(block, map[string]bool{
		"columns":          true,
		"include":          true,
		"type":             true,
		"without_overlaps": true,
	}, "primary_key")
}

func (p *parser) rejectUnsupportedPrimaryKeyOnAttrs(block *hclsyntax.Block) error {
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"column": true,
		"prefix": true,
		"desc":   true,
	}, "primary_key on")
}

// rejectUnsupportedColumnAttrs refuses an attribute neither this package nor
// the owner of column attributes reads. An owner attribute named as one of
// this package's is refused too: the column would read it twice.
func (p *parser) rejectUnsupportedColumnAttrs(block *hclsyntax.Block) error {
	if attr := block.Body.Attributes["collation"]; attr != nil && block.Body.Attributes["collate"] != nil {
		return p.attributeError(attr, "cannot combine collate and collation")
	}
	supported := columnAttributeNames()
	if shape, owned := p.owners.Lookup(hclext.ColumnAttributes, "column"); owned {
		for _, attribute := range shape.Block.Attributes {
			if supported[attribute.Name] {
				return p.blockError(block, "owner attribute %q conflicts with a column attribute", attribute.Name)
			}
			supported[attribute.Name] = true
		}
	}
	if p.mergeTreeStorage() {
		supported["default_kind"] = true
	}
	if p.readsProperty(columnProperties, secondaryAttribute) {
		supported[secondaryAttribute] = true
	}
	return p.rejectUnsupportedAttrs(block, supported, "column")
}

// columnAttributeNames are the attributes this package reads on a column
// block.
func columnAttributeNames() map[string]bool {
	return map[string]bool{
		"type":           true,
		renameAttribute:  true,
		"api_name":       true,
		"openapi_name":   true,
		"graphql_name":   true,
		"proto_name":     true,
		"api_type":       true,
		"api_expose":     true,
		"null":           true,
		"auto_increment": true,
		"unique":         true,
		"unique_expr":    true,
		"default":        true,
		"on_update":      true,
		"check":          true,
		"check_name":     true,
		"enum":           true,
		"as":             true,
		"charset":        true,
		"collate":        true,
		"collation":      true,
		"comment":        true,
		"unsigned":       true,
	}
}

func (p *parser) rejectUnsupportedGeneratedColumnAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocks(block, "column as"); err != nil {
		return err
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"expr": true,
		"type": true,
	}, "column as")
}

func (p *parser) rejectUnsupportedIdentityColumnAttrs(block *hclsyntax.Block) error {
	if err := p.rejectNestedBlocks(block, "column identity"); err != nil {
		return err
	}
	// Dropping on_null changes the generation rules for explicit NULL values.
	if block.Body.Attributes["on_null"] != nil {
		return p.blockError(block, "unsupported column identity attribute %q", "on_null")
	}
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"generated": true,
		"start":     true,
		"seed":      true,
		"increment": true,
		"options":   true,
	}, "column identity")
}

func (p *parser) rejectUnsupportedIndexAttrs(block *hclsyntax.Block) error {
	attributes := map[string]bool{
		"columns":         true,
		"include":         true,
		"parser":          true,
		"page_per_range":  true,
		"storage_params":  true,
		"pages_per_range": true,
		"nulls_distinct":  true,
		"unique":          true,
		"type":            true,
		"where":           true,
		"comment":         true,
		"ops":             true,
	}
	// The attributes an owner adds to the index block; see
	// [parser.claimOwnerIndex].
	if shape, owned := p.owners.Lookup(hclext.IndexAttributes, "index"); owned {
		for _, attribute := range shape.Block.Attributes {
			attributes[attribute.Name] = true
		}
	}
	if p.mergeTreeStorage() {
		attributes["granularity"] = true
	}
	if p.transactSQL() {
		attributes["nonclustered"] = true
		attributes["tessellation_scheme"] = true
	}
	return p.rejectUnsupportedAttrs(block, attributes, "index")
}

func (p *parser) rejectUnsupportedConstraintAttrs(block *hclsyntax.Block) error {
	return p.rejectUnsupportedKeyAttrs(block, map[string]bool{
		"type":             true,
		"using":            true,
		"check":            true,
		"columns":          true,
		"include":          true,
		"nulls_distinct":   true,
		"without_overlaps": true,
		"period":           true,
		"foreign_table":    true,
		"foreign_columns":  true,
		"on_delete":        true,
		"on_update":        true,
		"comment":          true,
		"disabled":         true,
		"deferrable":       true,
		"initially":        true,
	}, "constraint")
}

func (p *parser) rejectUnsupportedUniqueAttrs(block *hclsyntax.Block) error {
	return p.rejectUnsupportedKeyAttrs(block, map[string]bool{
		"columns":          true,
		"include":          true,
		"nulls_distinct":   true,
		"without_overlaps": true,
		// The GiST index a temporal key is built on (temporalKey).
		"type": true,
	}, "unique")
}

func (p *parser) rejectUnsupportedIndexOnAttrs(block *hclsyntax.Block) error {
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"column":      true,
		"expr":        true,
		"ops":         true,
		"prefix":      true,
		"desc":        true,
		"nulls_first": true,
		"nulls_last":  true,
	}, "index on")
}

func (p *parser) rejectUnsupportedForeignKeyAttrs(block *hclsyntax.Block) error {
	return p.rejectUnsupportedAttrs(block, map[string]bool{
		"columns":     true,
		"ref_columns": true,
		"on_delete":   true,
		"on_update":   true,
		// Neither is in the community binary's documented HCL, and it plans no
		// DEFERRABLE for a file carrying them -- measured, both binaries exit 0
		// on `deferrable = true` and emit the constraint without it. So this is
		// Ptah's own surface rather than a parity cell, and adding it costs no
		// drop-in fidelity: a file that does not write these attributes renders
		// identically (stokaro/ptah#1624).
		"deferrable": true,
		"initially":  true,
		// Applies PERIOD to the last referencing and the last referenced column
		// (PostgreSQL 18). It is in the public HCL reference as `period`, and
		// the same file reads on both binaries.
		"period": true,
		// A key SQL Server keeps and does not check, NOCHECK CONSTRAINT. The
		// community binary has no SQL Server driver, so no Atlas file writes
		// it, and it is Ptah's own surface as deferrable is.
		"disabled": true,
	}, "foreign_key")
}

func (p *parser) rejectUnsupportedCheckAttrs(block *hclsyntax.Block) error {
	supported := map[string]bool{
		"expr": true,
		// A CHECK SQL Server keeps and does not check; see the same
		// attribute on foreign_key.
		"disabled": true,
		"enforced": true,
	}
	if p.readsMergeTree() {
		supported[assumeAttribute] = true
	}
	return p.rejectUnsupportedAttrs(block, supported, "check")
}

// rejectUnsupportedAttrs is the single gate every attribute allow-list in this
// package goes through, so the unknown-name policy is one branch rather than a
// copy per construct.
//
// The tolerance covers every scope routed through here, not a shortlist. The
// community binary drops an unmodeled attribute in each of them -- measured
// with a nonsense control in the column, table, index, schema, primary_key,
// foreign_key, check, enum and view positions, each time comparing the emitted
// DDL against the same schema with the attribute deleted and getting an exact
// match at exit 0. A shortlist would leave a real ent- or gqlgen-authored file
// refused in the positions that were left out, which is the defect
// stokaro/ptah#1016 describes.
func (p *parser) rejectUnsupportedAttrs(block *hclsyntax.Block, supported map[string]bool, label string) error {
	// Sorted so both the tolerated and the refused path pick the same
	// attribute out of a body carrying several unknown names; map order would
	// otherwise make the reported error non-deterministic.
	for _, name := range slices.Sorted(maps.Keys(block.Body.Attributes)) {
		if supported[name] {
			continue
		}
		if !p.tolerant || requiresEngineSetting(label, name) || p.mergeTreeStorage() && mergeTreeRefuses(block.Type, name) {
			return p.blockError(block, "unsupported %s attribute %q", label, name)
		}
		if err := p.tolerateUnknownAttr(label, block.Body.Attributes[name]); err != nil {
			return err
		}
	}
	return nil
}

// rejectUnsupportedColumnBlocks gates the nested blocks a column body may
// carry. `as`, `identity` and `platform` are modeled; anything else goes
// through the unknown-name gate.
func (p *parser) rejectUnsupportedColumnBlocks(block *hclsyntax.Block) error {
	for _, nested := range block.Body.Blocks {
		if p.transactSQL() && nested.Type == "generated_always" {
			continue
		}
		switch nested.Type {
		case "as", "identity", "platform", "default":
			continue
		default:
			if err := p.rejectUnsupportedBlock(nested, "column"); err != nil {
				return err
			}
		}
	}
	return nil
}

// rejectUnsupportedBlock is the block-side counterpart of
// rejectUnsupportedAttrs: one gate, so a construct that grows a nested-block
// allow-list cannot quietly get its own policy.
func (p *parser) rejectUnsupportedBlock(block *hclsyntax.Block, label string) error {
	if p.tolerant {
		return p.tolerateUnknownBlock(label, block)
	}
	return p.blockError(block, "unsupported %s block %q", label, block.Type)
}

// rejectNestedBlocks applies that gate to every block nested in a construct
// that models no nested blocks at all.
//
// Every one of them is checked, not just the first: under the tolerance the
// first is dropped rather than fatal, so stopping there would leave the rest
// of the subtree unevaluated.
func (p *parser) rejectNestedBlocks(block *hclsyntax.Block, label string) error {
	return p.rejectNestedBlocksExcept(block, label)
}

// rejectNestedBlocksExcept applies that gate to every nested block whose type
// is not named, so a construct that models one nested block keeps the gate on
// all the others.
func (p *parser) rejectNestedBlocksExcept(block *hclsyntax.Block, label string, modeled ...string) error {
	for _, nested := range block.Body.Blocks {
		if slices.Contains(modeled, nested.Type) {
			continue
		}
		if err := p.rejectUnsupportedBlock(nested, label); err != nil {
			return err
		}
	}
	return nil
}

// checkTableQualifier holds a table's `qualifier` to the schema the table is
// already in.
//
// The attribute disambiguates two tables that share a name, and Ptah addresses
// a table by its schema: `table.app.users` resolves to `app.users`, and the
// dependency map, the comparator and every renderer key on that qualified name.
// A qualifier naming the table's own schema, by its label or by its name,
// therefore says what `schema` already says, and is accepted for the documents
// that carry it.
//
// A qualifier naming anything else asks for a second address, which nothing in
// the model can express, so it is refused rather than dropped: a table reached
// under a name Ptah never uses is a table the plan would create twice
// (stokaro/ptah#3113).
func (p *parser) checkTableQualifier(block *hclsyntax.Block, labels tableLabels) error {
	attr := block.Body.Attributes["qualifier"]
	if attr == nil {
		return nil
	}
	qualifier := p.optionalString(attr)
	if strings.TrimSpace(qualifier) == "" {
		return p.blockError(block, "table %q qualifier names nothing", labels.name)
	}
	if qualifier == labels.schema || p.schemaOf(qualifier) == labels.schema {
		return nil
	}
	return p.blockError(block,
		"table %q qualifier %q does not name its schema %q; Ptah addresses a table by its schema",
		labels.name, qualifier, labels.schema)
}

// markPrimaryFields moves a single-column table-level primary key onto the
// column so it renders inline. The column's `null` attribute is left as the
// document wrote it: measured on the pinned Atlas community v1.3.0 binary,
// `schema apply` from a table whose key column says `null = true` builds a
// SQLite table whose `pragma table_info.notnull` is 0 for that column, so
// clearing the flag here would apply a stricter table than the document asked
// for. Where the flag is absent the HCL parser already defaults it to NOT NULL.
// See stokaro/ptah#1235.
func markPrimaryFields(fields []schemamodel.Field, columns []string) {
	if len(columns) != 1 {
		return
	}
	for i := range fields {
		if fields[i].Name == columns[0] {
			fields[i].Primary = true
			return
		}
	}
}

func (p *parser) setDefault(field *schemamodel.Field, attr *hclsyntax.Attribute) {
	if value, ok := p.sqlExpression(attr); ok {
		field.DefaultExpr = value
		return
	}
	field.Default = p.exprString(attr)
	field.DefaultSet = true
}

func (p *parser) optionalRefName(attr *hclsyntax.Attribute) string {
	if attr == nil {
		return ""
	}
	if compoundValue(attr.Expr) || p.mustEvaluate(attr.Expr) {
		return p.exprString(attr)
	}
	if value, ok := p.sqlRawExprValue(attr.Expr); ok {
		return value
	}
	return p.schemaRefName(p.rawExpr(attr))
}

// typeAttrString reads an attribute whose value names a type, resolving a
// reference to a type -- see [parser.typeReferenceName]. A column is not the
// only position that names one: a
// domain's base type, a composite field, a range's subtype and a function
// argument all accept the same traversal, and each of them wrote it through
// verbatim (stokaro/ptah#2150).
func (p *parser) typeAttrString(attr *hclsyntax.Attribute) string {
	if attr == nil {
		return ""
	}
	if name, ok := p.typeReferenceName(attr.Expr); ok {
		return name
	}
	return p.typeSpelling(attr)
}

func (p *parser) optionalString(attr *hclsyntax.Attribute) string {
	if attr == nil {
		return ""
	}
	return p.exprString(attr)
}

func (p *parser) stringAttr(block *hclsyntax.Block, name, label string) (string, error) {
	attr := block.Body.Attributes[name]
	if attr == nil {
		return "", nil
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() || !value.IsKnown() || value.IsNull() || value.Type() != cty.String {
		return "", p.blockError(block, "%s attribute %q must be a string", label, name)
	}
	return textOf(value), nil
}

const renameAttribute = "renamed_from"

func (p *parser) renamedFrom(block *hclsyntax.Block) (string, error) {
	name, err := p.stringAttr(block, renameAttribute, block.Type)
	if err != nil {
		return "", err
	}
	if block.Body.Attributes[renameAttribute] != nil && (name == "" || strings.ContainsRune(name, 0)) {
		return "", p.blockError(block, "%s attribute %q must name a nonempty identifier without NUL characters", block.Type, renameAttribute)
	}
	return name, nil
}

func (p *parser) targetNames(block *hclsyntax.Block, label string) (schemamodel.TargetNames, error) {
	openAPI, err := p.stringAttr(block, "openapi_name", label)
	if err != nil {
		return schemamodel.TargetNames{}, err
	}
	graphql, err := p.stringAttr(block, "graphql_name", label)
	if err != nil {
		return schemamodel.TargetNames{}, err
	}
	protobuf, err := p.stringAttr(block, "proto_name", label)
	if err != nil {
		return schemamodel.TargetNames{}, err
	}
	return schemamodel.TargetNames{
		OpenAPI:  openAPI,
		GraphQL:  graphql,
		Protobuf: protobuf,
	}, nil
}

// optionalBool reads an optional bool attribute of block: fallback where the
// block leaves it out or writes null, its value where it writes a bool. Any
// other value is refused, positioned at the attribute. The pinned community
// binary refuses `null = "true"` with `bool value is required`, and
// reading such a value as absent, as this reader did, dropped what the author
// wrote. label names the block in the refusal.
func (p *parser) optionalBool(block *hclsyntax.Block, name, label string, fallback bool) (bool, error) {
	written, err := p.optionalBoolPtr(block, name, label)
	if err != nil || written == nil {
		return fallback, err
	}
	return *written, nil
}

// optionalBoolPtr is [parser.optionalBool] answering nil for an attribute the
// block leaves out or writes as null, so a caller can tell "unset" from "set
// to false".
func (p *parser) optionalBoolPtr(block *hclsyntax.Block, name, label string) (*bool, error) {
	attr := block.Body.Attributes[name]
	if attr == nil {
		return nil, nil
	}
	value, diags := attr.Expr.Value(p.ctx)
	if diags.HasErrors() {
		return nil, p.evaluationFailed(diags)
	}
	if value.IsKnown() && value.IsNull() {
		return nil, nil
	}
	if !value.IsKnown() || value.Type() != cty.Bool {
		return nil, p.attributeError(attr, "%s attribute %q must be a bool", label, name)
	}
	written := value.True()
	return &written, nil
}

// boolProperty reads a boolean attribute as the platform property value its
// owner decodes, "true" or "false", and empty where the block leaves it out.
func (p *parser) boolProperty(block *hclsyntax.Block, name, label string) (string, error) {
	written, err := p.optionalBoolPtr(block, name, label)
	if err != nil || written == nil {
		return "", err
	}
	return strconv.FormatBool(*written), nil
}

// tableOptionProperty reads a boolean table attribute as the platform property
// value its owner decodes: "true" when the attribute is true, and empty when it
// is false or absent, so a table that leaves the option off states nothing.
func (p *parser) tableOptionProperty(block *hclsyntax.Block, name string) (string, error) {
	on, err := p.optionalBool(block, name, "table", false)
	if err != nil || !on {
		return "", err
	}
	return "true", nil
}

func (p *parser) optionalRawExpr(attr *hclsyntax.Attribute) string {
	if attr == nil {
		return ""
	}
	if compoundValue(attr.Expr) {
		return p.exprString(attr)
	}
	if value, ok := p.sqlRawExprValue(attr.Expr); ok {
		return value
	}
	// A var. or local. reference resolves here too. Everything else this helper
	// reads -- `on = table.users`, `to = [role.app]`, a bare argument type --
	// is a reference spelled as source text and stays one.
	if p.mustEvaluate(attr.Expr) {
		if text, ok, _ := p.evaluatedText(attr.Expr); ok {
			return text
		}
	}
	return p.rawExpr(attr)
}

func (p *parser) optionalSQLExpression(attr *hclsyntax.Attribute) string {
	if attr == nil {
		return ""
	}
	if value, ok := p.sqlExpression(attr); ok {
		return value
	}
	return p.exprString(attr)
}

// sqlExpression reports whether the attribute is Atlas's sql() raw expression,
// and reduces it to the SQL it carries. Callers that branch on ok distinguish a
// SQL expression from a literal value -- a column default, for instance.
//
// The match is structural, on the parsed call, rather than textual on the
// attribute's source. A `sql(` prefix and a `)` suffix accept anything those
// two bytes bracket, so `default = sql("1") + sql("2")` reads as the SQL text
// `"1") + sql("2` and plans as `DEFAULT "1") + sql("2"`.
func (p *parser) sqlExpression(attr *hclsyntax.Attribute) (string, bool) {
	return p.sqlRawExprValue(attr.Expr)
}

func (p *parser) exprString(attr *hclsyntax.Attribute) string {
	// sql() lands here from every attribute Ptah reads as a plain string, which
	// is most of the grammar. Reduce it: the fallback below hands the
	// attribute's SOURCE TEXT to the renderer, and that is what put
	// `CHECK (sql("n > 0"))` into a plan -- issue #1106.
	if value, ok := p.sqlRawExprValue(attr.Expr); ok {
		return value
	}
	text, ok, diags := p.evaluatedText(attr.Expr)
	if ok {
		return text
	}
	if compoundValue(attr.Expr) {
		err := p.expressionError(attr.Expr, "attribute %q must evaluate to a string, number, or bool", attr.Name)
		if diags.HasErrors() {
			err = &sourceError{start: attr.Expr.Range().Start, err: p.evaluationFailed(diags)}
		}
		p.textValueErr = earliestError(p.textValueErr, err)
		return ""
	}
	return p.rawExpr(attr)
}

// evaluatedText returns an expression's evaluated value as the text Ptah stores
// in the schema IR.
//
// A string result is taken whatever the expression was, which is what the nil
// evaluation context already did for a quoted literal. A number or bool result
// is taken for computed values. A plain numeric literal keeps its spelling,
// such as 1.50 instead of 1.5.
func (p *parser) evaluatedText(expr hclsyntax.Expression) (string, bool, hcl.Diagnostics) {
	value, diags := expr.Value(p.ctx)
	if diags.HasErrors() || value.IsNull() || !value.IsKnown() {
		return "", false, diags
	}
	if value.Type() == cty.String {
		return textOf(value), true, nil
	}
	if !p.mustEvaluate(expr) && !compoundValue(expr) {
		return "", false, nil
	}
	converted, err := convert.Convert(value, cty.String)
	if err != nil {
		return "", false, nil
	}
	return textOf(converted), true, nil
}

// ownTypeBlocks are the shapes of this package's own blocks whose labels name
// a type. They are the roots a type position may name, with the top-level
// shapes of the owners that declare types; see [parser.declaresType]. A block
// keyword left unresolved reached DDL as written, and PostgreSQL read it as a
// schema qualifier:
//
//	"d" domain.pos2 NOT NULL   ->  ERROR: schema "domain" does not exist
//
// which names nothing the operator wrote (stokaro/ptah#2150).
var ownTypeBlocks = []hclext.Block{
	{Site: hclext.TopLevel, Type: "enum", Naming: hclext.SchemaAndName, DeclaresType: true},
}

// declaresType reports whether the labels of a top-level block of type block
// name a type: its shape, this package's own or an owner's, says so with
// DeclaresType. The shapes are the one list of such blocks.
func (p *parser) declaresType(block string) bool {
	if (block == "type_alias" || block == "type_table") && p.supportsDefinedTypes() {
		return true
	}
	return slices.ContainsFunc(ownTypeBlocks, func(shape hclext.Block) bool {
		return shape.Type == block && shape.DeclaresType
	}) || p.owners.DeclaresType(block)
}

// typeReferenceName resolves an expression of a type position that names a
// type as `<block>.<label>` or `<block>.<schema>.<label>`, where block
// declares types, to the type's name in SQL: after its schema where the
// reference has one, and quoted where the label needs it, as "Role" does. A
// label that is no HCL identifier is an index, as in `enum["My Enum"]`. It
// reports false for any other expression, which is then read as the type it
// spells. Every type position reads a reference through it: a column's `type`,
// the type attributes of this package's own blocks, and an owner's
// [hclext.TypeName] attribute.
//
// The name is taken from the expression rather than looked up among the
// declared objects so that resolution does not depend on block order, nor on
// the file of a schema directory that declares the type, since each file is
// read on its own. A name no block declares is left to the engine, which
// reports an unknown type against the name the document wrote. A schema is the
// label of its block, and the type is in the schema the block names.
func (p *parser) typeReferenceName(expr hclsyntax.Expression) (string, bool) {
	traversal, diags := hcl.AbsTraversalForExpr(expr)
	if diags.HasErrors() || len(traversal) < 2 || len(traversal) > 3 || !p.declaresType(traversal.RootName()) {
		return "", false
	}
	parts := []string{""}
	for _, step := range traversal[1:] {
		part, ok := traversalPart(step)
		if !ok {
			return "", false
		}
		parts = append(parts, part)
	}
	ref := pgtypename.Ref{Schema: parts[len(parts)-2], Name: parts[len(parts)-1]}
	if ref.Schema != "" {
		ref.Schema = p.schemaOf(ref.Schema)
	}
	if !p.postgresTypeNames() {
		// Such an engine writes the values of an enum into the column, and
		// finds them by the name the reference has.
		return tableref.Canonical(ref.Schema, ref.Name), true
	}
	if ref.Schema == "" && traversal.RootName() == "enum" {
		// PostgreSQL resolves even "money" to pg_catalog.money. Only the
		// enum's schema distinguishes enum.money from that built-in type.
		ref.Schema = p.enumSchema(ref.Name)
	}
	if ref.Schema == "" && pgtypename.BuiltIn(ref.String()) {
		return ref.QuotedString(), true
	}
	return ref.String(), true
}

// postgresTypeNames reports whether the document's target reads a type name as
// PostgreSQL does. A document read for no target yet is read for that one.
func (p *parser) postgresTypeNames() bool {
	return p.dialect == "" || schemaprep.HasPostgresTypeNames(p.dialect)
}

// columnTypeName returns the column's type and whether it was written with
// Atlas's sql() escape hatch.
//
// The type itself is always the reduced SQL text, so the DDL Ptah renders stays
// valid -- issue #1106. The second result is what a writer needs to put the
// call back: `sql("USER_DEFINED")` is the only spelling of an engine type Atlas
// does not model that the pinned Atlas community binary accepts, and it
// refuses the bare identifier Ptah would otherwise write back
// ("Unknown column.type; There is no type named \"USER_DEFINED\"").
func (p *parser) columnTypeName(block *hclsyntax.Block, attr *hclsyntax.Attribute) (string, bool, error) {
	if typeName, ok := p.typeReferenceName(attr.Expr); ok {
		return typeName, false, nil
	}
	typ, rawSQL := p.sqlRawExprValue(attr.Expr)
	if !rawSQL {
		typ = p.typeSpelling(attr)
	}
	unsigned, err := p.optionalBool(block, "unsigned", "column", false)
	if err != nil {
		return "", false, err
	}
	if unsigned && !strings.Contains(strings.ToLower(typ), "unsigned") {
		// `unsigned = true` is a Ptah-side edit to the type, so the source call
		// no longer spells what the column holds and must not be written back.
		return typ + " unsigned", false, nil
	}
	return typ, rawSQL, nil
}

// columnFlagSet is the bool attributes of a column block.
type columnFlagSet struct {
	nullable, autoIncrement, unique bool
}

// columnFlags reads a column block's bool attributes; see [parser.optionalBool].
func (p *parser) columnFlags(block *hclsyntax.Block) (columnFlagSet, error) {
	nullable, err := p.optionalBool(block, "null", "column", false)
	if err != nil {
		return columnFlagSet{}, err
	}
	autoIncrement, err := p.optionalBool(block, "auto_increment", "column", false)
	if err != nil {
		return columnFlagSet{}, err
	}
	unique, err := p.optionalBool(block, "unique", "column", false)
	if err != nil {
		return columnFlagSet{}, err
	}
	return columnFlagSet{nullable: nullable, autoIncrement: autoIncrement, unique: unique}, nil
}

func (p *parser) stringListAttr(block *hclsyntax.Block, attrName string) ([]string, error) {
	attr := block.Body.Attributes[attrName]
	if attr == nil {
		return nil, nil
	}
	value, diags := attr.Expr.Value(p.ctx)
	valueType := value.Type()
	if diags.HasErrors() || !valueType.IsTupleType() && !valueType.IsListType() {
		return nil, p.blockError(block, "%s must be a list of strings", attrName)
	}
	values := make([]string, 0, value.LengthInt())
	it := value.ElementIterator()
	for it.Next() {
		_, item := it.Element()
		if !item.IsKnown() || item.IsNull() || item.Type() != cty.String {
			return nil, p.blockError(block, "%s must be a list of strings", attrName)
		}
		values = append(values, textOf(item))
	}
	return values, nil
}

// columnNameFromExpr reads a `column` attribute as a column reference and
// refuses a value that cannot name a column at all.
//
// This is the apply-time half of issue #1106. Reducing Atlas HCL's sql() escape
// hatch to the SQL text it carries fixed every position that reads a plain
// STRING, but a `column` attribute reads a REFERENCE, and SQL text is not one.
// Ptah swallowed the mismatch: columnNameFromRef yields "" for any value it
// cannot resolve, and the empty name went straight into DDL. Measured before
// this refusal existed, `index "u" { unique = true, on { column = sql("n") } }`
// planned AND applied `CREATE UNIQUE INDEX "u" ON "t" ("")` at exit 0, leaving a
// table that accepts exactly one row -- sqlite indexes every row on the same
// constant, so the second INSERT fails on a uniqueness rule the schema never
// asked for. The primary_key form dropped the key without a word. The pinned
// Atlas community binary refuses all of it: `expected value to be a
// *Ref, got: *schemahcl.RawExpr`.
//
// The refusal is narrower than the blanket one rejected when sql() reduction
// landed. It fires only where Ptah has no column name to render, so every value
// Ptah could already name is untouched -- a reference, or the quoted-string
// spelling Ptah accepts and that binary does not. Raw SQL in an index part has
// its own attribute, `expr`, which takes it and renders it.
//
// What "has no column name" means is tableColumnFromExpr's business, and it is a
// question about the PARSED EXPRESSION. Asking the attribute's source text
// instead was issue #1182: it refused five spellings the pinned binary plans,
// because text that is not a bare traversal reads the same whether it wraps a
// column reference or carries no reference at all.
func (p *parser) columnNameFromExpr(block *hclsyntax.Block, label string, attr *hclsyntax.Attribute) (string, error) {
	_, name := p.tableColumnFromExpr(attr.Expr)
	if name == "" {
		return "", p.blockError(block, "%s column contains unsupported reference %q", label, p.rawExpr(attr))
	}
	return name, nil
}

func (p *parser) rawExpr(attr *hclsyntax.Attribute) string {
	return strings.TrimSpace(string(attr.Expr.Range().SliceBytes(p.src)))
}

func (p *parser) rawExprNode(expr hclsyntax.Expression) string {
	return strings.TrimSpace(string(expr.Range().SliceBytes(p.src)))
}

// expressionError is a refusal positioned at an expression, such as one
// element of a list.
func (p *parser) expressionError(expr hclsyntax.Expression, format string, args ...any) error {
	return &sourceError{start: expr.Range().Start,
		err: fmt.Errorf("parse HCL schema at %s: %w", expr.Range().String(), fmt.Errorf(format, args...))}
}

// attributeError is a refusal positioned at an attribute's name.
func (p *parser) attributeError(attr *hclsyntax.Attribute, format string, args ...any) error {
	return &sourceError{start: attr.NameRange.Start,
		err: fmt.Errorf("parse HCL schema at %s: %w", attr.NameRange.String(), fmt.Errorf(format, args...))}
}

func (p *parser) blockError(block *hclsyntax.Block, format string, args ...any) error {
	return &sourceError{start: block.TypeRange.Start,
		err: fmt.Errorf("parse HCL schema at %s: %w", block.TypeRange.String(), fmt.Errorf(format, args...))}
}

// sourceError is a refusal that knows where in the document it points, so a
// refusal of the walk and one of an owner can be ordered by the document
// rather than by when each was found; see [earliestError]. Its text is the
// refusal's.
type sourceError struct {
	start hcl.Pos
	err   error
}

func (e *sourceError) Error() string { return e.err.Error() }

func (e *sourceError) Unwrap() error { return e.err }

// errorStart returns where in the document err points, and false for a
// refusal that names no position.
func errorStart(err error) (hcl.Pos, bool) {
	positioned, ok := errors.AsType[*sourceError](err)
	if !ok {
		return hcl.Pos{}, false
	}
	return positioned.start, true
}

// earliestError returns the refusal that points earlier in the document, of
// one the walk raised and one an owner raised for a block the walk claimed
// before it stopped. The document is refused where it is first wrong, whichever
// of the two read that place, so the order does not depend on when the owners
// run. A refusal that names no position yields to one that does: an owner's
// claimed block came earlier in the walk than the walk's own refusal, and a
// failing owner service says nothing about the document.
func earliestError(walkErr, ownerErr error) error {
	switch {
	case walkErr == nil:
		return ownerErr
	case ownerErr == nil:
		return walkErr
	}
	ownerAt, ownerKnown := errorStart(ownerErr)
	if !ownerKnown {
		return walkErr
	}
	if walkAt, walkKnown := errorStart(walkErr); walkKnown && walkAt.Byte < ownerAt.Byte {
		return walkErr
	}
	return ownerErr
}

// schemaRefName reads the value of a `schema` attribute: a reference to a
// `schema` block, `schema.<label>`, names the schema the block declares, and a
// string or a bare word names the schema itself.
func (p *parser) schemaRefName(raw string) string {
	raw = strings.TrimSpace(raw)
	if unquoted, err := strconv.Unquote(raw); err == nil {
		return unquoted
	}
	if name, ok := p.traversalObjectRefName(raw, "schema"); ok {
		if ref, parsed := tableref.Parse(name); parsed && !ref.Qualified {
			return ref.Name
		}
	}
	if suffix, ok := strings.CutPrefix(raw, "schema."); ok {
		return suffix
	}
	return raw
}

func normalizeIdentityGeneration(value string) string {
	switch strings.ToUpper(strings.ReplaceAll(value, " ", "_")) {
	case "ALWAYS":
		return "ALWAYS"
	case "BY_DEFAULT":
		return "BY_DEFAULT"
	default:
		return ""
	}
}

// printLine is what the `print` function writes through. It drops everything
// outside the body walk, so the guards that evaluate every expression ahead of
// the walk do not each produce their own copy of the line.
func (p *parser) printLine(line string) {
	if !p.emitting {
		return
	}
	if dst, ok := p.requestCtx.Value(printWriterKey{}).(io.Writer); ok {
		fmt.Fprintln(dst, line)
	}
}

type printWriterKey struct{}

// WithPrintWriter sends schema print calls to dst for this invocation.
// By default the parser emits nothing. The caller may own a protocol stream.
func WithPrintWriter(ctx context.Context, dst io.Writer) context.Context {
	return context.WithValue(ctx, printWriterKey{}, dst)
}

func (p *parser) finishDocument(opts Options) (*schemamodel.Database, error) {
	// After the redeclaration check, so a hypertable attaches to the one table
	// block that declares its table. A caller assembling one schema from
	// several documents attaches them itself once every document is read.
	if opts.DeferTableSettings != nil {
		for _, setting := range p.tableSettings {
			opts.DeferTableSettings(setting)
		}
	} else if err := AttachTableSettings(p.db, p.tableSettings); err != nil {
		return nil, err
	}
	schemamodel.Finalize(p.db)
	// After Finalize, which resolves the table a `permission` or `revoke`
	// names, so the two are compared by the same name.
	if err := schemamodel.ValidateRevokedGrants(p.db); err != nil {
		return nil, fmt.Errorf("parse HCL schema %s: %w", p.filename, err)
	}
	if err := p.readHeader(); err != nil {
		return nil, err
	}
	return p.db, nil
}

func (p *parser) columnDefault(field *schemamodel.Field, block *hclsyntax.Block) error {
	if attr := block.Body.Attributes["default"]; attr != nil {
		p.setDefault(field, attr)
	}
	for _, child := range block.Body.Blocks {
		if child.Type != "default" {
			continue
		}
		if len(child.Labels) != 1 || child.Labels[0] == "" || len(child.Body.Attributes) != 1 || child.Body.Attributes["as"] == nil || len(child.Body.Blocks) != 0 {
			return p.blockError(child, "named default requires one label and an as attribute")
		}
		if block.Body.Attributes["default"] != nil || field.DefaultConstraintName != "" {
			return p.blockError(child, "column cannot declare more than one default")
		}
		field.DefaultConstraintName = child.Labels[0]
		p.setDefault(field, child.Body.Attributes["as"])
	}
	return nil
}

// Atlas drivers act on these settings. Dropping them changes the object
// even when the database accepts the remaining declaration.
func requiresEngineSetting(label, name string) bool {
	switch name {
	case "memory_optimized":
		return label == "table"
	case "bitmap", "reversed", "fill_factor":
		return label == "index" || label == "primary_key"
	case "validated":
		return label == "primary_key" || label == "foreign_key" || label == "constraint" || label == "check"
	default:
		return false
	}
}
