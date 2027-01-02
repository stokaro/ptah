// Package goannotationexport migrates Ptah Go annotations to HCL schema files.
package goannotationexport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"ptah.run/core/annotation"
	"ptah.run/core/coverage"
	"ptah.run/core/goschema"
	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/fsdurable"
	"ptah.run/internal/goannotationcleanup"
	"ptah.run/internal/goannotationsource"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/schemaload"
)

var (
	// ErrNoAnnotations reports that the source set has no annotations to export.
	// Refusing the export protects an existing HCL schema from empty replacement.
	ErrNoAnnotations = errors.New("no Ptah Go annotations found to export")
	// ErrNoRemovableAnnotations reports that cleanup found no annotation edits it
	// can apply safely.
	ErrNoRemovableAnnotations = errors.New("no removable Ptah Go annotations found for cleanup")
	// ErrNoExportableSchema reports that parsed annotations did not produce any
	// HCL schema object. Refusing the export protects an existing HCL schema from
	// header-only replacement.
	ErrNoExportableSchema = errors.New("go annotations produced no exportable HCL schema objects")
	// ErrLossyCleanup reports that destructive cleanup would discard schema intent.
	ErrLossyCleanup = errors.New("refuse to clean Go annotations after a lossy HCL export")
	// ErrInvalidHCL reports that generated HCL is not parseable and stable.
	ErrInvalidHCL = errors.New("generated HCL failed round-trip validation")
	// ErrOutputAliasesSource reports that the output aliases an input Go source.
	ErrOutputAliasesSource = errors.New("HCL output aliases a Go source file")
	// ErrOutputIsGoSource reports that the HCL destination uses a Go source path.
	ErrOutputIsGoSource = errors.New("HCL output path must not end in .go")
	// ErrOutputAliasesManagedData reports that the output aliases a managed-data
	// source and would overwrite the referenced row data.
	ErrOutputAliasesManagedData = errors.New("HCL output aliases a managed data file")
	// ErrOutputChanged reports that another writer changed the HCL destination
	// after Ptah staged its replacement.
	ErrOutputChanged = errors.New("HCL output changed after staging")
)

// Options controls one Go-annotation-to-HCL export.
type Options struct {
	RootDir    string
	OutputPath string
	Cleanup    bool
	DryRun     bool
	Diff       bool
	// Annotations selects the feature owners whose directives the export
	// reads and cleans up beside the frontend's own. The zero value is
	// refused; pass annotation.None for the frontend's own directives only.
	Annotations annotation.Set
	// HCL selects the owners whose blocks the exported HCL may carry, which
	// the export reads back to prove the round trip, usually the HCL set of
	// the same runtime. The zero value is refused; pass hclext.None for the
	// HCL reader's own blocks only.
	HCL hclext.Set
}

// Result describes a completed export.
type Result struct {
	OutputPath   string
	Tables       int
	Fields       int
	Enums        int
	Diagnostics  []atlashclrender.Diagnostic
	Cleanup      []goannotationcleanup.Result
	RemovedLines int
}

type exportPlan struct {
	options        Options
	outputPath     string
	snapshot       *goannotationsource.Snapshot
	cleanup        *goannotationcleanup.Plan
	cleanupResults []goannotationcleanup.Result
}

type renderedExport struct {
	database    *schemamodel.Database
	hcl         []byte
	diagnostics []atlashclrender.Diagnostic
}

type outputState struct {
	exists bool
	info   fs.FileInfo
	data   []byte
}

type stagedOutput struct {
	outputPath string
	parent     *pathguard.OpenedDirectory
	targetName string
	tempName   string
	tempInfo   fs.FileInfo
	mode       os.FileMode
	original   outputState
}

// Export renders Go annotations to HCL and optionally applies one validated
// cleanup plan after the output has been committed.
func Export(ctx context.Context, opts Options) (Result, error) {
	return export(ctx, opts, exportHooks{})
}

// exportHooks injects deterministic mutations into the publication sequence.
// afterOutputStage lands before the destination barriers; beforeCommit lands
// after the last barrier and before the commit, which is the only place a
// concurrent writer can reach the destination undetected.
type exportHooks struct {
	afterOutputStage func()
	beforeCommit     func()
}

func (h exportHooks) runAfterOutputStage() {
	if h.afterOutputStage != nil {
		h.afterOutputStage()
	}
}

func (h exportHooks) runBeforeCommit() {
	if h.beforeCommit != nil {
		h.beforeCommit()
	}
}

func export(ctx context.Context, opts Options, hooks exportHooks) (Result, error) {
	plan, err := prepareExport(opts)
	if err != nil {
		return Result{}, err
	}
	rendered, err := renderExport(ctx, plan)
	if err != nil {
		return Result{}, err
	}
	staged, err := stageOutput(plan.outputPath, rendered.hcl, rendered.database.Roles)
	if err != nil {
		return Result{}, err
	}
	hooks.runAfterOutputStage()
	// An output parent inside the Go root can become a symlink during staging.
	// Report that destination change before scanning the source tree again.
	if err := staged.validateParent(); err != nil {
		return Result{}, errors.Join(err, staged.cleanup())
	}
	if err := plan.validatePublication(rendered.database.ManagedData); err != nil {
		return Result{}, errors.Join(err, staged.cleanup())
	}
	if err := staged.validateDestination(); err != nil {
		return Result{}, errors.Join(err, staged.cleanup())
	}
	if err := staged.commit(hooks); err != nil {
		return Result{}, errors.Join(err, staged.cleanup())
	}
	if err := staged.close(); err != nil {
		return Result{}, fmt.Errorf(
			"%w: close HCL output directory after commit: %w",
			fsdurable.ErrReplacementCommitted,
			err,
		)
	}
	if err := plan.applyCleanup(); err != nil {
		return Result{}, err
	}

	return Result{
		OutputPath:   plan.outputPath,
		Tables:       len(rendered.database.Tables),
		Fields:       len(rendered.database.Fields),
		Enums:        len(rendered.database.Enums),
		Diagnostics:  rendered.diagnostics,
		Cleanup:      plan.cleanupResults,
		RemovedLines: removedAnnotationLines(plan.cleanupResults),
	}, nil
}

func prepareExport(opts Options) (exportPlan, error) {
	if (opts.DryRun || opts.Diff) && !opts.Cleanup {
		return exportPlan{}, fmt.Errorf("cleanup dry-run and diff require cleanup")
	}
	rootDir, outputPath, err := resolvePaths(opts)
	if err != nil {
		return exportPlan{}, err
	}
	catalog, err := annotationmeta.NewCatalog(opts.Annotations)
	if err != nil {
		return exportPlan{}, fmt.Errorf("select Go annotation owners: %w", err)
	}

	snapshot, err := goannotationsource.Capture(rootDir)
	if err != nil {
		return exportPlan{}, fmt.Errorf("capture Go annotation sources: %w", err)
	}
	cleanupPlan, err := goannotationcleanup.NewPlan(catalog, snapshot)
	if err != nil {
		return exportPlan{}, fmt.Errorf("plan Go annotation cleanup: %w", err)
	}
	if alias, err := snapshot.SourceAlias(outputPath); err != nil {
		return exportPlan{}, err
	} else if alias != "" {
		return exportPlan{}, fmt.Errorf("%w: output %s refers to %s", ErrOutputAliasesSource, outputPath, alias)
	}
	if strings.HasSuffix(outputPath, ".go") {
		return exportPlan{}, fmt.Errorf("%w: %s", ErrOutputIsGoSource, outputPath)
	}

	cleanupResults := cleanupPlan.Results()
	if opts.Diff {
		cleanupResults = cleanupPlan.DiffResults()
	}
	if opts.Cleanup && len(cleanupResults) == 0 {
		return exportPlan{}, ErrNoRemovableAnnotations
	}

	return exportPlan{
		options:        opts,
		outputPath:     outputPath,
		snapshot:       snapshot,
		cleanup:        cleanupPlan,
		cleanupResults: cleanupResults,
	}, nil
}

func renderExport(ctx context.Context, plan exportPlan) (renderedExport, error) {
	db, err := goschema.ParseFS(plan.options.Annotations, plan.snapshot.FS(), ".")
	if err != nil {
		return renderedExport{}, plan.parseError(err)
	}
	if !schemaload.DeclaresObjects(db) {
		return renderedExport{}, ErrNoAnnotations
	}
	bindSnapshotManagedDataSourceRoot(db.ManagedData, plan.snapshot.Root())
	if alias, err := managedDataSourceAlias(db.ManagedData, plan.outputPath); err != nil {
		return renderedExport{}, err
	} else if alias != "" {
		return renderedExport{}, fmt.Errorf(
			"%w: output %s refers to %s",
			ErrOutputAliasesManagedData,
			plan.outputPath,
			alias,
		)
	}
	if err := rebaseManagedDataFiles(db.ManagedData, plan.outputPath); err != nil {
		return renderedExport{}, err
	}
	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: plan.options.HCL, CoverageVocabulary: plan.options.Annotations.CoverageVocabulary()})
	if err != nil {
		return renderedExport{}, fmt.Errorf("render HCL schema: %w", err)
	}
	diagnostics := append([]atlashclrender.Diagnostic(nil), rendered.Diagnostics...)
	diagnostics = append(diagnostics, opaqueSQLDiagnostics(db, diagnostics)...)
	secrets, err := unwrittenSecretDiagnostics(db)
	if err != nil {
		return renderedExport{}, err
	}
	diagnostics = append(diagnostics, secrets...)
	sortDiagnostics(diagnostics)
	canonicalHCL, exportedDB, err := canonicalRoundTrip(ctx, rendered.Data, plan.options.Annotations.CoverageVocabulary(), plan.options.HCL)
	if err != nil {
		return renderedExport{}, err
	}
	if plan.options.Cleanup && len(diagnostics) > 0 {
		return renderedExport{}, lossyCleanupError(diagnostics)
	}
	if !schemaload.DeclaresObjects(exportedDB) {
		return renderedExport{}, ErrNoExportableSchema
	}
	if plan.options.Cleanup {
		if err := plan.cleanup.ValidateParsed(ctx, plan.options.Annotations, db, exportedDB); err != nil {
			return renderedExport{}, fmt.Errorf("validate Go annotation cleanup coverage: %w", err)
		}
	}
	return renderedExport{
		database:    db,
		hcl:         canonicalHCL,
		diagnostics: diagnostics,
	}, nil
}

// unwrittenSecretDiagnostics reports each secret an annotation states itself and
// an owner writes as a reference to an environment variable, such as a value of a
// ClickHouse named collection. The annotation is then the one place that holds
// it, so a cleanup refuses.
func unwrittenSecretDiagnostics(db *schemamodel.Database) ([]atlashclrender.Diagnostic, error) {
	objects, err := db.FeatureObjects.All()
	if err != nil {
		return nil, err
	}
	var diagnostics []atlashclrender.Diagnostic
	for _, object := range objects {
		declarer, ok := object.Value.(schemaext.SecretDeclarer)
		if !ok {
			continue
		}
		for _, variable := range slices.Sorted(maps.Keys(declarer.DeclaredSecrets(object.Ref))) {
			diagnostics = append(diagnostics, atlashclrender.Diagnostic{Severity: atlashclrender.SeverityWarning, Path: object.Ref.Path(),
				Message: "a secret the annotation states is not written; the exported schema reads it from the environment variable " + variable})
		}
	}
	return diagnostics, nil
}

func (p exportPlan) parseError(err error) error {
	detail := fmt.Errorf("parse Go annotations: %w", err)
	if !errors.Is(err, goschema.ErrUnhostedField) {
		return detail
	}
	// An orphan field now fails during parsing, before the checks for an
	// empty export or an unsafe cleanup. Keep those classifications for the
	// same source shapes alongside the parser's location and column name.
	if !slices.ContainsFunc(p.cleanup.Annotations(), func(a goannotationcleanup.Annotation) bool {
		return a.Directive != "ptah:schema:field"
	}) {
		return fmt.Errorf("%w: %w", ErrNoExportableSchema, detail)
	}
	if p.options.Cleanup {
		return fmt.Errorf("%w: %w", goannotationcleanup.ErrUnexportedAnnotation, detail)
	}
	return detail
}

func bindSnapshotManagedDataSourceRoot(values []schemamodel.ManagedData, root string) {
	for i := range values {
		if filepath.IsAbs(values[i].SourceDir) {
			continue
		}
		values[i].SourceDir = filepath.Clean(
			filepath.Join(root, filepath.FromSlash(values[i].SourceDir)),
		)
	}
}

func (p exportPlan) validatePublication(managedData []schemamodel.ManagedData) error {
	if err := p.snapshot.Revalidate(); err != nil {
		return fmt.Errorf("revalidate Go annotation sources before HCL publication: %w", err)
	}
	alias, err := p.snapshot.SourceAlias(p.outputPath)
	if err != nil {
		return err
	}
	if alias != "" {
		return fmt.Errorf(
			"%w: output %s refers to %s",
			ErrOutputAliasesSource,
			p.outputPath,
			alias,
		)
	}
	if alias, err := managedDataSourceAlias(managedData, p.outputPath); err != nil {
		return err
	} else if alias != "" {
		return fmt.Errorf(
			"%w: output %s refers to %s",
			ErrOutputAliasesManagedData,
			p.outputPath,
			alias,
		)
	}
	return nil
}

func managedDataSourceAlias(values []schemamodel.ManagedData, outputPath string) (string, error) {
	outputInfo, err := os.Stat(outputPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("stat HCL output %s: %w", outputPath, err)
	}

	for _, value := range values {
		sourcePath := value.File
		if !filepath.IsAbs(sourcePath) {
			sourcePath = filepath.Join(value.SourceDir, sourcePath)
		}
		resolvedSource, err := pathguard.ResolveWithinRoot(sourcePath, "")
		if err != nil {
			return "", fmt.Errorf("resolve managed data file %q: %w", value.File, err)
		}
		if resolvedSource == outputPath {
			return resolvedSource, nil
		}
		if outputInfo == nil {
			continue
		}
		sourceInfo, err := os.Stat(resolvedSource)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("stat managed data file %s: %w", resolvedSource, err)
		}
		if os.SameFile(outputInfo, sourceInfo) {
			return resolvedSource, nil
		}
	}
	return "", nil
}

func rebaseManagedDataFiles(values []schemamodel.ManagedData, outputPath string) error {
	outputDir := filepath.Dir(outputPath)
	for i := range values {
		sourcePath := values[i].File
		if !filepath.IsAbs(sourcePath) {
			sourcePath = filepath.Join(values[i].SourceDir, sourcePath)
		}
		relativePath, err := filepath.Rel(outputDir, sourcePath)
		if err != nil {
			// The usual cause is two volumes: no relative path exists from
			// C:\out to D:\project, so this is not a failure to compute one
			// but the absence of one. Say that, because Go's own wording
			// ("Rel: can't make X relative to Y") reads like an internal
			// error and leaves the operator without the one fact that would
			// let them fix it.
			return fmt.Errorf(
				"rebase managed data file %q: no path from the export output %s to the file %s: %w",
				values[i].File, outputDir, sourcePath, err,
			)
		}
		values[i].File = filepath.ToSlash(relativePath)
		values[i].SourceDir = outputDir
	}
	return nil
}

func (p exportPlan) applyCleanup() error {
	if !p.options.Cleanup || p.options.DryRun || p.options.Diff {
		return nil
	}
	if err := p.cleanup.Apply(); err != nil {
		return fmt.Errorf("apply Go annotation cleanup: %w", err)
	}
	return nil
}

func removedAnnotationLines(results []goannotationcleanup.Result) int {
	total := 0
	for _, result := range results {
		total += result.RemovedLines
	}
	return total
}

func resolvePaths(opts Options) (rootDir, outputPath string, err error) {
	root := opts.RootDir
	if strings.TrimSpace(root) == "" {
		root = "."
	}
	rootDir, err = pathguard.ResolveCLIPath(root)
	if err != nil {
		return "", "", fmt.Errorf("invalid root directory: %w", err)
	}
	info, err := os.Stat(rootDir)
	if err != nil {
		return "", "", fmt.Errorf("stat root directory: %w", err)
	}
	if !info.IsDir() {
		return "", "", fmt.Errorf("root path is not a directory: %s", rootDir)
	}
	outputPath, err = pathguard.ResolveCLIPath(opts.OutputPath)
	if err != nil {
		return "", "", fmt.Errorf("invalid output path: %w", err)
	}
	return rootDir, outputPath, nil
}

func canonicalRoundTrip(ctx context.Context, data []byte, vocabulary coverage.Vocabulary, hcl hclext.Set) ([]byte, *schemamodel.Database, error) {
	hclOptions := atlashcl.Options{CoverageVocabulary: vocabulary, HCL: hcl}
	parsed, err := atlashcl.ParseWithOptions(ctx, data, "schema.hcl", hclOptions)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: parse generated schema: %w", ErrInvalidHCL, err)
	}
	canonical, err := atlashclrender.Render(parsed, atlashclrender.Options{HCL: hcl, CoverageVocabulary: vocabulary})
	if err != nil {
		return nil, nil, fmt.Errorf("%w: render canonical schema: %v", ErrInvalidHCL, err)
	}
	if len(canonical.Diagnostics) > 0 {
		return nil, nil, ErrInvalidHCL
	}
	if !bytes.Equal(canonical.Data, data) {
		return nil, nil, fmt.Errorf("%w: canonical render changed the generated schema at line %d", ErrInvalidHCL, firstChangedLine(data, canonical.Data))
	}
	reparsed, err := atlashcl.ParseWithOptions(ctx, canonical.Data, "schema.hcl", hclOptions)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: parse canonical schema: %w", ErrInvalidHCL, err)
	}
	stable, err := atlashclrender.Render(reparsed, atlashclrender.Options{HCL: hcl, CoverageVocabulary: vocabulary})
	if err != nil {
		return nil, nil, fmt.Errorf("%w: verify canonical schema: %v", ErrInvalidHCL, err)
	}
	if !bytes.Equal(stable.Data, canonical.Data) {
		return nil, nil, fmt.Errorf("%w: second render changed the generated schema at line %d", ErrInvalidHCL, firstChangedLine(canonical.Data, stable.Data))
	}
	if len(stable.Diagnostics) > 0 {
		return nil, nil, ErrInvalidHCL
	}
	return canonical.Data, parsed, nil
}

func sortDiagnostics(diagnostics []atlashclrender.Diagnostic) {
	sort.SliceStable(diagnostics, func(i, j int) bool {
		if diagnostics[i].Path != diagnostics[j].Path {
			return diagnostics[i].Path < diagnostics[j].Path
		}
		return diagnostics[i].Message < diagnostics[j].Message
	})
}

func lossyCleanupError(diagnostics []atlashclrender.Diagnostic) error {
	var builder strings.Builder
	for _, diagnostic := range diagnostics {
		fmt.Fprintf(&builder, "\n- %s: %s", diagnostic.Path, diagnostic.Message)
	}
	return fmt.Errorf("%w:%s", ErrLossyCleanup, builder.String())
}

func hasRolePasswords(roles []schemamodel.Role) bool {
	return slices.ContainsFunc(roles, func(role schemamodel.Role) bool {
		return role.Password != ""
	})
}

func stageOutput(path string, data []byte, roles []schemamodel.Role) (stagedOutput, error) {
	parentPath := filepath.Dir(path)
	if err := os.MkdirAll(parentPath, 0o755); err != nil {
		return stagedOutput{}, fmt.Errorf("create HCL output directory: %w", err)
	}
	parent, err := pathguard.OpenDirectory(parentPath)
	if err != nil {
		return stagedOutput{}, fmt.Errorf("open HCL output directory: %w", err)
	}
	targetName := filepath.Base(path)
	original, mode, err := captureOutputState(parent, targetName, path, roles)
	if err != nil {
		return stagedOutput{}, errors.Join(err, parent.Close())
	}
	file, tempName, err := parent.CreateTemp("." + targetName + ".tmp-*")
	if err != nil {
		return stagedOutput{}, errors.Join(
			fmt.Errorf("create temporary HCL output: %w", err),
			parent.Close(),
		)
	}
	staged := stagedOutput{
		outputPath: path,
		parent:     parent,
		targetName: targetName,
		tempName:   tempName,
		mode:       mode,
		original:   original,
	}
	if _, err := file.Write(data); err != nil {
		return stagedOutput{}, errors.Join(
			fmt.Errorf("write temporary HCL output: %w", err),
			file.Close(),
			staged.cleanup(),
		)
	}
	if err := file.Sync(); err != nil {
		return stagedOutput{}, errors.Join(
			fmt.Errorf("sync temporary HCL output: %w", err),
			file.Close(),
			staged.cleanup(),
		)
	}
	info, err := file.Stat()
	if err != nil {
		return stagedOutput{}, errors.Join(
			fmt.Errorf("stat temporary HCL output: %w", err),
			file.Close(),
			staged.cleanup(),
		)
	}
	if err := file.Close(); err != nil {
		return stagedOutput{}, errors.Join(
			fmt.Errorf("close temporary HCL output: %w", err),
			staged.cleanup(),
		)
	}
	staged.tempInfo = info
	if err := parent.Sync(); err != nil {
		return stagedOutput{}, errors.Join(
			fmt.Errorf("sync temporary HCL output directory: %w", err),
			staged.cleanup(),
		)
	}
	return staged, nil
}

func captureOutputState(
	parent *pathguard.OpenedDirectory,
	targetName, outputPath string,
	roles []schemamodel.Role,
) (outputState, os.FileMode, error) {
	info, data, err := readOutputFile(parent, targetName, outputPath)
	if errors.Is(err, os.ErrNotExist) {
		return outputState{}, 0o600, nil
	}
	if err != nil {
		return outputState{}, 0, err
	}
	mode := info.Mode().Perm()
	if hasRolePasswords(roles) {
		mode = 0o600
	}
	return outputState{exists: true, info: info, data: data}, mode, nil
}

func readOutputFile(
	parent *pathguard.OpenedDirectory,
	targetName, outputPath string,
) (fs.FileInfo, []byte, error) {
	entryInfo, err := parent.Lstat(targetName)
	if err != nil {
		return nil, nil, fmt.Errorf("stat HCL output %s: %w", outputPath, err)
	}
	if !entryInfo.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("HCL output is not a regular file: %s", outputPath)
	}
	file, err := parent.Open(targetName)
	if err != nil {
		return nil, nil, fmt.Errorf("open HCL output %s: %w", outputPath, err)
	}
	info, statErr := file.Stat()
	openedEntryInfo, restatErr := parent.Lstat(targetName)
	validationErr := errors.Join(statErr, restatErr)
	if validationErr == nil {
		validationErr = validateOpenedOutputFile(outputPath, entryInfo, info, openedEntryInfo)
	}
	var data []byte
	readErr := error(nil)
	if validationErr == nil {
		data, readErr = io.ReadAll(file)
	}
	finalInfo, finalStatErr := file.Stat()
	finalEntryInfo, finalRestatErr := parent.Lstat(targetName)
	finalValidationErr := errors.Join(finalStatErr, finalRestatErr)
	if finalValidationErr == nil && validationErr == nil {
		finalValidationErr = validateReadOutputFile(outputPath, info, finalInfo, finalEntryInfo)
	}
	closeErr := file.Close()
	if err := errors.Join(
		validationErr,
		readErr,
		finalValidationErr,
		closeErr,
	); err != nil {
		return nil, nil, err
	}
	return finalInfo, data, nil
}

func validateOpenedOutputFile(
	outputPath string,
	entryInfo, info, openedEntryInfo fs.FileInfo,
) error {
	if !info.Mode().IsRegular() ||
		!openedEntryInfo.Mode().IsRegular() ||
		!os.SameFile(entryInfo, info) ||
		!os.SameFile(info, openedEntryInfo) {
		return fmt.Errorf("%w: %s", ErrOutputChanged, outputPath)
	}
	return nil
}

func validateReadOutputFile(
	outputPath string,
	info, finalInfo, finalEntryInfo fs.FileInfo,
) error {
	if !finalInfo.Mode().IsRegular() ||
		!finalEntryInfo.Mode().IsRegular() ||
		info.Mode() != finalInfo.Mode() ||
		finalInfo.Mode() != finalEntryInfo.Mode() ||
		info.Size() != finalInfo.Size() ||
		!info.ModTime().Equal(finalInfo.ModTime()) ||
		!os.SameFile(info, finalInfo) ||
		!os.SameFile(finalInfo, finalEntryInfo) {
		return fmt.Errorf("%w: %s", ErrOutputChanged, outputPath)
	}
	return nil
}

func (s *stagedOutput) validateParent() error {
	if err := s.parent.Revalidate(); err != nil {
		return fmt.Errorf("%w: revalidate output parent %s: %w", ErrOutputChanged, s.outputPath, err)
	}
	return nil
}

func (s *stagedOutput) validateDestination() error {
	if err := s.validateParent(); err != nil {
		return err
	}
	info, data, err := readOutputFile(s.parent, s.targetName, s.outputPath)
	if !s.original.exists && errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrOutputChanged, s.outputPath, err)
	}
	if !s.original.exists ||
		!os.SameFile(s.original.info, info) ||
		s.original.info.Mode() != info.Mode() ||
		!bytes.Equal(s.original.data, data) {
		return fmt.Errorf("%w: %s", ErrOutputChanged, s.outputPath)
	}
	return nil
}

// expectedDestination states what the commit is allowed to replace. The
// pre-commit validateDestination call stays as the cheap early reject that also
// compares bytes; this is the guarantee, because it is enforced by the rename
// itself rather than by an earlier syscall.
func (s *stagedOutput) expectedDestination() fsdurable.Destination {
	if s.original.exists {
		return fsdurable.ExpectFile(s.original.info)
	}
	return fsdurable.ExpectAbsent()
}

func (s *stagedOutput) commit(hooks exportHooks) error {
	if err := s.validateDestination(); err != nil {
		return err
	}
	if err := s.parent.Revalidate(); err != nil {
		return fmt.Errorf(
			"%w: revalidate output parent before commit: %w",
			ErrOutputChanged,
			err,
		)
	}
	hooks.runBeforeCommit()
	replaceErr := s.parent.PublishFile(
		s.tempName,
		s.targetName,
		s.tempInfo,
		s.mode,
		s.expectedDestination(),
	)
	committed := replaceErr == nil || errors.Is(replaceErr, fsdurable.ErrReplacementCommitted)
	if !committed {
		if errors.Is(replaceErr, fsdurable.ErrDestinationChanged) {
			return fmt.Errorf("%w: %s: %w", ErrOutputChanged, s.outputPath, replaceErr)
		}
		return fmt.Errorf("commit HCL output: %w", replaceErr)
	}
	s.tempName = ""
	commitErr := errors.Join(replaceErr, s.parent.Revalidate())
	if commitErr == nil {
		return nil
	}
	if !errors.Is(commitErr, fsdurable.ErrReplacementCommitted) {
		commitErr = fmt.Errorf("%w: %w", fsdurable.ErrReplacementCommitted, commitErr)
	}
	return fmt.Errorf("commit HCL output: %w", commitErr)
}

func (s *stagedOutput) cleanup() error {
	removeErr := error(nil)
	syncErr := error(nil)
	if s.tempName != "" {
		removeErr = s.parent.Remove(s.tempName)
		if errors.Is(removeErr, os.ErrNotExist) {
			removeErr = nil
		}
		if removeErr == nil {
			s.tempName = ""
			syncErr = s.parent.Sync()
		}
	}
	closeParentErr := s.closeParent()
	return errors.Join(
		wrapOutputError("remove temporary HCL output", removeErr),
		wrapOutputError("sync HCL output directory", syncErr),
		wrapOutputError("close HCL output directory", closeParentErr),
	)
}

func (s *stagedOutput) close() error {
	return wrapOutputError("close HCL output directory", s.closeParent())
}

func (s *stagedOutput) closeParent() error {
	if s.parent == nil {
		return nil
	}
	err := s.parent.Close()
	s.parent = nil
	return err
}

func wrapOutputError(action string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", action, err)
}

func firstChangedLine(a, b []byte) int {
	line := 1
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			break
		}
		if a[i] == '\n' {
			line++
		}
	}
	return line
}
