package projectconfig

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing/fstest"
	"text/template"
	"time"

	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasregistry"
	"ptah.run/internal/atlasruntimevar"
	"ptah.run/internal/cloudtoken"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/loaderlimit"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/processcapture"
	"ptah.run/internal/remotemigrationdir"
	"ptah.run/internal/secretdisplay"
)

const (
	atlasExternalDataSourceTimeout = 60 * time.Second
	atlasRuntimeVariableTimeout    = 10 * time.Second
)

func (p atlasParser) resolveAtlasDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if err := p.runContext.Err(); err != nil {
		return cty.NilVal, err
	}
	switch block.Labels[0] {
	case "hcl_schema":
		return p.hclSchemaDataSource(block)
	case "external_schema":
		return p.resolveExternalSchemaDataSource(block)
	case "sql":
		return p.sqlDataSource(block)
	case "external":
		return p.externalDataSource(block)
	case "runtimevar":
		return p.runtimeVariableDataSource(block)
	case "template_dir":
		return p.templateDirectoryDataSource(block)
	case "aws_rds_token":
		return p.awsRDSTokenDataSource(block)
	case "azure_db_token":
		return p.azureDBTokenDataSource(block)
	case "databricks_lakebase_token":
		return p.lakebaseTokenDataSource(block)
	case "composite_schema":
		return p.compositeSchemaDataSource(block)
	case "gcp_cloudsql_token":
		return p.gcpCloudSQLTokenDataSource(block)
	case "remote_dir":
		return p.remoteDirectoryDataSource(block)
	case "remote_schema":
		return p.remoteSchemaDataSource(block)
	default:
		return cty.NilVal, unsupported("data."+block.Labels[0], block.TypeRange)
	}
}

func (p atlasParser) resolveExternalSchemaDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if p.rejectExternalSchema {
		return cty.NilVal, errors.New("data.external_schema is not supported by the community version of Atlas")
	}
	source, err := p.externalSchemaDataSource(block)
	if err != nil {
		return cty.NilVal, err
	}
	name := block.Labels[1]
	p.externalSchemas[name] = source
	return cty.ObjectVal(map[string]cty.Value{
		"url": cty.StringVal(externalSchemaMarkerScheme + name),
	}), nil
}

func (p atlasParser) sqlDataSource(block *hclsyntax.Block) (_ cty.Value, resultErr error) {
	if err := validateAtlasDataSourceBody(block, "url", "query", "args"); err != nil {
		return cty.NilVal, err
	}
	rawURL, err := p.requiredDataSourceString(block, "url")
	if err != nil {
		return cty.NilVal, err
	}
	query, err := p.requiredDataSourceString(block, "query")
	if err != nil {
		return cty.NilVal, err
	}
	args, err := p.sqlDataSourceArgs(block)
	if err != nil {
		return cty.NilVal, err
	}

	connection, err := dbschema.ConnectToDatabase(p.runContext, rawURL)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "opening database", err, rawURL)
	}
	defer func() {
		resultErr = errors.Join(resultErr, connection.Close())
	}()
	rows, err := connection.QueryContext(p.runContext, query, args...)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "executing query", err, rawURL, query)
	}
	defer func() {
		resultErr = errors.Join(resultErr, rows.Close())
	}()

	values := make([]cty.Value, 0)
	for rows.Next() {
		var raw any
		if err := rows.Scan(&raw); err != nil {
			return cty.NilVal, p.dataSourceError(block, "scanning row", err, rawURL, query)
		}
		value, err := atlasSQLValue(raw)
		if err != nil {
			return cty.NilVal, p.dataSourceError(block, "", err, rawURL, query)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		return cty.NilVal, p.dataSourceError(block, "reading rows", err, rawURL, query)
	}
	result, err := atlasSQLResult(values)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "", err, rawURL, query)
	}
	return result, nil
}

func (p atlasParser) sqlDataSourceArgs(block *hclsyntax.Block) ([]any, error) {
	attr, ok := block.Body.Attributes["args"]
	if !ok {
		return nil, nil
	}
	value, err := p.decodedAttrValue("args", attr, "a tuple or list")
	if err != nil {
		return nil, err
	}
	if !value.CanIterateElements() || value.Type() == cty.String {
		return nil, p.invalidValue("args", attr, fmt.Errorf("expected a tuple or list"))
	}
	args := make([]any, 0, value.LengthInt())
	iterator := value.ElementIterator()
	for iterator.Next() {
		_, item := iterator.Element()
		arg, err := atlasSQLArgument(item)
		if err != nil {
			return nil, p.invalidValue("args", attr, err)
		}
		args = append(args, arg)
	}
	return args, nil
}

func atlasSQLArgument(value cty.Value) (any, error) {
	if value.IsNull() || !value.IsKnown() {
		return nil, nil
	}
	switch value.Type() {
	case cty.String:
		return value.AsString(), nil
	case cty.Bool:
		return value.True(), nil
	case cty.Number:
		return atlasNumberToGo(value)
	default:
		return nil, fmt.Errorf("unsupported SQL argument type %s", value.Type().FriendlyName())
	}
}

func atlasSQLValue(value any) (cty.Value, error) {
	switch value := value.(type) {
	case string:
		return cty.StringVal(value), nil
	case []byte:
		return cty.StringVal(string(value)), nil
	case bool:
		return cty.BoolVal(value), nil
	case int:
		return cty.NumberIntVal(int64(value)), nil
	case int8:
		return cty.NumberIntVal(int64(value)), nil
	case int16:
		return cty.NumberIntVal(int64(value)), nil
	case int32:
		return cty.NumberIntVal(int64(value)), nil
	case int64:
		return cty.NumberIntVal(value), nil
	case uint:
		return cty.NumberUIntVal(uint64(value)), nil
	case uint8:
		return cty.NumberUIntVal(uint64(value)), nil
	case uint16:
		return cty.NumberUIntVal(uint64(value)), nil
	case uint32:
		return cty.NumberUIntVal(uint64(value)), nil
	case uint64:
		return cty.NumberUIntVal(value), nil
	case float32:
		return cty.NumberFloatVal(float64(value)), nil
	case float64:
		return cty.NumberFloatVal(value), nil
	case time.Time:
		return cty.StringVal(value.Format(time.RFC3339Nano)), nil
	default:
		return cty.NilVal, fmt.Errorf("unsupported row type: %T", value)
	}
}

func atlasSQLResult(values []cty.Value) (cty.Value, error) {
	resultValues := cty.ListValEmpty(cty.NilType)
	first := cty.NullVal(cty.DynamicPseudoType)
	if len(values) > 0 {
		firstType := values[0].Type()
		for _, value := range values[1:] {
			if !value.Type().Equals(firstType) {
				return cty.NilVal, fmt.Errorf(
					"query rows have inconsistent types: %s then %s",
					firstType.FriendlyName(),
					value.Type().FriendlyName(),
				)
			}
		}
		resultValues = cty.ListVal(values)
		first = values[0]
	}
	return cty.ObjectVal(map[string]cty.Value{
		"count":  cty.NumberIntVal(int64(len(values))),
		"value":  first,
		"values": resultValues,
	}), nil
}

func (p atlasParser) externalDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if err := validateAtlasDataSourceBody(block, "program", "working_dir", "timeout"); err != nil {
		return cty.NilVal, err
	}
	attr, ok := block.Body.Attributes["program"]
	if !ok {
		return cty.NilVal, missingAtlasDataSourceAttr(block, "program")
	}
	program, err := p.stringListAttr("program", attr)
	if err != nil {
		return cty.NilVal, err
	}
	if len(program) == 0 || strings.TrimSpace(program[0]) == "" {
		return cty.NilVal, p.invalidValue("program", attr, fmt.Errorf("expected a non-empty program list"))
	}
	workingDir := ""
	if attr, ok := block.Body.Attributes["working_dir"]; ok {
		workingDir, err = p.stringAttr("working_dir", attr)
		if err != nil {
			return cty.NilVal, err
		}
		workingDir = p.resolveExternalSchemaWorkingDir(workingDir)
	}
	timeout := atlasExternalDataSourceTimeout
	if attr := block.Body.Attributes["timeout"]; attr != nil {
		timeout, err = p.programTimeout(attr)
		if err != nil {
			return cty.NilVal, err
		}
	}
	result, err := processcapture.Run(p.runContext, processcapture.Command{
		Origin:  fmt.Sprintf("atlas.hcl data \"external\" %q", block.Labels[1]),
		Args:    program,
		Dir:     workingDir,
		Timeout: timeout,
	})
	if err != nil {
		if failure, ok := errors.AsType[*processcapture.Failure](err); ok && failure.Kind == processcapture.FailureTimedOut && p.runContext.Err() == nil {
			return cty.NilVal, p.dataSourceError(block, "running program "+program[0], fmt.Errorf("timed out after %s. Set timeout on the external block: %w", timeout, failure.Err), program...)
		}
		return cty.NilVal, p.externalDataSourceError(block, program, err)
	}
	return cty.StringVal(string(result.Stdout)), nil
}

func (p atlasParser) externalDataSourceError(
	block *hclsyntax.Block,
	program []string,
	err error,
) error {
	if errors.Is(err, execpolicy.ErrRefused) {
		// The refusal already names the block and the program; wrapping it in
		// "running program" would claim it started.
		return err
	}
	var failure *processcapture.Failure
	if !errors.As(err, &failure) {
		return p.dataSourceError(block, "running program "+program[0], err, program...)
	}
	cause := failure.Err
	stderr := strings.TrimSpace(secretdisplay.Sanitize(failure.Stderr, os.Environ(), program))
	switch failure.Kind {
	case processcapture.FailureStartOrExit:
		if stderr != "" {
			cause = errors.New(stderr)
		}
	case processcapture.FailureCanceled, processcapture.FailureTimedOut:
		if stderr != "" {
			cause = fmt.Errorf("%s: %w", stderr, failure.Err)
		}
	case processcapture.FailureOutputLimit:
		cause = fmt.Errorf("program produced more than %d bytes of output", processcapture.DefaultMaxStdout)
	}
	return p.dataSourceError(block, "running program "+program[0], cause, program...)
}

func (p atlasParser) runtimeVariableDataSource(block *hclsyntax.Block) (_ cty.Value, resultErr error) {
	if err := validateAtlasDataSourceBody(block, "url"); err != nil {
		return cty.NilVal, err
	}
	rawURL, err := p.requiredDataSourceString(block, "url")
	if err != nil {
		return cty.NilVal, err
	}
	openURL, timeout, err := atlasRuntimeVariableURL(rawURL)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "opening variable", err, rawURL)
	}
	runContext, cancel := context.WithTimeout(p.runContext, timeout)
	defer cancel()
	variable, err := atlasruntimevar.Open(runContext, openURL)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "opening variable", err, rawURL)
	}
	defer func() {
		resultErr = errors.Join(resultErr, variable.Close())
	}()
	snapshot, err := variable.Latest(runContext)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "getting latest snapshot", err, rawURL)
	}
	switch value := snapshot.Value.(type) {
	case []byte:
		return cty.StringVal(string(value)), nil
	case string:
		return cty.StringVal(value), nil
	default:
		return cty.NilVal, p.dataSourceError(
			block,
			"getting latest snapshot",
			fmt.Errorf("unsupported runtime variable type %T", value),
			rawURL,
		)
	}
}

func atlasRuntimeVariableURL(rawURL string) (string, time.Duration, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", 0, err
	}
	query := parsed.Query()
	timeout := atlasRuntimeVariableTimeout
	if rawTimeout := query.Get("timeout"); rawTimeout != "" {
		parsedTimeout, err := time.ParseDuration(rawTimeout)
		if err != nil {
			return "", 0, fmt.Errorf("invalid timeout %q: %w", rawTimeout, err)
		}
		if parsedTimeout <= 0 {
			return "", 0, fmt.Errorf("timeout must be positive, got %q", rawTimeout)
		}
		timeout = parsedTimeout
		query.Del("timeout")
		parsed.RawQuery = query.Encode()
	}
	return parsed.String(), timeout, nil
}

func (p atlasParser) templateDirectoryDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if err := validateAtlasDataSourceBody(block, "path", "vars"); err != nil {
		return cty.NilVal, err
	}
	rawPath, err := p.requiredDataSourceString(block, "path")
	if err != nil {
		return cty.NilVal, err
	}
	variables, err := p.templateDirectoryVariables(block)
	if err != nil {
		return cty.NilVal, err
	}
	fsPath, memPath, err := p.templateDirectoryPath(rawPath)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "reading template directory", err, rawPath)
	}
	directory, err := renderAtlasTemplateDirectory(p.fsys, fsPath, variables)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "rendering template directory", err, rawPath)
	}
	memURL := memDirectoryURL(filepath.ToSlash(memPath), block.Labels[1])
	p.migrationDirectories[memURL] = MigrationDirectorySource{
		FileSystem: directory,
		Path:       fsPath,
	}
	return cty.ObjectVal(map[string]cty.Value{
		"url": cty.StringVal(memURL),
	}), nil
}

func (p atlasParser) templateDirectoryVariables(block *hclsyntax.Block) (map[string]any, error) {
	attr, ok := block.Body.Attributes["vars"]
	if !ok {
		return make(map[string]any), nil
	}
	value, err := p.decodedAttrValue("vars", attr, "an object or map")
	if err != nil {
		return nil, err
	}
	if !value.Type().IsObjectType() && !value.Type().IsMapType() {
		return nil, p.invalidValue("vars", attr, fmt.Errorf("expected an object or map"))
	}
	variables := make(map[string]any, value.LengthInt())
	iterator := value.ElementIterator()
	for iterator.Next() {
		key, item := iterator.Element()
		converted, err := atlasTemplateVariableToGo(item)
		if err != nil {
			return nil, p.invalidValue("vars", attr, err)
		}
		variables[key.AsString()] = converted
	}
	return variables, nil
}

// memDirectoryURL builds the in-memory handle a rendered or pulled directory is
// registered under.
//
// The block label is escaped rather than joined as a path segment. Joining
// normalizes, and two distinct labels that normalize to the same segment --
// `a/../b` and `b` -- would produce one key: the second registration would
// replace the first filesystem while both HCL values still carry that key, so
// an env selecting the first block would execute the second block's migrations.
func memDirectoryURL(prefix, name string) string {
	// The prefix keeps the escaping and the slash count url.URL gave it before
	// this helper existed -- data.template_dir's handle is compared against the
	// pinned binary's output, and `mem://templates/x` and `mem:///templates/x`
	// are not the same string to that comparison.
	base := (&url.URL{Scheme: "mem", Path: prefix}).String()
	return strings.TrimSuffix(base, "/") + "/" + url.PathEscape(name)
}

func (p atlasParser) templateDirectoryPath(rawPath string) (fsPath, memPath string, err error) {
	if strings.Contains(rawPath, "://") && !fileurl.Is(rawPath) {
		return "", "", fmt.Errorf("unsupported URL scheme: %s", rawPath)
	}
	pathValue := fileurl.Trim(rawPath)
	absBase, err := filepath.Abs(p.baseDir)
	if err != nil {
		return "", "", err
	}
	fsPath = pathValue
	if filepath.IsAbs(pathValue) {
		fsPath, err = filepath.Rel(absBase, pathValue)
		if err != nil {
			return "", "", err
		}
	}
	fsPath = filepath.ToSlash(filepath.Clean(fsPath))
	if fsPath == ".." || strings.HasPrefix(fsPath, "../") {
		return "", "", fmt.Errorf("path escapes atlas.hcl directory: %s", rawPath)
	}
	if err := atlasCheckSandboxedFSPath(p.fsys, fsPath); err != nil {
		return "", "", err
	}
	return fsPath, filepath.Clean(pathValue), nil
}

func renderAtlasTemplateDirectory(
	fsys fs.FS,
	dir string,
	variables map[string]any,
) (fs.FS, error) {
	paths, names, err := atlasTemplateDirectoryFiles(fsys, dir)
	if err != nil {
		return nil, err
	}
	templates := template.New("template_dir").Option("missingkey=error")
	templatePaths := make(map[string]string, len(paths))
	for _, filePath := range paths {
		relative, err := filepath.Rel(dir, filePath)
		if err != nil {
			return nil, err
		}
		relative = filepath.ToSlash(relative)
		name := filepath.Base(relative)
		if previous, exists := templatePaths[name]; exists {
			return nil, fmt.Errorf("duplicate template name %q in %s and %s", name, previous, relative)
		}
		templatePaths[name] = relative
		if err := atlasCheckSandboxedFSPath(fsys, filePath); err != nil {
			return nil, fmt.Errorf("read %s: %w", relative, err)
		}
		raw, err := fs.ReadFile(fsys, filePath)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", relative, err)
		}
		_, err = templates.New(name).Parse(string(raw))
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", relative, err)
		}
	}
	files := fstest.MapFS{}
	for _, name := range names {
		var rendered bytes.Buffer
		if err := templates.ExecuteTemplate(&rendered, name, variables); err != nil {
			return nil, fmt.Errorf("execute %s: %w", name, err)
		}
		files[name] = &fstest.MapFile{Data: bytes.Clone(rendered.Bytes()), Mode: 0o444}
	}
	sum, err := migratesum.ComputeAtlasFiles(files, names)
	if err != nil {
		return nil, err
	}
	files[migratesum.AtlasFileName] = &fstest.MapFile{Data: sum.Bytes(), Mode: 0o444}
	return migrationsnapshot.Capture(files)
}

func atlasTemplateDirectoryFiles(fsys fs.FS, dir string) (paths, names []string, err error) {
	err = fs.WalkDir(fsys, dir, func(filePath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(dir, filePath)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		paths = append(paths, filePath)
		if !strings.Contains(relative, "/") && filepath.Ext(relative) == ".sql" {
			names = append(names, relative)
		}
		return nil
	})
	sort.Strings(paths)
	sort.Strings(names)
	return paths, names, err
}

func atlasTemplateVariableToGo(value cty.Value) (any, error) {
	typeName := value.Type().FriendlyName()
	if value.IsNull() || !value.IsKnown() {
		return nil, atlasTemplateVariableTypeError(typeName)
	}
	switch value.Type() {
	case cty.String:
		return value.AsString(), nil
	case cty.Bool:
		return value.True(), nil
	case cty.Number:
		return atlasNumberToGo(value)
	}
	if !value.Type().IsListType() {
		return nil, atlasTemplateVariableTypeError(typeName)
	}
	switch value.Type().ElementType() {
	case cty.String:
		return atlasTemplateStringList(value), nil
	case cty.Number:
		return atlasTemplateNumberList(value)
	case cty.Bool:
		return atlasTemplateBoolList(value), nil
	default:
		return nil, atlasTemplateVariableTypeError(typeName)
	}
}

func atlasNumberToGo(value cty.Value) (any, error) {
	precise := value.AsBigFloat()
	if precise.IsInt() {
		number, accuracy := precise.Int64()
		if accuracy != big.Exact {
			return nil, fmt.Errorf("integer is outside the signed 64-bit range")
		}
		return number, nil
	}
	number, _ := precise.Float64()
	if math.IsInf(number, 0) || number == 0 {
		return nil, fmt.Errorf("number is outside the float64 range")
	}
	return number, nil
}

func atlasTemplateStringList(value cty.Value) []string {
	values := make([]string, 0, value.LengthInt())
	iterator := value.ElementIterator()
	for iterator.Next() {
		_, item := iterator.Element()
		values = append(values, item.AsString())
	}
	return values
}

func atlasTemplateNumberList(value cty.Value) ([]any, error) {
	values := make([]any, 0, value.LengthInt())
	iterator := value.ElementIterator()
	for iterator.Next() {
		_, item := iterator.Element()
		if item.IsNull() || !item.IsKnown() {
			return nil, atlasTemplateVariableTypeError(item.Type().FriendlyName())
		}
		number, err := atlasNumberToGo(item)
		if err != nil {
			return nil, err
		}
		values = append(values, number)
	}
	return values, nil
}

func atlasTemplateBoolList(value cty.Value) []bool {
	values := make([]bool, 0, value.LengthInt())
	iterator := value.ElementIterator()
	for iterator.Next() {
		_, item := iterator.Element()
		values = append(values, item.True())
	}
	return values
}

func atlasTemplateVariableTypeError(typeName string) error {
	return fmt.Errorf(
		`attribute "vars" must be a map of strings, numbers or booleans, got: %s`,
		typeName,
	)
}

func validateAtlasDataSourceBody(block *hclsyntax.Block, allowed ...string) error {
	if len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block.Body.Blocks[0])
	}
	for name, attr := range block.Body.Attributes {
		if !slices.Contains(allowed, name) {
			return unsupportedAttr(name, attr)
		}
	}
	return nil
}

func validateAtlasDataSourceShape(block *hclsyntax.Block) error {
	typ := block.Labels[0]
	switch typ {
	case "hcl_schema":
		return validateHCLSchemaShape(block)
	case "external_schema":
		if err := validateAtlasDataSourceBody(block, "program", "format", "working_dir", "env", "timeout"); err != nil {
			return err
		}
		if _, ok := block.Body.Attributes["program"]; !ok {
			return fmt.Errorf(
				"atlas.hcl data.external_schema %q requires a non-empty program list at %s:%d",
				block.Labels[1],
				block.TypeRange.Filename,
				block.TypeRange.Start.Line,
			)
		}
		return nil
	case "sql":
		return validateRequiredAtlasDataSourceAttrs(block, []string{"url", "query"}, "url", "query", "args")
	case "external":
		return validateRequiredAtlasDataSourceAttrs(block, []string{"program"}, "program", "working_dir", "timeout")
	case "runtimevar":
		return validateRequiredAtlasDataSourceAttrs(block, []string{"url"}, "url")
	case "template_dir":
		return validateRequiredAtlasDataSourceAttrs(block, []string{"path"}, "path", "vars")
	case "aws_rds_token":
		return validateAWSRDSTokenShape(block)
	case "azure_db_token":
		return validateAzureDBTokenShape(block)
	case "databricks_lakebase_token":
		return validateRequiredAtlasDataSourceAttrs(block, []string{"endpoint"}, "endpoint", "profile")
	case "composite_schema":
		return validateCompositeSchemaShape(block)
	case "gcp_cloudsql_token":
		// No body schema, and none required: the pinned community binary
		// decodes a block carrying an unrecognized attribute and goes
		// straight to the token exchange, where `data "gcp_cloudsql_token"
		// "g" { bogus = "x" }` answers `getting token: oauth2: ...` rather
		// than "Unsupported argument". Refusing the attribute here would
		// refuse a project that binary accepts.
		return nil
	case "remote_dir":
		return validateRequiredAtlasDataSourceAttrs(block, []string{"name"}, "name", "tag", "version")
	case "remote_schema":
		return validateRequiredAtlasDataSourceAttrs(block, []string{"name"}, "name", "tag", "version")
	default:
		return unsupported("data."+typ, block.TypeRange)
	}
}

// validateAtlasDataSourceDeclarationShape validates the syntax Ptah knows
// without executing a data source. Recognized cloud sources stay lazy because
// this compatibility layer does not implement their runtime contracts yet.
func validateAtlasDataSourceDeclarationShape(block *hclsyntax.Block) error {
	// cloud_databases is unavailable even with a valid body. Refuse it only
	// when the selected environment reads it, before evaluating any of its inputs.
	if block.Labels[0] == "cloud_databases" {
		return nil
	}
	return validateAtlasDataSourceShape(block)
}

func validateRequiredAtlasDataSourceAttrs(
	block *hclsyntax.Block,
	required []string,
	allowed ...string,
) error {
	if err := validateAtlasDataSourceBody(block, allowed...); err != nil {
		return err
	}
	for _, name := range required {
		if _, ok := block.Body.Attributes[name]; !ok {
			return missingAtlasDataSourceAttr(block, name)
		}
	}
	return nil
}

func (p atlasParser) requiredDataSourceString(block *hclsyntax.Block, name string) (string, error) {
	attr, ok := block.Body.Attributes[name]
	if !ok {
		return "", missingAtlasDataSourceAttr(block, name)
	}
	return p.stringAttr(name, attr)
}

func missingAtlasDataSourceAttr(block *hclsyntax.Block, name string) error {
	return fmt.Errorf(
		"atlas.hcl data.%s %q requires %s at %s:%d",
		block.Labels[0],
		block.Labels[1],
		name,
		block.TypeRange.Filename,
		block.TypeRange.Start.Line,
	)
}

func (p atlasParser) dataSourceError(
	block *hclsyntax.Block,
	action string,
	err error,
	secrets ...string,
) error {
	if err == nil {
		return nil
	}
	safe := secretdisplay.SanitizeErrorKnown(err, os.Environ(), secrets, p.displaySecrets())
	prefix := fmt.Sprintf("data.%s.%s", block.Labels[0], block.Labels[1])
	if action == "" {
		return fmt.Errorf("%s: %w", prefix, safe)
	}
	return fmt.Errorf("%s: %s: %w", prefix, action, safe)
}

// awsRDSTokenDataSource mints an RDS IAM authentication token.
//
// The value is a password, so it joins the sensitive set before it can reach a
// diagnostic: a signing or credential failure that echoed the token would put
// a live credential in a log line.
func (p atlasParser) awsRDSTokenDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if err := validateAWSRDSTokenShape(block); err != nil {
		return cty.NilVal, err
	}
	endpoint, err := p.requiredDataSourceString(block, "endpoint")
	if err != nil {
		return cty.NilVal, err
	}
	username, err := p.requiredDataSourceString(block, "username")
	if err != nil {
		return cty.NilVal, err
	}
	region, err := p.optionalAtlasDataSourceString(block, "region")
	if err != nil {
		return cty.NilVal, err
	}
	profile, err := p.optionalAtlasDataSourceString(block, "profile")
	if err != nil {
		return cty.NilVal, err
	}
	token, err := cloudtoken.AWSRDSToken(p.runContext, cloudtoken.AWSRDSOptions{
		Endpoint: endpoint,
		Username: username,
		Region:   region,
		Profile:  profile,
	})
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "minting token", err)
	}
	p.recordSensitiveValue(token)
	return cty.StringVal(token), nil
}

// gcpCloudSQLTokenDataSource mints a Cloud SQL IAM access token.
func (p atlasParser) gcpCloudSQLTokenDataSource(block *hclsyntax.Block) (cty.Value, error) {
	token, err := cloudtoken.GCPCloudSQLToken(p.runContext)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "minting token", err)
	}
	p.recordSensitiveValue(token)
	return cty.StringVal(token), nil
}

// optionalAtlasDataSourceString reads an attribute that may be absent,
// answering the empty string when it is.
func (p atlasParser) optionalAtlasDataSourceString(
	block *hclsyntax.Block,
	name string,
) (string, error) {
	attr, ok := block.Body.Attributes[name]
	if !ok {
		return "", nil
	}
	return p.stringAttr(name, attr)
}

// recordSensitiveValue adds a minted credential to the set every diagnostic is
// sanitized against.
//
// The escaped spellings join it too. A token reaches a URL through
// `urlescape`, `urluserinfo` or `urlsetpath`, which rewrite the characters a
// URL reserves, each by its own rule, and a diagnostic quoting that URL would
// otherwise carry the token in a form the literal replacement does not
// recognize.
func (p atlasParser) recordSensitiveValue(value string) {
	if p.sensitiveValues == nil || value == "" {
		return
	}
	*p.sensitiveValues = append(*p.sensitiveValues,
		value,
		url.QueryEscape(value),
		url.PathEscape(value),
		strings.TrimPrefix((&url.URL{Path: "/" + value}).EscapedPath(), "/"),
		strings.TrimPrefix(url.UserPassword("", value).String(), ":"),
	)
}

// validateAWSRDSTokenShape is the single statement of the block's schema.
//
// It is one function because the shape is asked for twice -- once when a
// declaration is validated and once when it is resolved -- and two copies of
// an attribute list are two lists that drift.
func validateAWSRDSTokenShape(block *hclsyntax.Block) error {
	return validateRequiredAtlasDataSourceAttrs(
		block,
		[]string{"endpoint", "username"},
		"endpoint", "username", "region", "profile",
	)
}

// azureDBTokenDataSource mints a Microsoft Entra access token for an Azure
// database, which the env writes as the password of its URL.
//
// The value joins the sensitive set before it can reach a diagnostic, as the
// RDS token does: it is a live credential for as long as it lasts.
func (p atlasParser) azureDBTokenDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if err := validateAzureDBTokenShape(block); err != nil {
		return cty.NilVal, err
	}
	tenantID, err := p.optionalAtlasDataSourceString(block, "tenant_id")
	if err != nil {
		return cty.NilVal, err
	}
	scope, err := p.optionalAtlasDataSourceString(block, "scope")
	if err != nil {
		return cty.NilVal, err
	}
	token, err := cloudtoken.AzureDBToken(p.runContext, cloudtoken.AzureDBOptions{
		TenantID: tenantID,
		Scope:    scope,
	})
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "minting token", err)
	}
	p.recordSensitiveValue(token)
	return cty.StringVal(token), nil
}

// validateAzureDBTokenShape checks the block's syntax without minting: both
// attributes are optional, and any other name is refused rather than ignored,
// so a misspelled `tenant` cannot sign in to the wrong tenant unnoticed.
func validateAzureDBTokenShape(block *hclsyntax.Block) error {
	return validateRequiredAtlasDataSourceAttrs(block, nil, "tenant_id", "scope")
}

// azureDBTokenRefusal is the pinned community binary's refusal of the data
// source, reproduced where the strict policy asks for it. Measured on v1.4.0:
// `schema inspect` answers it for a project that declares the block, whether
// or not a selected env references it.
func azureDBTokenRefusal() error {
	return fmt.Errorf("missing data source handler for %q", "azure_db_token")
}

// remoteDirectoryDataSource registers the migration directory an `atlas://`
// reference names.
//
// The vendor spelling names a repository and a pointer with no registry host in
// it, because it assumes one hosted account. Ptah has none: the reference is
// resolved through [atlasregistry] against the storage the selected env's
// `migration.repo` block declares, or against PTAH_ATLAS_REGISTRY, and a run
// with neither is refused rather than sent anywhere (stokaro/ptah#1210).
//
// The directory is registered the way a rendered template directory is, so
// everything downstream reads it through the same in-memory route. That is what
// the consumer accepts: the Atlas-compatible --dir takes a local or an
// in-memory directory, not an oci:// reference, so handing the reference on
// would only move the refusal.
//
// The reference is checked here, and resolved and pulled when the directory is
// first read. Data sources are evaluated before the env that reads them, so the
// repo block that decides where the directory lives is not known yet; see
// [bindRemoteDirectories]. Deferring the pull is also what migration.dir does,
// for the reason given at [atlasParser.migrationDirValue].
func (p atlasParser) remoteDirectoryDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if err := validateRequiredAtlasDataSourceAttrs(
		block, []string{"name"}, "name", "tag", "version",
	); err != nil {
		return cty.NilVal, err
	}
	reference, err := p.remoteArtifactReference(block)
	if err != nil {
		return cty.NilVal, err
	}
	memURL := memDirectoryURL("/remote_dir", block.Labels[1])
	p.migrationDirectories[memURL] = MigrationDirectorySource{
		// The reference is carried for display, and ReadOnly is what keeps it
		// out of a writer: it is not a local path, and joining it to the
		// project root would create a directory named after it.
		Path:      reference,
		ReadOnly:  true,
		reference: reference,
	}
	return cty.ObjectVal(map[string]cty.Value{
		"url": cty.StringVal(memURL),
	}), nil
}

// bindRemoteDirectories gives each `data "remote_dir"` directory of one env
// instance the filesystem that reads it from the storage the instance's
// `migration.repo` block declares. Each instance binds its own, so two
// instances with different repo blocks read from different stores.
func (p atlasParser) bindRemoteDirectories(directories map[string]MigrationDirectorySource, storage atlasregistry.Storage) {
	for address, source := range directories {
		if source.reference == "" {
			continue
		}
		source.FileSystem = remotemigrationdir.Open(p.runContext, source.reference, storage)
		directories[address] = source
	}
}

// registerRemoteMigrationDir registers a migration directory that lives in a
// registry, and returns the in-memory URL the rest of the tree addresses it by.
//
// The filesystem is opened through internal/remotemigrationdir, which the
// `--dir` flag uses too: one pull path, one answer to when the fetch happens.
// Nothing is fetched here -- see that package for why a project file read by
// every verb must not contact a registry while it is parsed.
//
// ReadOnly is what keeps it out of a writer: there is no local directory behind
// it, and joining a registry reference to the project root would create a
// directory named after the reference and report success while the registry
// stayed unchanged.
func (p atlasParser) registerRemoteMigrationDir(reference string, storage atlasregistry.Storage) string {
	memURL := memDirectoryURL("/migration_dir", reference)
	p.migrationDirectories[memURL] = MigrationDirectorySource{
		FileSystem: remotemigrationdir.Open(p.runContext, reference, storage),
		// The reference the PROJECT wrote, not the one it resolves to: nothing
		// has resolved yet, and a message naming `oci://` for a project that
		// says `atlas://` sends the reader to the wrong line.
		Path:     reference,
		ReadOnly: true,
	}
	return memURL
}

// RemoteSchemaMarkerScheme prefixes the value `data "remote_schema"` mints.
//
// It is a Ptah-internal marker rather than a runnable location, and this
// package is its only author. The scheme is reserved in the desired-state
// classifier, so a hand-written URL cannot impersonate a declared data source.
//
// It lives here rather than beside the classifier because the classifier
// already imports this package; the reverse would be an import cycle, and a
// second copy of the string is how two layers stop agreeing on what a marker
// looks like.
const RemoteSchemaMarkerScheme = "ptah-remote-schema"

// remoteSchemaDataSource resolves `data "remote_schema"` to the internal marker
// naming the artifact that holds the desired state.
//
// It returns a MARKER rather than a pulled schema, for two reasons. A project
// file is read by every verb, so fetching an artifact the run never uses would
// make an unrelated command fail whenever the registry is unreachable. And the
// marker keeps the capability off the flag surface: `--to oci://...` goes on
// being refused, because the pinned community binary answers that spelling with
// `unknown driver "oci"` at exit 1 (stokaro/ptah#1210).
//
// The mapping from name, tag and version is the one remote_dir uses, so a
// project addressing a migration directory and a schema in the same namespace
// cannot have the two disagree about what `version` means.
func (p atlasParser) remoteSchemaDataSource(block *hclsyntax.Block) (cty.Value, error) {
	// The block's shape is checked by the data-source shape validator, which
	// runs for a declaration whether or not anything references it.
	reference, err := p.remoteArtifactReference(block)
	if err != nil {
		return cty.NilVal, err
	}
	// The marker carries the atlas:// reference, not a location: the reader
	// resolves it against the selected env's `schema.repo` block, which is
	// parsed after this data source is evaluated.
	return cty.ObjectVal(map[string]cty.Value{
		"url": cty.StringVal(RemoteSchemaMarkerScheme + "://" + reference),
	}), nil
}

// remoteArtifactReference spells the block's name, tag and version as the
// `atlas://` reference they stand for, and checks it.
//
// The resolver owns the mapping from that reference to a location, so the
// two data sources and migration.dir cannot disagree about what `version`
// means. Only the reference's own mistakes are refused here; where it is read
// from depends on a repo block parsed later.
func (p atlasParser) remoteArtifactReference(block *hclsyntax.Block) (string, error) {
	name, err := p.requiredDataSourceString(block, "name")
	if err != nil {
		return "", err
	}
	query := url.Values{}
	for _, attr := range []string{"tag", "version"} {
		value, attrErr := p.optionalAtlasDataSourceString(block, attr)
		if attrErr != nil {
			return "", attrErr
		}
		if strings.TrimSpace(value) != "" {
			query.Set(attr, value)
		}
	}
	raw := atlasregistry.Scheme + name
	if encoded := query.Encode(); encoded != "" {
		raw += "?" + encoded
	}
	if err := atlasregistry.Validate(raw); err != nil {
		return "", p.dataSourceError(block, "checking the reference", err)
	}
	return raw, nil
}

func (p atlasParser) programTimeout(attr *hclsyntax.Attribute) (time.Duration, error) {
	raw, err := p.stringAttr("timeout", attr)
	if err != nil {
		return 0, err
	}
	duration, err := loaderlimit.Parse("timeout", raw)
	if err != nil {
		return 0, p.invalidValue("timeout", attr, err)
	}
	return duration, nil
}

func (p atlasParser) lakebaseTokenDataSource(block *hclsyntax.Block) (cty.Value, error) {
	if err := validateAtlasDataSourceShape(block); err != nil {
		return cty.NilVal, err
	}
	endpoint, err := p.requiredDataSourceString(block, "endpoint")
	if err != nil {
		return cty.NilVal, err
	}
	profile, err := p.optionalAtlasDataSourceString(block, "profile")
	if err != nil {
		return cty.NilVal, err
	}
	token, err := cloudtoken.LakebaseToken(p.runContext, endpoint, profile)
	if err != nil {
		return cty.NilVal, p.dataSourceError(block, "minting token", err)
	}
	p.recordSensitiveValue(token)
	return cty.StringVal(token), nil
}

func validateHCLSchemaShape(block *hclsyntax.Block) error {
	if err := validateAtlasDataSourceBody(block, "path", "paths", "vars"); err != nil {
		return err
	}
	_, hasPath := block.Body.Attributes["path"]
	pathsAttr, hasPaths := block.Body.Attributes["paths"]
	switch {
	case hasPath && hasPaths:
		return unsupportedAttr("paths", pathsAttr)
	case !hasPath && !hasPaths:
		return fmt.Errorf(
			"atlas.hcl data.hcl_schema %q requires path or paths at %s:%d",
			block.Labels[1],
			block.TypeRange.Filename,
			block.TypeRange.Start.Line,
		)
	}
	return nil
}
