package dbtest

import (
	"context"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"

	"ptah.run/core/platform"
	"ptah.run/internal/atlasscript"
	"ptah.run/internal/builtinconnectors"
	"ptah.run/internal/fileurl"
)

// ScriptStep runs one script on the case connection. Output compares the
// complete product except its final newline. Match and Error are regular
// expressions. Error requires a runtime failure, never a missing input.
type ScriptStep struct {
	Kind   string            `yaml:"kind"`
	File   string            `yaml:"file"`
	Run    string            `yaml:"run"`
	Vars   map[string]string `yaml:"vars"`
	Output *string           `yaml:"output"`
	Match  *string           `yaml:"match"`
	Error  *string           `yaml:"error"`
}

func (s *ScriptStep) validate() error {
	switch atlasscript.Kind(s.Kind) {
	case atlasscript.KindQuery, atlasscript.KindExec, atlasscript.KindLoop:
	default:
		return fmt.Errorf("script kind %q must be query, exec or loop", s.Kind)
	}
	if s.File == "" {
		return fmt.Errorf("script needs a file")
	}
	if s.Output != nil && s.Match != nil || s.Error != nil && (s.Output != nil || s.Match != nil) {
		return fmt.Errorf("script accepts only one of output, match or error")
	}
	for _, pattern := range []*string{&s.Run, s.Match, s.Error} {
		if pattern != nil {
			if _, err := regexp.Compile(*pattern); err != nil {
				return fmt.Errorf("script pattern: %w", err)
			}
		}
	}
	return nil
}

func atlasScriptStep(block *hclsyntax.Block, scope atlasScope) (Step, error) {
	if len(block.Labels) != 1 {
		return Step{}, fmt.Errorf("%s: script requires one label", block.TypeRange)
	}
	if err := atlasRejectUnknownAttrs(block, scope.filename, "file", "run", "vars", "output", "match", "error"); err != nil {
		return Step{}, err
	}
	s := &ScriptStep{Kind: block.Labels[0]}
	var err error
	if s.File, err = atlasRequiredString(block, "file", scope); err != nil {
		return Step{}, err
	}
	if s.Run, _, err = atlasOptionalString(block, "run", scope); err != nil {
		return Step{}, err
	}
	for key, dst := range map[string]**string{"match": &s.Match, "output": &s.Output, "error": &s.Error} {
		value, set, err := atlasOptionalString(block, key, scope)
		if err != nil {
			return Step{}, err
		}
		if set {
			*dst = &value
		}
	}
	if attr := block.Body.Attributes["vars"]; attr != nil {
		value, diags := attr.Expr.Value(scope.ctx)
		if diags.HasErrors() || value.IsNull() || (!value.Type().IsMapType() && !value.Type().IsObjectType()) {
			return Step{}, fmt.Errorf("script vars must be an object at %s", attr.NameRange)
		}
		s.Vars = make(map[string]string)
		for key, member := range value.AsValueMap() {
			text, err := convert.Convert(member, cty.String)
			if err != nil || text.IsNull() {
				return Step{}, fmt.Errorf("script variable %q must be a scalar at %s", key, attr.NameRange)
			}
			s.Vars[key] = text.AsString()
		}
	}
	return Step{Name: "script " + s.Run, Script: s}, s.validate()
}

func (r *runner) runScript(ctx context.Context, s *ScriptStep) (bool, string) {
	vars := make(map[string]cty.Value)
	for name, text := range s.Vars {
		vars[name] = cty.StringVal(text)
	}
	script, err := atlasscript.Load([]string{s.File}, atlasscript.Kind(s.Kind), s.Run, vars)
	if err != nil {
		return false, err.Error()
	}
	operator, err := r.statements(ctx)
	if err != nil {
		return false, err.Error()
	}
	var output strings.Builder
	dialect := r.conn.Info().Dialect
	descriptor, _ := platform.Lookup(dialect)
	opts := atlasscript.RunOptions{Out: &output, Dialect: dialect, ServerVersion: r.conn.Info().Version, RowCountsUnreported: descriptor.Scripts.RowCountsUnmeasured}
	if service, ok := builtinconnectors.Registry().Lookup(dialect); ok {
		opts.Driver = service
	}
	switch script.Kind {
	case atlasscript.KindQuery:
		_, err = atlasscript.RunQuery(ctx, operator, script, opts)
	case atlasscript.KindExec:
		_, err = atlasscript.RunExec(ctx, operator, script, opts)
	case atlasscript.KindLoop:
		_, err = atlasscript.RunLoop(ctx, operator, script, opts)
	}
	if s.Error != nil {
		if err == nil {
			return false, "script succeeded but an error was expected"
		}
		if ok, _ := regexp.MatchString(*s.Error, err.Error()); ok {
			return true, "script error matched"
		}
		return false, fmt.Sprintf("unexpected script error: %v", err)
	}
	if err != nil {
		return false, err.Error()
	}
	got := strings.TrimSuffix(output.String(), "\n")
	if s.Match != nil {
		if ok, _ := regexp.MatchString(*s.Match, got); !ok {
			return false, "script output does not match pattern"
		}
	}
	if s.Output != nil && got != strings.TrimSuffix(*s.Output, "\n") {
		return false, "script output differs"
	}
	return true, "script passed"
}

func (s *ScriptStep) resolveFile(base string) {
	if strings.Contains(s.File, "://") && !fileurl.Is(s.File) {
		return
	}
	path := fileurl.Trim(s.File)
	if path != "" && !filepath.IsAbs(path) {
		s.File = filepath.Join(base, path)
	}
}
