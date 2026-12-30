package atlasscript

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/connector"
	"ptah.run/internal/datamask"
)

type comparison struct {
	exact string
	match *regexp.Regexp
}

func validateNoBlocks(body *hclsyntax.Body) error {
	if len(body.Blocks) != 0 {
		return fmt.Errorf("%s: unexpected nested block", body.Blocks[0].TypeRange)
	}
	return nil
}

func enumAttr(block *hclsyntax.Block, name string) (string, error) {
	if attr := block.Body.Attributes[name]; attr != nil {
		if key := hcl.ExprAsKeyword(attr.Expr); key != "" {
			return key, nil
		}
	}
	return stringAttr(block, name)
}

func (s *Step) readOptions(block *hclsyntax.Block) error {
	format, err := enumAttr(block, "format")
	if err != nil {
		return err
	}
	switch format {
	case "", "CSV", "TABLE":
		s.format = format
	default:
		return &ParseError{Range: block.TypeRange, Message: fmt.Sprintf("unknown format %q", format)}
	}
	switch s.Kind {
	case StepCheck:
		attrs := block.Body.Attributes
		if (attrs["match"] == nil) == (attrs["output"] == nil) {
			return fmt.Errorf("check %q needs exactly one of output or match", s.Name)
		}
		if s.format == "" {
			s.format = "CSV"
		}
		s.compare = &comparison{}
		if attrs["output"] != nil {
			s.compare.exact, err = stringAttr(block, "output")
			return err
		}
		pattern, err := stringAttr(block, "match")
		if err != nil {
			return err
		}
		s.compare.match, err = regexp.Compile(pattern)
		return err
	case StepAssert:
		return s.readMessage(block, "error_message")
	case StepContinue, StepBreak:
		return s.readMessage(block, "message")
	case StepQuery:
		for _, child := range block.Body.Blocks {
			if child.Type != "rows" {
				continue
			}
			if s.Name == "" || format != "" || len(block.Body.Blocks) != 1 || block.Body.Attributes["use"] != nil || len(child.Body.Attributes) == 0 {
				return &ParseError{Range: block.TypeRange, Message: "a query with rows needs a name, columns and no mask or format"}
			}
			s.rows, err = parseColumns(child)
			return err
		}
	}
	return nil
}

func (s *Step) readMessage(block *hclsyntax.Block, name string) error {
	attr := block.Body.Attributes[name]
	if attr == nil {
		return nil
	}
	if len(attr.Expr.Variables()) > 0 {
		s.messageExpr = attr.Expr
		return nil
	}
	text, err := stringAttr(block, name)
	s.Message = text
	return err
}

func (s Step) message(eval *hcl.EvalContext) (string, error) {
	if s.messageExpr == nil {
		return s.Message, nil
	}
	value, diags := s.messageExpr.Value(eval)
	if diags.HasErrors() {
		return "", fmt.Errorf("evaluate message: %s", diagnosticText(diags))
	}
	value, marks := value.UnmarkDeep()
	if err := changedByExpression(marks); err != nil {
		return "", err
	}
	if value.IsNull() || !value.IsKnown() || value.Type() != cty.String {
		return "", fmt.Errorf("message must evaluate to a string")
	}
	return value.AsString(), nil
}

func (s *Script) finalizeSteps(block *hclsyntax.Block, masks map[string]datamask.Mask) error {
	defaults, err := parseStepMasks(block, masks)
	if err != nil {
		return err
	}
	if err := defaults.Compile(); err != nil {
		return err
	}
	for i, step := range s.Steps {
		if step.Kind == StepContinue && s.Kind != KindLoop {
			return fmt.Errorf("continue belongs inside a loop")
		}
		if step.Kind == StepQuery && len(step.rows) == 0 {
			s.Steps[i].Masks = append(s.Steps[i].Masks, defaults...)
		}
	}
	if s.Kind != KindLoop {
		return nil
	}
	for _, child := range block.Body.Blocks {
		if child.Type != "assert" && child.Type != "check" {
			continue
		}
		step, err := parseStep(child, masks, scopeConstant, pageShape{bindings: s.bindings})
		if err != nil {
			return err
		}
		s.post = append(s.post, step)
	}
	return nil
}

func attachBindings(eval *hcl.EvalContext, bindings map[string]cty.Value) *hcl.EvalContext {
	if eval.Variables == nil {
		eval.Variables = make(map[string]cty.Value)
	}
	maps.Copy(eval.Variables, bindings)
	return eval
}

func declareQuery(vars map[string]cty.Value, step Step) error {
	return storeRows(vars, step, cty.UnknownVal(cty.List(unknownRow(step.rows).Type())))
}

func storeRows(vars map[string]cty.Value, step Step, rows cty.Value) error {
	values := make(map[string]cty.Value)
	if queries, ok := vars["query"]; ok {
		values = queries.AsValueMap()
		if _, duplicate := values[step.Name]; duplicate {
			return fmt.Errorf("duplicate bound query %q", step.Name)
		}
	}
	values[step.Name] = cty.ObjectVal(map[string]cty.Value{"rows": rows})
	vars["query"] = cty.ObjectVal(values)
	return nil
}

func bindQuery(ctx context.Context, db Querier, step Step, opts RunOptions, eval *hcl.EvalContext) (Result, error) {
	args, err := bindArgs(step.Args, eval)
	if err != nil {
		return Result{}, err
	}
	page, err := queryPage(ctx, db, step.SQL, args)
	if err != nil {
		return Result{}, fmt.Errorf("query %q: %w", step.Name, err)
	}
	driver := opts.Driver
	if driver == nil {
		driver = connector.Base{}
	}
	values := make([]cty.Value, 0, len(page.Rows))
	for _, row := range page.Rows {
		value, err := rowValue(step.rows, page, row, driver)
		if err != nil {
			return Result{}, fmt.Errorf("query %q: %w", step.Name, err)
		}
		values = append(values, value)
	}
	rows := cty.ListValEmpty(unknownRow(step.rows).Type())
	if len(values) > 0 {
		rows = cty.ListVal(values)
	}
	return Result{}, storeRows(eval.Variables, step, rows)
}

func runCheck(ctx context.Context, db Querier, step Step, opts RunOptions, now func() time.Time, eval *hcl.EvalContext) (resultErr error) {
	defer func() { opts.Trace.verdict(step, resultErr) }()
	var output bytes.Buffer
	opts.Out = &output
	if _, err := runQueryStep(ctx, db, step, opts, now, eval); err != nil {
		return err
	}
	got := strings.TrimSuffix(output.String(), "\n")
	matches := got == step.compare.exact
	if step.compare.match != nil {
		matches = step.compare.match.MatchString(got)
	}
	if !matches {
		return fmt.Errorf("check %q: query output does not match", step.Name)
	}
	return nil
}

func writeResult(out io.Writer, result Result, format string) error {
	if out == nil {
		return nil
	}
	switch format {
	case "TABLE":
		writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
		for _, row := range append([][]string{result.Columns}, result.Rows...) {
			if _, err := fmt.Fprintln(writer, strings.Join(row, "\t")); err != nil {
				return err
			}
		}
		return writer.Flush()
	case "CSV":
		result.Columns = nil
	}
	return writeCSV(out, result)
}

func shouldStop(ctx context.Context, db Querier, step Step, opts RunOptions, eval *hcl.EvalContext) (bool, error) {
	if step.condition != nil {
		value, diags := step.condition.Value(eval)
		if diags.HasErrors() || !value.IsKnown() || value.IsNull() || value.Type() != cty.Bool {
			return false, fmt.Errorf("%s %q needs a boolean condition", step.Kind, step.Name)
		}
		value, _ = value.Unmark()
		return value.True(), nil
	}
	err := runCondition(ctx, db, step, opts, eval)
	if errors.Is(err, ErrConditionFalse) {
		return false, nil
	}
	return err == nil, err
}
