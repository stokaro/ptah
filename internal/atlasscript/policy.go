package atlasscript

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
)

type interval struct{ from, to, step int }
type stage struct{ size, iterations int }
type loopPolicy struct {
	every, timeout time.Duration
	limit          int
	ramp           []stage
}

func parseRange(block *hclsyntax.Block) (*Iterator, error) {
	if err := validateNoBlocks(block.Body); err != nil {
		return nil, err
	}
	attrs := block.Body.Attributes
	if attrs["from"] == nil || attrs["to"] == nil {
		return nil, fmt.Errorf("range requires from and to")
	}
	r := interval{step: 1}
	var err error
	if r.from, err = intAttr(attrs["from"]); err != nil {
		return nil, err
	}
	if r.to, err = intAttr(attrs["to"]); err != nil {
		return nil, err
	}
	if attrs["step"] != nil {
		if r.step, err = intAttr(attrs["step"]); err != nil {
			return nil, err
		}
	}
	if r.step == 0 || r.to <= r.from {
		return nil, fmt.Errorf("range requires from < to and a positive step")
	}
	return &Iterator{interval: &r, Range: block.DefRange()}, nil
}

func duration(block *hclsyntax.Block, name string) (time.Duration, error) {
	if block.Body.Attributes[name] == nil {
		return 0, nil
	}
	text, err := stringAttr(block, name)
	if err != nil {
		return 0, err
	}
	d, err := time.ParseDuration(text)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s requires a positive duration", name)
	}
	return d, nil
}

func (s *Script) readPolicy(block *hclsyntax.Block) error {
	for _, child := range block.Body.Blocks {
		if child.Type != "policy" {
			continue
		}
		if s.Kind != KindLoop {
			return fmt.Errorf("policy belongs in a loop")
		}
		for _, setting := range child.Body.Blocks {
			if err := s.schedule.read(setting); err != nil {
				return err
			}
		}
	}
	if s.Iterator != nil && (strings.Contains(s.Iterator.InitSQL, rampMarker) || strings.Contains(s.Iterator.NextSQL, rampMarker)) && len(s.schedule.ramp) == 0 {
		return fmt.Errorf("ramp.size requires a ramp policy")
	}
	return nil
}

func (p *loopPolicy) read(block *hclsyntax.Block) error {
	var err error
	if block.Type == "schedule" {
		if p.every, err = duration(block, "every"); err != nil {
			return err
		}
		if p.timeout, err = duration(block, "timeout"); err != nil {
			return err
		}
		if attr := block.Body.Attributes["limit"]; attr != nil {
			if p.limit, err = intAttr(attr); err != nil || p.limit < 1 {
				return fmt.Errorf("schedule limit must be positive")
			}
		}
		return nil
	}
	for i, child := range block.Body.Blocks {
		var item stage
		attrs := child.Body.Attributes
		if attrs["size"] == nil {
			return fmt.Errorf("a ramp stage needs a size")
		}
		if item.size, err = intAttr(attrs["size"]); err != nil || item.size < 1 {
			return fmt.Errorf("a ramp size must be positive")
		}
		if attr := attrs["iterations"]; attr != nil {
			if item.iterations, err = intAttr(attr); err != nil || item.iterations < 1 {
				return fmt.Errorf("ramp iterations must be positive")
			}
		} else if i != len(block.Body.Blocks)-1 {
			return fmt.Errorf("each nonfinal ramp stage needs iterations")
		}
		p.ramp = append(p.ramp, item)
	}
	if len(p.ramp) == 0 {
		return fmt.Errorf("ramp requires at least one stage")
	}
	return nil
}

func (s Script) boundedLoop(block *hclsyntax.Block) bool {
	if s.schedule.limit != 0 || s.schedule.timeout != 0 {
		return true
	}
	for _, child := range block.Body.Blocks {
		if child.Type == "do" {
			for _, step := range child.Body.Blocks {
				if step.Type == "break" {
					return true
				}
			}
		}
	}
	return false
}

// A ramp exposes only its positive integer size to iterator SQL.
// All data values still travel through driver parameters.
const rampMarker = "__ptah_ramp_size__"

func iteratorSQL(block *hclsyntax.Block) (string, error) {
	attr := block.Body.Attributes["sql"]
	if attr == nil {
		return "", nil
	}
	if len(attr.Expr.Variables()) == 0 {
		text, err := stringAttr(block, "sql")
		if strings.Contains(text, rampMarker) {
			return "", fmt.Errorf("reserved ramp marker in SQL")
		}
		return text, err
	}
	eval := &hcl.EvalContext{Variables: map[string]cty.Value{
		"ramp": cty.ObjectVal(map[string]cty.Value{"size": cty.StringVal(rampMarker)}),
	}}
	value, diags := attr.Expr.Value(eval)
	if diags.HasErrors() || value.Type() != cty.String || value.IsNull() || !strings.Contains(value.AsString(), rampMarker) {
		return "", fmt.Errorf("iterator sql accepts only a ramp.size interpolation")
	}
	return value.AsString(), nil
}

func (p loopPolicy) expand(query string, index int) string {
	for i, item := range p.ramp {
		if i == len(p.ramp)-1 || index < item.iterations {
			return strings.ReplaceAll(query, rampMarker, strconv.Itoa(item.size))
		}
		index -= item.iterations
	}
	return query
}

func rangeValue(from, to int) cty.Value {
	return cty.ObjectVal(map[string]cty.Value{"range": cty.ObjectVal(map[string]cty.Value{"from": cty.NumberIntVal(int64(from)), "to": cty.NumberIntVal(int64(to))})})
}

func (s Script) batch(ctx context.Context, db Transactor, opts RunOptions, driver Driver, cursor cty.Value, index int) (batch, error) {
	r := s.Iterator.interval
	if r == nil && !s.Iterator.implicit {
		return readBatch(ctx, db, s, opts, driver, cursor, index)
	}
	eval := attachBindings(constantContext(), s.bindings)
	eval.Variables["self"] = cty.ObjectVal(map[string]cty.Value{"index": cty.NumberIntVal(int64(index))})
	if r != nil {
		if index > (r.to-r.from-1)/r.step {
			return batch{}, nil
		}
		start := r.from + index*r.step
		eval.Variables["iterator"] = rangeValue(start, start+min(r.to-start, r.step))
	}
	if opts.MaxBatches > 0 && index >= opts.MaxBatches {
		return batch{}, fmt.Errorf("loop %q reached the limit of %d batches", s.Name, opts.MaxBatches)
	}
	return batch{rows: 1, evaluation: eval}, nil
}

func (p loopPolicy) wait(ctx context.Context, index int) error {
	if index == 0 || p.every == 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(p.every)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s Script) checkPost(ctx context.Context, db Transactor, opts RunOptions, now func() time.Time) error {
	if len(s.post) == 0 {
		return nil
	}
	q, ok := db.(Querier)
	if !ok {
		return fmt.Errorf("post-loop assertions need a query connection")
	}
	eval := attachBindings(constantContext(), s.bindings)
	for _, step := range s.post {
		if step.Kind == StepCheck {
			if err := runCheck(ctx, q, step, opts, now, eval); err != nil {
				return err
			}
		} else if err := runCondition(ctx, q, step, opts, eval); err != nil {
			return err
		}
	}
	return nil
}
