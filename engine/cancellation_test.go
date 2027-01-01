package engine_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/lintext"
	"ptah.run/core/routineext"
	"ptah.run/core/schemaext"
	"ptah.run/engine"
)

// cancelingService answers each lint and routine request completely, and
// cancels the caller's context before it does.
type cancelingService struct {
	cancel context.CancelFunc
	checks lintext.Checks
}

func (s cancelingService) SplitStatements(ctx context.Context, request lintext.SplitRequest) (lintext.SplitResult, error) {
	s.cancel()
	var asked []string
	return upperSplitter{asked: &asked}.SplitStatements(ctx, request)
}

func (s cancelingService) CheckMigrations(_ context.Context, request lintext.CheckRequest) (lintext.CheckResult, error) {
	defer s.cancel()
	return s.checks.CheckMigrations(context.Background(), request)
}

func (s cancelingService) AnnotateStatements(ctx context.Context, request lintext.AnnotateRequest) (lintext.AnnotateResult, error) {
	s.cancel()
	return (&wordAnnotator{decline: "topic", calls: new(0)}).AnnotateStatements(ctx, request)
}

func (s cancelingService) ReadBodies(ctx context.Context, request routineext.ReadRequest) (routineext.ReadResult, error) {
	s.cancel()
	var asked []routineext.ReadRequest
	return echoReader{kind: routineext.StatementSQL, asked: &asked}.ReadBodies(ctx, request)
}

// lateContext is canceled at its second question: a call that checks the
// context when it starts goes on, and finds the cancellation later.
type lateContext struct {
	context.Context
	asked *int
}

func (c lateContext) Err() error {
	*c.asked++
	if *c.asked > 1 {
		return context.Canceled
	}
	return nil
}

// TestRuntime_CancellationWhileAServiceAnswers returns the context's error and
// no result when the context is canceled while the service works, although the
// service answered completely: a caller must not read a canceled run as
// finished.
func TestRuntime_CancellationWhileAServiceAnswers(t *testing.T) {
	for _, test := range []struct {
		name string
		call func(ctx context.Context, runtime *engine.Runtime) (any, error)
		want any
	}{
		{name: "SplitStatements", want: lintext.SplitResult{}, call: func(ctx context.Context, runtime *engine.Runtime) (any, error) {
			return runtime.SplitStatements(ctx, lintext.SplitRequest{Target: "alpha", Sources: []lintext.Source{{Name: "1.up.sql", SQL: "drop x"}}})
		}},
		{name: "CheckMigrations", want: lintext.CheckResult{}, call: func(ctx context.Context, runtime *engine.Runtime) (any, error) {
			return runtime.CheckMigrations(ctx, twoFiles("design/xy101"))
		}},
		{name: "AnnotateStatements", want: lintext.AnnotateResult{}, call: func(ctx context.Context, runtime *engine.Runtime) (any, error) {
			return runtime.AnnotateStatements(ctx, annotateRequest())
		}},
		{name: "ReadRoutineBodies", want: routineext.ReadResult{}, call: func(ctx context.Context, runtime *engine.Runtime) (any, error) {
			return runtime.ReadRoutineBodies(ctx, routineext.ReadRequest{Target: "alpha", Bodies: []routineext.Body{{SQL: "x"}}})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			service := cancelingService{cancel: cancel, checks: lintext.Checks{wordCheck("design/xy101", "X", "alpha")}}
			runtime := must.Must(engine.New(engine.Provider{ID: "example.org/one",
				Targets: []engine.Target{{Name: "alpha", Splitter: service, Annotator: service, RoutineBodies: service}},
				Lint:    []engine.Lint{{Rules: service.checks.Rules(), Service: service}},
			}))

			result, err := test.call(ctx, runtime)

			c.Assert(err, qt.ErrorIs, context.Canceled)
			c.Assert(result, qt.DeepEquals, test.want)
		})
	}
}

// TestNormalizeObjects_CancellationWithoutAnOwner discards the declaration
// too where no service has to answer: the caller's context decides, and not
// whether an owner normalizes the target's kinds.
func TestNormalizeObjects_CancellationWithoutAnOwner(t *testing.T) {
	c := qt.New(t)
	provider := conversionProvider(nil)
	provider.Conversions = nil
	runtime := mustRuntime(c, provider)

	result, err := runtime.NormalizeObjects(lateContext{Context: t.Context(), asked: new(0)}, normalizationRequest(c))

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(result, qt.DeepEquals, schemaext.NormalizationResult{})
}
