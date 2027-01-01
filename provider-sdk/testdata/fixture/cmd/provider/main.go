// Package main runs the independent provider fixture.
package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"time"

	"example.com/ptah-fixture-provider/backend"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
	"ptah.run/provider-sdk/runtime"
)

func main() {
	if path := os.Getenv("PTAH_FIXTURE_PID_FILE"); path != "" {
		if err := os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil { // #nosec G703 -- the host explicitly selects this fixture PID file in its private test directory
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	// A delay before the handshake stands for a provider the host gives up on.
	if delay, err := time.ParseDuration(os.Getenv("PTAH_FIXTURE_STARTUP_DELAY")); err == nil {
		time.Sleep(delay)
	}
	owner := &backend.Provider{}
	description := backend.Description()
	description.SemanticIdentity = "fixture-schema-locks-1"
	description.Features = append(description.Features, provider.LocksFeature)
	description.Engines[0].Features = append(description.Engines[0].Features, provider.LocksFeature)
	err := runtime.Serve(runtime.Server{Description: description, Locks: owner, Sessions: owner, Inspector: owner, Renderer: crashingRenderer{owner},
		Executor: crashingExecutor{owner}, SQLAnalyzer: owner, ValueNormalizer: owner, SourceDecoder: owner, ValueConverter: owner})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// crashingRenderer ends the process where the fixture refuses a rendering,
// when FIXTURE_CRASH_ON_REFUSAL is "render", as a nil pointer on an unusual
// change does. crashingExecutor does the same for a batch the database
// refuses, when it is "execute".
type crashingRenderer struct{ *backend.Provider }

func (c crashingRenderer) Render(ctx context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	result, err := c.Provider.Render(ctx, request)
	if err != nil && os.Getenv("FIXTURE_CRASH_ON_REFUSAL") == "render" {
		panic(err)
	}
	return result, err
}

type crashingExecutor struct{ *backend.Provider }

func (c crashingExecutor) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	result, err := c.Provider.Execute(ctx, request)
	if err == nil && result.GetOutcome() != protocol.Execution_APPLIED && os.Getenv("FIXTURE_CRASH_ON_REFUSAL") == "execute" {
		panic("the fixture ends where the database refuses a batch")
	}
	return result, err
}
