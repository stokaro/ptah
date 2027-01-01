package conformance

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// units returns what a step runs: the units Render returns for its request,
// or its units as they are.
func (r *run) units(ctx context.Context, c *conn, session *protocol.Session, step Step) ([]*protocol.Unit, error) {
	if step.Render == nil {
		return cloneUnits(step.Units), nil
	}
	request := proto.CloneOf(step.Render)
	if request.GetEngine() == "" {
		request.Engine = r.engine
	}
	if request.Capabilities == nil {
		request.Capabilities = maps.Clone(session.GetCapabilities())
	}
	if err := provider.ValidateRenderRequest(c.description, request); err != nil {
		return nil, fmt.Errorf("the render request is not one the SDK's client sends: %w", err)
	}
	rendered, err := invoke(ctx, r, c, "Render", c.client.Render, request)
	if err != nil {
		return nil, callFailed("Render refused", err)
	}
	if err := provider.ValidateRenderedBatchReply(c.description, request, rendered); err != nil {
		return nil, fmt.Errorf("the rendered batch fails the SDK's validator: %w", err)
	}
	return rendered.GetUnits(), nil
}

// execute runs units on a session and checks the result as the SDK's client
// does. It returns the result whatever its outcome, and an error that says
// why the outcome is not a confirmed application of every unit.
func (r *run) execute(ctx context.Context, c *conn, session *protocol.Session, requestID string, units []*protocol.Unit) (*protocol.Execution, error) {
	request := r.executeRequest(c, session.GetId(), requestID, units)
	if err := provider.ValidateExecuteRequest(c.description, request); err != nil {
		return nil, fmt.Errorf("the execution request is not one the SDK's client sends: %w", err)
	}
	result, err := invoke(ctx, r, c, "Execute", c.client.Execute, request)
	if err != nil {
		return nil, callFailed("Execute refused", err)
	}
	r.observeResultReason(c, "Execute", result.GetDiagnostic())
	r.observeText("the message of an execution result", result.GetMessage())
	if err := provider.ValidateExecutionAbort(c.description, request, result); err != nil {
		return nil, fmt.Errorf("the execution result fails the SDK's validator: %w", err)
	}
	return result, provider.CheckExecuted(request, result)
}

func (r *run) liveChanges(ctx context.Context) {
	if len(r.config.Live.Changes) == 0 {
		r.add(checkChanges, NotApplicable, "the configuration has no change to apply")
		return
	}
	for _, change := range r.config.Live.Changes {
		if ctx.Err() != nil {
			return
		}
		r.result(checkChanges+"."+change.Name, r.applyChange(ctx, change))
	}
}

// applyChange applies a change and reverts it on one session, reading the
// database before, between and after.
func (r *run) applyChange(ctx context.Context, change Change) []string {
	c := r.all
	session, err := r.openSession(ctx, c, r.config.Live.Address)
	if err != nil {
		return []string{err.Error()}
	}
	failures := r.executeChange(ctx, c, session, change, nil)
	return r.closeChangeSession(ctx, c, session, failures)
}

func (r *run) closeChangeSession(ctx context.Context, c *conn, session *protocol.Session, failures []string) []string {
	if err := r.closeSession(ctx, c, session.GetId()); err != nil {
		return append(failures, r.cleanupFailure("session", "Close refused: "+errorText(err)))
	}
	return failures
}

func (r *run) cleanupFailure(name, detail string) string {
	message := "could not confirm cleanup of " + name + ": " + detail
	r.cleanupFailures = append(r.cleanupFailures, message)
	return message
}

// executeChange runs the same change alone or as the prefix of a batch
// ending with a refused unit. Either can commit before cancellation.
func (r *run) executeChange(ctx context.Context, c *conn, session *protocol.Session, change Change, refused *protocol.Unit) []string {
	before, err := r.inspect(ctx, c, session)
	if err != nil {
		return []string{"before the change: " + err.Error()}
	}
	units, err := r.units(ctx, c, session, change.Apply)
	if err != nil {
		return []string{"apply: " + err.Error()}
	}
	if ctx.Err() != nil {
		return nil
	}
	applyID, revertID := "ptah-conformance-apply-"+change.Name, "ptah-conformance-revert-"+change.Name
	if refused != nil {
		applyID, revertID = "ptah-conformance-refused-prefix", "ptah-conformance-refused-revert"
		units = append(slices.Clone(units), refused)
	}
	result, err := r.execute(ctx, c, session, applyID, units)
	var failures []string
	if refused != nil {
		failures = checkPrefix(result, err, len(units))
	} else if err != nil {
		failures = append(failures, "apply: "+err.Error())
	}

	// Execute can lose its reply, or never send the request. Read back
	// under the cleanup deadline before deciding whether to undo anything.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.timeout)
	defer cancel()
	after, readErr := r.inspect(cleanup, c, session)
	unapplied := result.GetOutcome() == protocol.Execution_NOT_APPLIED && result.GetAppliedCount() == 0
	switch {
	case readErr != nil:
		detail := "after the change: " + readErr.Error()
		if result.GetAppliedCount() == 0 {
			return append(failures, r.cleanupFailure(change.Name, detail))
		}
		failures = append(failures, detail)
	case proto.Equal(after, before):
		if !unapplied {
			failures = append(failures, "the database read the same after the change as before it")
		}
		return failures
	case unapplied:
		// A changed read is evidence that the prefix ran even if the
		// provider denies it. Revert it and report both failures, if any.
		failures = append(failures, "NOT_APPLIED left the database changed")
	case refused == nil:
		failures = append(failures, unexpectedTables(after, change.Tables)...)
	}
	return append(failures, r.revertChange(cleanup, c, session, before, change, revertID)...)
}

// checkPrefix checks what execute returned for a batch of total units whose
// last one is refused. Without a result, err says what came of the call.
func checkPrefix(result *protocol.Execution, err error, total int) []string {
	switch {
	case result == nil:
		return []string{fmt.Sprintf("the prefix and a refused unit have no confirmed outcome: %v", err)}
	case result.GetOutcome() == protocol.Execution_NOT_APPLIED && result.GetAppliedCount() == 0:
		return nil
	case result.GetOutcome() != protocol.Execution_PARTIAL || int(result.GetAppliedCount()) != total-1:
		return []string{fmt.Sprintf("the prefix and a refused unit answered %s with %d of %d units applied", result.GetOutcome(), result.GetAppliedCount(), total)}
	}
	return nil
}

func (r *run) revertChange(ctx context.Context, c *conn, session *protocol.Session, before *protocol.Schema, change Change, requestID string) []string {
	revert, err := r.units(ctx, c, session, change.Revert)
	if err != nil {
		return []string{r.cleanupFailure(change.Name, "revert: "+err.Error())}
	}
	var failures []string
	if _, err := r.execute(ctx, c, session, requestID, revert); err != nil {
		failures = append(failures, "revert: "+err.Error())
	}
	if after, err := r.inspect(ctx, c, session); err != nil {
		failures = append(failures, r.cleanupFailure(change.Name, "after the revert: "+err.Error()))
	} else if !proto.Equal(after, before) {
		failures = append(failures, r.cleanupFailure(change.Name, "the database read differently after the revert than before the change"))
	}
	return failures
}

func (r *run) liveRefused(ctx context.Context) {
	if len(r.config.Live.Refused) == 0 {
		r.add(checkRefused, NotApplicable, "the configuration has no refused unit")
		return
	}
	c := r.all
	session, err := r.openSession(ctx, c, r.config.Live.Address)
	if err != nil {
		r.add(checkRefused, Failed, err.Error())
		return
	}
	var failures []string
	for i, unit := range r.config.Live.Refused {
		if ctx.Err() != nil {
			break
		}
		result, err := r.execute(ctx, c, session, fmt.Sprintf("ptah-conformance-refused-%d", i), []*protocol.Unit{unit})
		switch {
		case result == nil:
			failures = append(failures, fmt.Sprintf("refused unit %d has no confirmed outcome: %v", i, err))
		case result.GetOutcome() != protocol.Execution_NOT_APPLIED || result.GetAppliedCount() != 0:
			failures = append(failures, fmt.Sprintf("refused unit %d answered %s with %d units applied", i, result.GetOutcome(), result.GetAppliedCount()))
		}
	}
	if len(r.config.Live.Changes) > 0 && ctx.Err() == nil {
		failures = append(failures, r.executeChange(ctx, c, session, r.config.Live.Changes[0], r.config.Live.Refused[0])...)
	}
	r.result(checkRefused, r.closeChangeSession(ctx, c, session, failures))
}

// liveRPCFor returns the session-bound read a request addresses.
func liveRPCFor(request proto.Message) *rpc { return rpcFor(liveRPCs(), request) }

func (r *run) liveCalls(ctx context.Context) {
	if len(r.config.Live.Calls) == 0 {
		r.add(checkLiveCalls, NotApplicable, "the configuration has no session-bound call")
		return
	}
	for _, call := range r.config.Live.Calls {
		r.result(checkLiveCalls+"."+call.Name, r.liveCall(ctx, call))
	}
}

func (r *run) liveCall(ctx context.Context, call LiveCall) []string {
	c := r.all
	session, err := r.openSession(ctx, c, r.config.Live.Address)
	if err != nil {
		return []string{err.Error()}
	}
	defer func() { _ = r.closeSession(ctx, c, session.GetId()) }()
	request := call.Request(proto.CloneOf(session))
	entry := liveRPCFor(request)
	switch {
	case entry == nil:
		return []string{"the request is not one of the session-bound reads the suite sends"}
	case !slices.Contains(c.description.GetFeatures(), entry.feature):
		return []string{fmt.Sprintf("the call needs %s, which the description does not offer", entry.feature)}
	}
	if err := entry.validRequest(c.description, request); err != nil {
		return []string{"the request is not one the SDK's client sends: " + err.Error()}
	}
	reply, err := entry.call(ctx, r, c, proto.CloneOf(request))
	switch {
	case call.Refused && err == nil:
		return []string{entry.method + " answered a request it must refuse"}
	case call.Refused && !deliberate(err):
		return []string{entry.method + " failed where it must refuse: " + errorText(err)}
	case call.Refused:
		return nil
	case err != nil:
		return []string{entry.method + " refused the request: " + errorText(err)}
	}
	if err := entry.validReply(c.description, request, reply); err != nil {
		return []string{"the reply fails the SDK's validator: " + err.Error()}
	}
	return nil
}
