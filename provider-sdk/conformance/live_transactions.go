package conformance

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// begin begins a transaction and checks the reply as the SDK's client does.
func (r *run) begin(ctx context.Context, c *conn, session *protocol.Session, id string, isolation protocol.TransactionIsolation) error {
	request := &protocol.BeginTransactionRequest{SessionId: session.GetId(), TransactionId: id, Isolation: isolation}
	transaction, err := invoke(ctx, r, c, "BeginTransaction", c.client.BeginTransaction, request)
	if err != nil {
		return err
	}
	if err := provider.ValidateTransaction(request, transaction); err != nil {
		return fmt.Errorf("the reply fails the SDK's validator: %w", err)
	}
	return nil
}

// finish finishes a transaction and returns its result, observed for its
// reason and message.
func (r *run) finish(ctx context.Context, c *conn, session *protocol.Session, id string, action protocol.FinishTransactionRequest_Action) (*protocol.TransactionResult, error) {
	result, err := invoke(ctx, r, c, "FinishTransaction", c.client.FinishTransaction,
		&protocol.FinishTransactionRequest{SessionId: session.GetId(), TransactionId: id, Action: action})
	if err != nil {
		return nil, err
	}
	r.observeResultReason(c, "FinishTransaction", result.GetDiagnostic())
	r.observeText("the message of a transaction result", result.GetMessage())
	return result, nil
}

// liveTransactions begins and finishes transactions on one session.
func (r *run) liveTransactions(ctx context.Context) {
	if !provider.EngineOffers(r.full, r.engine, provider.TransactionsFeature) {
		r.add(checkTransactions, NotApplicable, "the engine does not offer sessions.transactions")
		return
	}
	c := r.all
	session, err := r.openSession(ctx, c, r.config.Live.Address)
	if err != nil {
		r.add(checkTransactions, Failed, err.Error())
		return
	}
	failures := r.transactionSequence(ctx, c, session)
	detail, err := r.serializable(ctx, c, session)
	if err != nil {
		failures = append(failures, err.Error())
	}
	failures = append(failures, r.closedTransaction(ctx, c, session)...)
	if len(failures) == 0 {
		r.add(checkTransactions, Passed, detail)
		return
	}
	r.result(checkTransactions, failures)
}

func (r *run) transactionSequence(ctx context.Context, c *conn, session *protocol.Session) []string {
	var failures []string
	rollback, commit := protocol.FinishTransactionRequest_ROLLBACK, protocol.FinishTransactionRequest_COMMIT
	if err := r.begin(ctx, c, session, "t1", protocol.TransactionIsolation_DEFAULT); err != nil {
		return []string{"a transaction of the default isolation did not begin: " + errorText(err)}
	}
	first, err := r.finish(ctx, c, session, "t1", rollback)
	switch {
	case err != nil:
		failures = append(failures, "rolling back a transaction failed: "+errorText(err))
	case provider.CheckTransactionResult(rollback, first) != nil:
		failures = append(failures, "rolling back a transaction answered "+first.GetOutcome().String())
	default:
		again, err := r.finish(ctx, c, session, "t1", rollback)
		if err != nil || !proto.Equal(again, first) {
			failures = append(failures, "a repeated rollback did not return the stored result"+because(err))
		}
	}
	if err := r.begin(ctx, c, session, "t2", protocol.TransactionIsolation_DEFAULT); err != nil {
		failures = append(failures, "a second transaction did not begin: "+errorText(err))
	} else if committed, err := r.finish(ctx, c, session, "t2", commit); err != nil || provider.CheckTransactionResult(commit, committed) != nil {
		failures = append(failures, "committing an empty transaction did not answer COMMITTED"+because(err))
	}
	fenced, err := r.finish(ctx, c, session, "t3", rollback)
	switch {
	case err != nil:
		failures = append(failures, "rolling back an unused transaction ID failed: "+errorText(err))
	case provider.CheckTransactionResult(rollback, fenced) != nil:
		failures = append(failures, "rolling back an unused transaction ID answered "+fenced.GetOutcome().String())
	default:
		failures = append(failures, r.expectBeginRefused(ctx, c, session, "t3", "a fenced ID")...)
	}
	return failures
}

// because is what came of a failed call, for the end of a failure, or empty
// for a call that answered.
func because(err error) string {
	if err == nil {
		return ""
	}
	return ": " + errorText(err)
}

// An unresolved RPC cannot tell us whether the level is supported or an
// ID was fenced. Require a provider decision about the request.
func beginRefused(err error) bool {
	switch status.Code(err) {
	case codes.Unknown, codes.Canceled, codes.Unavailable, codes.DeadlineExceeded, codes.DataLoss:
		return false
	}
	return deliberate(err)
}

func (r *run) expectBeginRefused(ctx context.Context, c *conn, session *protocol.Session, id, what string) []string {
	err := r.begin(ctx, c, session, id, protocol.TransactionIsolation_DEFAULT)
	switch {
	case err == nil:
		return []string{"a transaction began with " + what}
	case beginRefused(err):
		return nil
	default:
		return []string{"beginning a transaction with " + what + " failed without a deliberate refusal: " + errorText(err)}
	}
}

func (r *run) serializable(ctx context.Context, c *conn, session *protocol.Session) (string, error) {
	if err := r.begin(ctx, c, session, "t4", protocol.TransactionIsolation_SERIALIZABLE); err != nil {
		if beginRefused(err) {
			return "the provider does not offer SERIALIZABLE", nil
		}
		return "", fmt.Errorf("SERIALIZABLE begin failed: %s", errorText(err))
	}
	rollback := protocol.FinishTransactionRequest_ROLLBACK
	if result, err := r.finish(ctx, c, session, "t4", rollback); err != nil || provider.CheckTransactionResult(rollback, result) != nil {
		return "", errors.New("rolling back a serializable transaction failed" + because(err))
	}
	return "", nil
}

// closedTransaction closes a session with a transaction open. The close
// rolls the transaction back, and the session begins no other.
func (r *run) closedTransaction(ctx context.Context, c *conn, session *protocol.Session) []string {
	if err := r.begin(ctx, c, session, "t5", protocol.TransactionIsolation_DEFAULT); err != nil {
		_ = r.closeSession(ctx, c, session.GetId())
		return []string{"a transaction did not begin before the session closed: " + errorText(err)}
	}
	var failures []string
	if err := r.closeSession(ctx, c, session.GetId()); err != nil {
		failures = append(failures, "closing a session with an open transaction failed: "+errorText(err))
	}
	failures = append(failures, r.expectBeginRefused(ctx, c, session, "t6", "a closed session")...)
	if result, err := r.finish(ctx, c, session, "t5", protocol.FinishTransactionRequest_COMMIT); err == nil && result.GetOutcome() == protocol.TransactionResult_COMMITTED {
		failures = append(failures, "a transaction of a closed session committed")
	} else if unanswered(err) {
		failures = append(failures, "committing a transaction of a closed session: "+err.Error())
	}
	return failures
}
