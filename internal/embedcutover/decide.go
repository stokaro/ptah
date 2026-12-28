package embedcutover

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"ptah.run/internal/embeddigest"
)

// Decision is the answer, with every reason it is what it is.
//
// Every blocker is collected rather than the first one returned. An operator
// who fixes what they were told and comes back to a second refusal learns the
// system one refusal at a time, and the epic's whole position is that a
// migration this shape should say what is wrong with it.
type Decision struct {
	// Allowed reports whether the operation may proceed.
	Allowed bool
	// Blockers are the reasons it may not, empty when it may.
	Blockers []string
	// PlanDigest is the digest the decision was made against, so a record of
	// the decision can be checked later.
	PlanDigest string
}

// refusef records a blocker.
func (d *Decision) refusef(format string, args ...any) {
	d.Blockers = append(d.Blockers, fmt.Sprintf(format, args...))
}

// settle finishes a decision.
func (d *Decision) settle() Decision {
	sort.Strings(d.Blockers)
	d.Allowed = len(d.Blockers) == 0
	return *d
}

// Decide answers whether this plan may execute, against what is true now.
//
// The approval is a pointer because "no approval was given" and "an approval
// was given for something else" are different refusals, and an operator told
// the wrong one looks in the wrong place.
func Decide(plan Plan, policy Policy, observed Observed, approval *Approval) Decision {
	decision := decideState(plan, policy, observed)
	decideAuthority(&decision, policy, observed, approval, decision.PlanDigest)
	return decision.settle()
}

// Readiness is what a caller that is not cutting over can establish.
//
// It is the same answer [Decide] gives, minus the half about the caller: what
// the state proves, without asking whether whoever is looking may act on it.
type Readiness struct {
	// Ready reports whether the state satisfies everything except authority.
	Ready bool
	// Blockers are what it does not satisfy, empty when it does.
	Blockers []string
	// PlanDigest is what an approval would have to bind to.
	PlanDigest string
	// ApprovalRequired says whether a person still has to give one.
	//
	// Reported separately rather than folded into Ready, because an approval
	// nobody has given yet is not a defect in the state. A rollout gate that
	// waited for Ready to include it would wait forever under the policy most
	// production environments run.
	ApprovalRequired bool
}

// AssessReadiness answers whether the state is ready for a cutover, without
// performing or authorizing one.
//
// It exists because "may I cut over" and "is this ready to cut over" are asked
// by different callers -- an operator with an approval, and a rollout gate with
// none -- and answering the second by running the first would report every
// generation under an approval policy as not ready.
//
// The two share [decideState] rather than restating it. A gate that agreed with
// the cutover verb only by coincidence is a gate that will one day let a
// deployment proceed against a generation the cutover then refuses.
func AssessReadiness(plan Plan, policy Policy, observed Observed) Readiness {
	state := decideState(plan, policy, observed)
	decision := state.settle()
	return Readiness{
		Ready: decision.Allowed, Blockers: decision.Blockers,
		PlanDigest: decision.PlanDigest, ApprovalRequired: policy.RequireExactApproval,
	}
}

// decideState is everything a decision says about the world rather than about
// the caller. It is deliberately unsettled, so [Decide] can add to it.
func decideState(plan Plan, policy Policy, observed Observed) Decision {
	decision := Decision{PlanDigest: plan.Digest()}
	if plan.Generation != "" && plan.Generation == observed.ActivePointer {
		decision.refusef("queries already read generation %s", plan.Generation)
	}
	if observed.DifferentEmbedding {
		decision.refusef("Ptah supports one embedding per target table. "+
			"Generation %s has a different name or source. Use a separate target table", observed.ActivePointer)
	}
	decideEvidence(&decision, plan, policy)
	decideDrift(&decision, plan, observed)
	decideStaleness(&decision, plan, policy, observed)
	return decision
}

// decideEvidence answers whether the plan was justified when it was built.
func decideEvidence(decision *Decision, plan Plan, policy Policy) {
	evidence := plan.Evidence
	switch {
	case evidence.VerificationDigest == "":
		decision.refusef("the plan cites no verification report")
	case evidence.VerificationPassed:
	case len(evidence.AcceptedFindings) == 0:
		decision.refusef("verification did not pass and nothing was accepted")
	case !policy.AllowAcceptedFindings:
		decision.refusef("verification did not pass and this policy does not permit accepting findings")
	default:
		// Every blocking finding, not merely one of them. An acceptance names
		// what it covers, so a finding nobody named is a finding nobody
		// accepted, and letting it through on the strength of a neighbour is
		// the acceptance mechanism authorizing something it never mentioned.
		for _, blocker := range evidence.UnacceptedFindings {
			decision.refusef("this blocking finding was not accepted: %s", blocker)
		}
	}
	// The remaining case -- findings accepted under a policy that permits it --
	// is allowed and is not silent: the plan digest covers exactly WHICH
	// findings were accepted, so an approval given here does not carry over to
	// a plan that accepted others.

	// No `MinSourceRows > 0` beside this. A count is never negative, so a floor
	// of zero refuses nothing on its own and the guard would be a branch no
	// input can take -- unmeasurable by construction, and one more thing to
	// keep in step with the comparison.
	if evidence.SourceRows < policy.MinSourceRows {
		// Not a statement about the data being wrong. The generation is
		// consistent with its own specification; what this environment says is
		// that a corpus this small is not one it moves queries onto, which is
		// a thing only the environment knows (stokaro/ptah#2870).
		decision.refusef(
			"this generation covers %d source rows and this policy requires at least %d",
			evidence.SourceRows, policy.MinSourceRows)
	}
	if !evidence.IndexReady {
		decision.refusef("the required index is absent, invalid or still building")
	}
	if policy.RequireConsistencyMode && evidence.SourceMutable && normalizeMode(evidence.ConsistencyMode) == "" {
		decision.refusef("the source is mutable and the run declared no consistency mode")
	}
	// A mode that IS declared and has not reached its condition is a different
	// fact, and a plan that blanks the mode when the guarantee is incomplete
	// delivers it as the one above: a run with `consistency.mode: outbox` and
	// one uncaught-up change is told to configure a mode it has configured,
	// while `verify` reads the same state correctly on the same run
	// (stokaro/ptah#2646).
	//
	// The reasons are the guarantee's own, carried rather than restated: the
	// barrier knows whether the backfill is short of its snapshot or the
	// catch-up is short of the barrier, and a sentence written here could only
	// guess between them.
	for _, blocker := range evidence.ConsistencyBlockers {
		decision.refusef("%s", blocker)
	}
}

// decideDrift answers whether the world still matches the evidence.
func decideDrift(decision *Decision, plan Plan, observed Observed) {
	if observed.ActivePointer != plan.Previous {
		// Somebody has cut over since this plan was built. Executing it now
		// would move the pointer off whatever they put there, which is not
		// what the plan says it does.
		decision.refusef("queries read %q and the plan was built to replace %q",
			observed.ActivePointer, plan.Previous)
	}
	// Both halves, because the sentence claims both. An index that was never
	// built fails the evidence check above, and firing this one beside it gives
	// two refusals: one saying the index is absent and one saying it was ready
	// and something removed it. The second sends an operator looking for a DROP
	// INDEX, a failed concurrent build or a retirement that never happened
	// (stokaro/ptah#2649 finding 8). Drift is a change since the plan; there is
	// no drift from a state the plan never recorded.
	if plan.Evidence.IndexReady && !observed.IndexReady {
		decision.refusef("the index was ready when the plan was built and is not ready now")
	}
	if plan.Evidence.ConsistencyWatermark != "" &&
		observed.ConsistencyWatermark != plan.Evidence.ConsistencyWatermark {
		decision.refusef("the run has moved past the watermark the plan was built at")
	}
}

// decideStaleness answers whether the plan is still current.
func decideStaleness(decision *Decision, plan Plan, policy Policy, observed Observed) {
	if policy.MaxPlanAge <= 0 {
		return
	}
	age := observed.Now.Sub(plan.PreparedAt)
	if age > policy.MaxPlanAge {
		decision.refusef("the plan is %s old and this policy allows %s", age.Round(time.Second), policy.MaxPlanAge)
	}
}

// decideAuthority answers whether the caller may do this.
func decideAuthority(decision *Decision, policy Policy, observed Observed, approval *Approval, digest string) {
	if !observed.holds(PermissionCutover) {
		decision.refusef("the caller does not hold %s", PermissionCutover)
	}
	DecideApproval(decision, policy, approval, digest)
}

// DecideApproval answers whether one approval authorizes one exact plan.
//
// It is shared by the cutover and the retirement rather than written twice,
// and the duplication it replaces is the reason to have it: the signed-approval
// requirement was added to the cutover's copy alone, so
// `retire --approve <digest> --approver <name>` satisfied a policy demanding a
// cryptographically verified approval and authorized an irreversible deletion.
// The colliding-short-digest diagnostic had reached only one copy for the same
// reason.
func DecideApproval(decision *Decision, policy Policy, approval *Approval, digest string) {
	if !policy.RequireExactApproval {
		return
	}
	if policy.RequireSignedApproval && approval != nil && !approval.Signed {
		decision.refusef("this policy requires a signed approval and the one given names %q "+
			"without a signature over the plan", approval.Approver)
	}
	switch {
	case approval == nil:
		decision.refusef("this policy requires an approval and none was given")
	case approval.PlanDigest != digest:
		// The approval is real and it is for a different plan. Saying so is
		// the difference between an operator re-approving and an operator
		// hunting for a missing record.
		given, want := distinguish(approval.PlanDigest, digest)
		decision.refusef("the approval is bound to plan %s and this plan is %s", given, want)
	case strings.TrimSpace(approval.Approver) == "":
		decision.refusef("the approval names no approver")
	}
}

// shortOrNone names a digest for a person, or says there is none.
func shortOrNone(digest string) string {
	if digest == "" {
		return "(none)"
	}
	return embeddigest.Short(digest)
}

// distinguish renders two digests so that a reader can tell them apart.
//
// Short forms are a prefix, so two different digests can render identically --
// and one of them does, routinely: an operator who typed the short form of a
// plan that is no longer current supplies exactly the twelve characters this
// plan also begins with. The refusal then read "the approval is bound to plan
// 274097930339 and this plan is 274097930339", which is a sentence that sends
// somebody looking for a bug in the comparison.
//
// Where the short forms collide the full values are printed. Sixty-four
// characters twice is worse to read than twelve, and it is the only rendering
// that answers the question the sentence is asking.
func distinguish(given, want string) (givenText, wantText string) {
	if shortOrNone(given) != shortOrNone(want) {
		return shortOrNone(given), shortOrNone(want)
	}
	return quotedOrNone(given), quotedOrNone(want)
}

// quotedOrNone renders a digest in full, or says there is none.
func quotedOrNone(digest string) string {
	if digest == "" {
		return "(none)"
	}
	return digest
}
