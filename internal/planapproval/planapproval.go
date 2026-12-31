// Package planapproval records and verifies that a human approved a specific
// migration plan, without an identity provider and without a service.
//
// # What an approval is here
//
// A detached SSH signature over the exact bytes of a saved plan file, verified
// against an allowed-signers list the repository carries. That is the same
// mechanism git uses for signed commits, and it answers the same question:
// which known key vouched for this exact content.
//
// The Cloud form of this needs an identity and a service because approval is a
// claim about a person, and a hosted product has somewhere to keep people.
// Ptah has neither and should not grow them (stokaro/ptah#1857). What it has
// instead is a plan with an identity -- statements bound to the fingerprints of
// the states they move between -- and that is enough to attest to.
//
// # Why the whole file rather than selected fields
//
// The signature covers the plan document byte for byte. A canonical digest over
// "the fields that matter" would need a rule for which fields matter, and every
// future field would inherit that decision silently: a plan that gained a
// destructive flag nobody signed would still verify. Signing the bytes means a
// plan that changed at all is a plan nobody approved.
//
// # Why Ptah never touches a private key
//
// Signing shells out to ssh-keygen. An approval is worth exactly as much as the
// key that made it, and a tool that reads private keys is a tool that can leak
// them. Verification shells out too, so the allowed-signers semantics are
// OpenSSH's own rather than a reimplementation that might differ at the edges
// for principal matching and validity windows. Remove a key from the
// allowed-signers file to revoke it.
package planapproval

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Namespace scopes the signature to this use.
//
// ssh-keygen refuses a signature made for another namespace, so a signature
// over some other document cannot be replayed as a plan approval even when the
// bytes happen to match.
const Namespace = "ptah-plan"

// SignatureSuffix is appended to a plan path to find its approval.
const SignatureSuffix = ".sig"

// ErrNoApproval reports a plan with no approval beside it.
//
// It is distinct from a failed verification on purpose: "nobody approved this"
// and "someone approved it and the signature does not check out" call for
// different actions, and a caller that could not tell them apart would report
// tampering where there was only an unreviewed plan.
var ErrNoApproval = errors.New("plan has no approval signature")

// Digest returns the identity an approval attests to: the plan file's bytes.
func Digest(plan []byte) string {
	sum := sha256.Sum256(plan)
	return hex.EncodeToString(sum[:])
}

// SignaturePath returns where a plan's approval lives.
func SignaturePath(planPath string) string {
	return planPath + SignatureSuffix
}

// Sign writes a detached approval for planPath using the operator's SSH key.
//
// The key is named, never read by Ptah: ssh-keygen opens it, prompts for a
// passphrase if it has one, and returns the armored signature.
func Sign(ctx context.Context, planPath, keyPath string) error {
	if strings.TrimSpace(keyPath) == "" {
		return errors.New("an SSH key path is required to sign a plan")
	}
	plan, err := os.ReadFile(planPath)
	if err != nil {
		return fmt.Errorf("read plan %s: %w", planPath, err)
	}
	// With a file argument ssh-keygen can exit successfully after declining
	// an overwrite. Sign on stdin and publish only a checked signature.
	tmp, err := os.CreateTemp(filepath.Dir(planPath), ".ptah-approval-*")
	if err != nil {
		return fmt.Errorf("create temporary approval: %w", err)
	}
	defer os.Remove(tmp.Name())
	cmd := exec.CommandContext(ctx, "ssh-keygen", "-Y", "sign", "-f", keyPath, "-n", Namespace)
	cmd.Stdin = bytes.NewReader(plan)
	cmd.Stdout = tmp
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	signErr := cmd.Run()
	closeErr := tmp.Close()
	if signErr != nil {
		return fmt.Errorf("ssh-keygen sign: %w: %s", signErr, strings.TrimSpace(stderr.String()))
	}
	if closeErr != nil {
		return fmt.Errorf("write approval: %w", closeErr)
	}
	if err := checkSignature(ctx, planPath, tmp.Name(), plan); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), SignaturePath(planPath)); err != nil {
		return fmt.Errorf("publish approval: %w", err)
	}
	return nil
}

// checkSignature checks the signed bytes. The separate Verify step checks
// whether the signer is allowed to approve the plan.
func checkSignature(ctx context.Context, planPath, signature string, plan []byte) error {
	cmd := exec.CommandContext(ctx, "ssh-keygen", "-Y", "check-novalidate", "-s", signature, "-n", Namespace)
	cmd.Stdin = bytes.NewReader(plan)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("check plan signature: %w: %s", err, strings.TrimSpace(string(out)))
	}
	current, err := os.ReadFile(planPath)
	if err != nil {
		return fmt.Errorf("reread plan: %w", err)
	}
	if !bytes.Equal(plan, current) {
		return errors.New("the plan changed during signing, review it again")
	}
	return nil
}

// VerifyOptions names what a verification checks against.
type VerifyOptions struct {
	// PlanPath is where the plan was read from. The approval is read from
	// [SignaturePath] of it, and the path names the plan in errors. Verify
	// never reads the plan through it.
	PlanPath string
	// Plan is the plan's content: the bytes the signature has to cover.
	//
	// The caller reads the plan once and passes what it read, then acts on
	// those same bytes. Verification that opened the path itself would check
	// one read while the caller executed another, and a file replaced between
	// the two would run with nobody's approval.
	Plan []byte
	// AllowedSigners is the OpenSSH allowed_signers file listing the keys whose
	// approval counts. Committing it to the repository is what makes the set of
	// approvers reviewable in the same place as the code.
	AllowedSigners string
	// Signer is the required principal. An empty value requires an unambiguous
	// principal for the signing key.
	Signer string
}

// Approval is a verified approval.
type Approval struct {
	// Signer is the principal ssh-keygen matched.
	Signer string
	// Digest is the plan identity the signature covers.
	Digest string
}

// Verify checks that the approval beside opts.PlanPath covers opts.Plan and
// reports who made it. It reads the signature and the allowed-signers file,
// and never the plan: the bytes it verifies are the ones the caller holds.
func Verify(ctx context.Context, opts VerifyOptions) (Approval, error) {
	if strings.TrimSpace(opts.AllowedSigners) == "" {
		return Approval{}, errors.New("an allowed-signers file is required to verify a plan approval")
	}
	if _, err := os.Stat(opts.AllowedSigners); err != nil {
		return Approval{}, fmt.Errorf("read allowed signers %s: %w", opts.AllowedSigners, err)
	}
	if opts.Plan == nil {
		return Approval{}, fmt.Errorf("verify the approval of %s: the plan's content is required", opts.PlanPath)
	}
	plan := opts.Plan
	signaturePath := SignaturePath(opts.PlanPath)
	if _, err := os.Stat(signaturePath); err != nil {
		if os.IsNotExist(err) {
			return Approval{}, fmt.Errorf("%w: %s", ErrNoApproval, signaturePath)
		}
		return Approval{}, fmt.Errorf("read approval %s: %w", signaturePath, err)
	}

	signer := opts.Signer
	if signer != "" && !concretePrincipal(signer) {
		return Approval{}, errors.New("--signer requires a single principal name without patterns")
	}
	if signer == "" {
		var err error
		signer, err = principalFor(ctx, opts, plan, signaturePath)
		if err != nil {
			return Approval{}, err
		}
	} else if err := runVerify(ctx, opts.AllowedSigners, signer, signaturePath, plan); err != nil {
		if refused, ok := errors.AsType[*refusedError](err); ok {
			return Approval{}, fmt.Errorf("approval does not verify for %q: %w", signer, refused)
		}
		return Approval{}, err
	}
	return Approval{Signer: signer, Digest: Digest(plan)}, nil
}

// Let OpenSSH parse quoted fields, exclusions and certificate authorities.
// A plain key can match a pattern or several names. Recording any of them
// by guesswork would put the wrong identity in an approval record.
func principalFor(ctx context.Context, opts VerifyOptions, plan []byte, signaturePath string) (string, error) {
	out, err := keygen(ctx, nil, "find-principals", "-s", signaturePath, "-f", opts.AllowedSigners)
	if err != nil {
		return "", unverified(opts.AllowedSigners, err)
	}
	var signer string
	for line := range strings.SplitSeq(out, "\n") {
		principal := strings.TrimSuffix(line, "\r")
		if principal == "" || principal == signer {
			continue
		}
		if !concretePrincipal(principal) || signer != "" {
			return "", errors.New("the approval key has no unique principal, specify --signer with a single name")
		}
		signer = principal
	}
	if signer == "" {
		return "", unverified(opts.AllowedSigners, &refusedError{output: "no principal matched"})
	}
	if err := runVerify(ctx, opts.AllowedSigners, signer, signaturePath, plan); err != nil {
		return "", unverified(opts.AllowedSigners, err)
	}
	return signer, nil
}

func concretePrincipal(s string) bool {
	return strings.TrimSpace(s) != "" && !strings.HasPrefix(s, "!") && !strings.ContainsAny(s, "*?,\r\n")
}

// unverified adds the possible causes to a refusal by ssh-keygen, which does
// not tell them apart. Any other error is returned as it is: a program that
// gave no answer says nothing about the plan or the key.
func unverified(path string, err error) error {
	refused, ok := errors.AsType[*refusedError](err)
	if !ok {
		return err
	}
	return fmt.Errorf(
		"approval does not verify against %s: either the plan changed after it was approved, "+
			"or it was signed by a key that file does not list (ssh-keygen: %w)", path, refused)
}

func runVerify(ctx context.Context, allowedSigners, signer, signaturePath string, plan []byte) error {
	_, err := keygen(ctx, plan, "verify",
		"-f", allowedSigners,
		"-I", signer,
		"-n", Namespace,
		"-s", signaturePath)
	return err
}

// refusedError reports that ssh-keygen ran and refused. Its text is what the
// program printed.
type refusedError struct{ output string }

func (e *refusedError) Error() string { return e.output }

// keygen runs one `ssh-keygen -Y` operation over plan and returns its standard
// output.
//
// An exit status is the program's own answer, so it comes back as a
// [refusedError]. A program that did not start, was canceled or was ended by a
// signal gave no answer, and its error says which of these happened.
func keygen(ctx context.Context, plan []byte, operation string, args ...string) (string, error) {
	// #nosec G204 -- the program is fixed, and the arguments are passed as argv.
	cmd := exec.CommandContext(ctx, "ssh-keygen", append([]string{"-Y", operation}, args...)...)
	cmd.Stdin = bytes.NewReader(plan)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if err == nil {
		return stdout.String(), nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", fmt.Errorf("ssh-keygen %s: %w", operation, ctxErr)
	}
	exit, ok := errors.AsType[*exec.ExitError](err)
	if !ok || !exit.Exited() {
		return "", fmt.Errorf("ssh-keygen %s: %w", operation, err)
	}
	return "", &refusedError{output: cmp.Or(oneLine(stderr.String()), oneLine(stdout.String()), exit.String())}
}

// oneLine joins the lines a program printed, so an error that quotes them stays
// on one line.
func oneLine(output string) string {
	return strings.Join(strings.FieldsFunc(output, func(r rune) bool { return r == '\n' || r == '\r' }), "; ")
}

// DefaultAllowedSigners is where a repository keeps its approver list.
func DefaultAllowedSigners(root string) string {
	return filepath.Join(root, ".ptah", "allowed_signers")
}
