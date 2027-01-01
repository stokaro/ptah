package planapproval_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/planapproval"
)

// An approval is a detached SSH signature over a plan's exact bytes, verified
// against an allowed-signers list the repository carries -- the mechanism git
// uses for signed commits, answering the same question: which known key vouched
// for this exact content (stokaro/ptah#1857).

// approvalFixture writes a plan, an SSH keypair, and an allowed_signers file
// naming that key, and returns their paths.
func approvalFixture(c *qt.C, principal string) (planPath, keyPath, allowedSigners string) {
	c.Helper()
	if _, err := exec.LookPath("ssh-keygen"); err != nil {
		c.Skip("ssh-keygen is not installed")
	}
	dir := c.TempDir()
	planPath = filepath.Join(dir, "plan.json")
	c.Assert(os.WriteFile(planPath,
		[]byte(`{"format_version":1,"name":"p","statements":[{"sql":"CREATE TABLE t (id int)"}]}`),
		0o600), qt.IsNil)

	keyPath = filepath.Join(dir, "id_ed25519")
	out, err := exec.Command("ssh-keygen", "-t", "ed25519", "-N", "", "-C", principal,
		"-f", keyPath).CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

	pub, err := os.ReadFile(keyPath + ".pub")
	c.Assert(err, qt.IsNil)
	allowedSigners = filepath.Join(dir, "allowed_signers")
	// #nosec G703 -- allowedSigners is built from c.TempDir(); no external input reaches the path
	c.Assert(os.WriteFile(allowedSigners, []byte(principal+" "+string(pub)), 0o600), qt.IsNil)
	return planPath, keyPath, allowedSigners
}

func TestSignThenVerifyReportsTheSigner(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	planPath, keyPath, allowedSigners := approvalFixture(c, "alice@example.com")

	c.Assert(planapproval.Sign(ctx, planPath, keyPath), qt.IsNil)
	approval, err := planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(approval.Signer, qt.Equals, "alice@example.com")
	c.Assert(approval.Digest, qt.Equals, planapproval.Digest(readPlan(c, planPath)))
}

// TestVerifyRefusesAPlanEditedAfterApproval is the property the whole feature
// exists for.
//
// The signature covers the plan's bytes, so a statement added after approval is
// a plan nobody approved -- which is exactly the case a review gate has to
// catch, and the case a signature over "the fields that matter" would miss the
// moment a new field appeared.
func TestVerifyRefusesAPlanEditedAfterApproval(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	planPath, keyPath, allowedSigners := approvalFixture(c, "alice@example.com")
	c.Assert(planapproval.Sign(ctx, planPath, keyPath), qt.IsNil)

	// One extra destructive statement, appended after the approval.
	c.Assert(os.WriteFile(planPath,
		[]byte(`{"format_version":1,"name":"p","statements":[{"sql":"CREATE TABLE t (id int)"},{"sql":"DROP TABLE users"}]}`),
		0o600), qt.IsNil)

	_, err := planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "either the plan changed after it was approved")
}

// TestVerifyRefusesAKeyTheRepositoryDoesNotList covers the other half: a real
// signature from a key nobody authorized.
func TestVerifyRefusesAKeyTheRepositoryDoesNotList(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	planPath, _, allowedSigners := approvalFixture(c, "alice@example.com")

	// A second, unlisted key signs the same plan.
	strangerDir := c.TempDir()
	strangerKey := filepath.Join(strangerDir, "id_ed25519")
	out, err := exec.Command("ssh-keygen", "-t", "ed25519", "-N", "", "-C", "mallory@example.com",
		"-f", strangerKey).CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(planapproval.Sign(ctx, planPath, strangerKey), qt.IsNil)

	_, err = planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "either the plan changed after it was approved")
}

// TestVerifyQuotesSSHKeygen_FailurePath keeps the answer of ssh-keygen in the
// refusal. The two causes are Ptah's guess, and what the program printed is
// often the one fact that separates them. OpenSSH words its answers itself, so
// the test pins that there is one.
func TestVerifyQuotesSSHKeygen_FailurePath(t *testing.T) {
	const twoCauses = `approval does not verify against .*allowed_signers: either the plan changed after it was approved, ` +
		`or it was signed by a key that file does not list \(ssh-keygen: .*\w.*\)`
	tests := []struct {
		name, listed, signer, want string
	}{
		{name: "a key the file does not list", listed: "bob@example.com", want: twoCauses},
		{name: "a signer the file does not list", listed: "bob@example.com", signer: "alice@example.com",
			want: `approval does not verify for "alice@example\.com": .*\w.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			planPath, keyPath, _ := approvalFixture(c, "alice@example.com")
			_, _, others := approvalFixture(c, test.listed)
			c.Assert(planapproval.Sign(c.Context(), planPath, keyPath), qt.IsNil)

			approval, err := planapproval.Verify(c.Context(), planapproval.VerifyOptions{
				PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: others, Signer: test.signer,
			})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(approval, qt.DeepEquals, planapproval.Approval{})
		})
	}
}

// TestVerifyWithoutAnAnswer_FailurePath covers a run in which ssh-keygen gave
// no answer about the signature. The refusal stands, and it blames neither the
// plan nor the key.
func TestVerifyWithoutAnAnswer_FailurePath(t *testing.T) {
	tests := []struct {
		name, signer, operation string
	}{
		{name: "any listed signer", operation: "find-principals"},
		{name: "a named signer", signer: "alice@example.com", operation: "verify"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			planPath, keyPath, allowedSigners := approvalFixture(c, "alice@example.com")
			c.Assert(planapproval.Sign(c.Context(), planPath, keyPath), qt.IsNil)
			options := planapproval.VerifyOptions{
				PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: allowedSigners, Signer: test.signer,
			}

			canceled, cancel := context.WithCancel(c.Context())
			cancel()
			_, err := planapproval.Verify(canceled, options)
			c.Assert(err, qt.ErrorIs, context.Canceled)
			c.Assert(err, qt.ErrorMatches, `ssh-keygen `+test.operation+`: context canceled`)

			c.Setenv("PATH", c.TempDir())
			_, err = planapproval.Verify(c.Context(), options)
			c.Assert(err, qt.ErrorIs, exec.ErrNotFound)
			c.Assert(err, qt.ErrorMatches, `ssh-keygen `+test.operation+`: exec: "ssh-keygen": executable file not found .*`)
		})
	}
}

// TestVerifyDistinguishesUnapprovedFromTampered keeps the two apart.
//
// "Nobody approved this" and "someone approved it and it does not check out"
// call for different actions, and a caller that could not tell them apart would
// report tampering where there was only an unreviewed plan.
func TestVerifyDistinguishesUnapprovedFromTampered(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	planPath, _, allowedSigners := approvalFixture(c, "alice@example.com")

	_, err := planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.ErrorIs, planapproval.ErrNoApproval)
}

// TestVerifyRefusesASignatureMadeForAnotherPurpose covers the namespace.
//
// Without it, any SSH signature over the same bytes -- made to sign a commit,
// or anything else -- would replay as a plan approval.
func TestVerifyRefusesASignatureMadeForAnotherPurpose(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	planPath, keyPath, allowedSigners := approvalFixture(c, "alice@example.com")

	out, err := exec.Command("ssh-keygen", "-Y", "sign", "-f", keyPath,
		"-n", "git", planPath).CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

	_, err = planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "either the plan changed after it was approved")
}

// TestVerifyCoversTheBytesItIsHanded is the property a caller that executes
// the plan depends on: the approval is checked against the bytes the caller
// read, and the file at the path plays no part. The two rows move the file and
// the bytes in opposite directions. A Verify that opened the path would pass
// the first and approve the second.
func TestVerifyCoversTheBytesItIsHanded(t *testing.T) {
	c := qt.New(t)
	ctx := context.Background()
	planPath, keyPath, allowedSigners := approvalFixture(c, "alice@example.com")
	c.Assert(planapproval.Sign(ctx, planPath, keyPath), qt.IsNil)
	approved := readPlan(c, planPath)
	edited := []byte(`{"format_version":1,"name":"p","statements":[{"sql":"DROP TABLE users"}]}`)

	c.Assert(os.WriteFile(planPath, edited, 0o600), qt.IsNil)
	approval, err := planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: approved, AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(approval.Digest, qt.Equals, planapproval.Digest(approved))

	c.Assert(os.WriteFile(planPath, approved, 0o600), qt.IsNil)
	_, err = planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: edited, AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.ErrorMatches, `approval does not verify against .*: either the plan changed after it was approved.*`)
}

// TestVerifyRefusesAMissingPlan keeps a caller that forgot the bytes from
// reading as a tampered plan.
func TestVerifyRefusesAMissingPlan(t *testing.T) {
	c := qt.New(t)
	planPath, _, allowedSigners := approvalFixture(c, "alice@example.com")

	approval, err := planapproval.Verify(context.Background(), planapproval.VerifyOptions{
		PlanPath: planPath, AllowedSigners: allowedSigners,
	})

	c.Assert(err, qt.ErrorMatches, `verify the approval of .*plan\.json: the plan's content is required`)
	c.Assert(approval, qt.DeepEquals, planapproval.Approval{})
}

func readPlan(c *qt.C, path string) []byte {
	c.Helper()
	plan, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	return plan
}

// TestDigestIsTheFileBytes pins what an approval attests to.
func TestDigestIsTheFileBytes(t *testing.T) {
	c := qt.New(t)

	first := planapproval.Digest([]byte(`{"a":1}`))
	same := planapproval.Digest([]byte(`{"a":1}`))
	other := planapproval.Digest([]byte(`{"a":2}`))

	c.Assert(first, qt.Equals, same)
	c.Assert(first, qt.Not(qt.Equals), other)
	c.Assert(first, qt.HasLen, 64)
}

func TestSignReplacesApprovalAfterEditOrChangeOfReviewer(t *testing.T) {
	c := qt.New(t)
	path, alice, aliceList := approvalFixture(c, "alice@example.com")
	_, bob, bobList := approvalFixture(c, "bob@example.com")
	c.Assert(planapproval.Sign(c.Context(), path, alice), qt.IsNil)

	plan := append(readPlan(c, path), '\n')
	c.Assert(os.WriteFile(path, plan, 0o600), qt.IsNil)
	c.Assert(planapproval.Sign(c.Context(), path, alice), qt.IsNil)
	options := planapproval.VerifyOptions{PlanPath: path, Plan: plan, AllowedSigners: aliceList}
	_, err := planapproval.Verify(c.Context(), options)
	c.Assert(err, qt.IsNil)

	c.Assert(planapproval.Sign(c.Context(), path, bob), qt.IsNil)
	_, err = planapproval.Verify(c.Context(), options)
	c.Assert(err, qt.IsNotNil)
	options.AllowedSigners = bobList
	approval, err := planapproval.Verify(c.Context(), options)
	c.Assert(err, qt.IsNil)
	c.Assert(approval.Signer, qt.Equals, "bob@example.com")
	c.Assert(planapproval.Sign(c.Context(), path, filepath.Join(t.TempDir(), "missing")), qt.IsNotNil)
	_, err = planapproval.Verify(c.Context(), options)
	c.Assert(err, qt.IsNil)
}

func TestVerifyRequiresAnUnambiguousSigner(t *testing.T) {
	for _, test := range []struct {
		list, signer, want string
	}{
		{"*@example.com", "alice@example.com", "alice@example.com"},
		{`"build bot,release bot"`, "release bot", "release bot"},
		{`"build bot"`, "", "build bot"},
	} {
		t.Run(test.list+"/"+test.signer, func(t *testing.T) {
			c := qt.New(t)
			plan, key, allowed := approvalFixture(c, test.list)
			c.Assert(planapproval.Sign(c.Context(), plan, key), qt.IsNil)
			approval, err := planapproval.Verify(c.Context(), planapproval.VerifyOptions{
				PlanPath: plan, Plan: readPlan(c, plan), AllowedSigners: allowed, Signer: test.signer,
			})
			c.Assert(err, qt.IsNil)
			c.Assert(approval.Signer, qt.Equals, test.want)
		})
	}
}

func TestVerifyRefusesAmbiguousSigner(t *testing.T) {
	for _, test := range []struct {
		list, signer string
	}{
		{"*@example.com", ""},
		{"!eve@example.com,*@example.com", ""},
		{"*@example.com", "*@example.com"},
		{`"build bot,release bot"`, ""},
	} {
		t.Run(test.list+"/"+test.signer, func(t *testing.T) {
			c := qt.New(t)
			plan, key, allowed := approvalFixture(c, test.list)
			c.Assert(planapproval.Sign(c.Context(), plan, key), qt.IsNil)
			_, err := planapproval.Verify(c.Context(), planapproval.VerifyOptions{
				PlanPath: plan, Plan: readPlan(c, plan), AllowedSigners: allowed, Signer: test.signer,
			})
			c.Assert(err, qt.ErrorMatches, "(?s).*--signer.*")
		})
	}
}

func TestVerifyCertificateReportsItsPrincipal(t *testing.T) {
	c := qt.New(t)
	plan, key, _ := approvalFixture(c, "alice@example.com")
	_, ca, allowed := approvalFixture(c, "*@example.com cert-authority")
	out, err := exec.Command("ssh-keygen", "-q", "-s", ca, "-I", "review", "-n", "alice@example.com", "-V", "-5m:+5m", key+".pub").CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(planapproval.Sign(c.Context(), plan, key+"-cert.pub"), qt.IsNil)
	result, err := planapproval.Verify(c.Context(), planapproval.VerifyOptions{
		PlanPath: plan, Plan: readPlan(c, plan), AllowedSigners: allowed,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(result.Signer, qt.Equals, "alice@example.com")
}
