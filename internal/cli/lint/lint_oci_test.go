package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/exitcode"
	cmdlint "ptah.run/internal/cli/lint"
)

func TestNewLintCommand_OCIFlags(t *testing.T) {
	c := qt.New(t)

	cmd := cmdlint.NewLintCommand()

	c.Assert(cmd.Flags().Lookup("attach"), qt.IsNotNil)
	c.Assert(cmd.Flags().Lookup("plain-http"), qt.IsNotNil)
}

func TestRunLint_AttachRejectsLocalInput(t *testing.T) {
	c := qt.New(t)

	stdout, stderr, err := execute("--migrations-dir", "testdata/clean", "--attach", "--format", "json")

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "error: ")
	c.Assert(stdout, qt.Contains, `"message":"--attach requires an OCI migration source"`)
}

func TestRunLint_AttachRejectsObjectStorageInput(t *testing.T) {
	c := qt.New(t)

	stdout, stderr, err := execute("--migrations-dir", "s3://bucket/app:prod?region=us-east-1", "--attach", "--format", "json")

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "error: ")
	c.Assert(stdout, qt.Contains, `"message":"--attach requires an OCI migration source: s3://bucket/app:prod?region=us-east-1 is in object storage, which keeps no referrers"`)
}

func TestRunLint_GitBaseRejectsObjectStorageInput(t *testing.T) {
	c := qt.New(t)

	stdout, stderr, err := execute("--migrations-dir", "s3://bucket/app:prod?region=us-east-1", "--git-base", "main", "--format", "json")

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "error: ")
	c.Assert(stdout, qt.Contains, `"message":"--git-base is not supported with OCI migration sources"`)
}

func TestRunLint_OCIInputValidation(t *testing.T) {
	c := qt.New(t)

	stdout, stderr, err := execute("--migrations-dir", "oci://", "--plain-http", "--format", "json")

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stdout, qt.Contains, "invalid OCI reference")
	c.Assert(stderr, qt.Contains, "error: ")
}

func TestRunLint_OCIInputRejectsGitBase(t *testing.T) {
	c := qt.New(t)

	stdout, stderr, err := execute(
		"--migrations-dir",
		"oci://registry.example/acme/migrations:latest",
		"--git-base",
		"main",
		"--format",
		"json",
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "error: ")
	c.Assert(stdout, qt.Contains, `"message":"--git-base is not supported with OCI migration sources"`)
}
