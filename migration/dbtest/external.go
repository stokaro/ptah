package dbtest

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"ptah.run/internal/processcapture"
)

// ErrExternalNotAuthorized is returned when a case contains an external step
// and the run did not authorize one.
//
// It is a load failure rather than a case failure, and it happens before any
// database is provisioned: a test directory that asks to run a program is a
// decision the operator makes, not a result the report describes.
var ErrExternalNotAuthorized = errors.New("external test step is not authorized")

// DefaultExternalTimeout bounds an external step that does not finish.
//
// A test runner that can hang forever on a program it started is a test runner
// that cannot be used unattended, and the bound is Ptah's rather than the
// document's: a test file cannot raise, lower, or remove it.
const DefaultExternalTimeout = 5 * time.Minute

// ExternalStep runs a program as a test step.
//
// The program is executed directly, never through a shell: Program is an
// argument vector whose first element is the executable, so a value containing
// spaces, quotes, semicolons or redirections is one argument rather than a
// command line. Nothing in a test file is interpreted as shell syntax.
//
// Running one is refused unless [Options.AllowExternalCommands] is set. The
// step names a program on the machine running the suite, which is a larger
// authority than the rest of a test file has, so it is granted rather than
// assumed.
type ExternalStep struct {
	// Program is the argument vector. The first element is the executable and
	// must be present; a relative name is resolved through PATH.
	Program []string `yaml:"program"`
	// WorkingDir is the directory the program runs in. Empty means the
	// process's own working directory.
	WorkingDir string `yaml:"working_dir"`
	// Output, when set, requires the program's combined output to equal this
	// value after surrounding whitespace is removed.
	Output *string `yaml:"output"`
	// Match, when set, requires the program's combined output to match this
	// unanchored regular expression.
	Match string `yaml:"match"`
}

// validate rejects a step that cannot run or whose expectation is ambiguous.
//
// Both refusals happen at load time, before any database exists, which is what
// keeps a malformed external step from provisioning one first.
func (e *ExternalStep) validate() error {
	if len(e.Program) == 0 || strings.TrimSpace(e.Program[0]) == "" {
		return fmt.Errorf("external requires a program to run")
	}
	if e.Output != nil && strings.TrimSpace(e.Match) != "" {
		return fmt.Errorf("external must set at most one of output or match, but both are set")
	}
	if strings.TrimSpace(e.Match) == "" {
		return nil
	}
	if _, err := regexp.Compile(e.Match); err != nil {
		return fmt.Errorf("external match %q is not a valid regular expression: %w", e.Match, err)
	}
	return nil
}

// runExternal executes the step's program and checks its expectation.
//
// The context bounds the run: cancellation reaches the process, and a step with
// no deadline of its own inherits [DefaultExternalTimeout] so an unattended
// suite cannot be held open by a program that never exits.
func (r *runner) runExternal(ctx context.Context, step *ExternalStep) (passed bool, detail string) {
	timeout := r.externalTimeout
	if timeout <= 0 {
		timeout = DefaultExternalTimeout
	}
	// The operator grants permission for the program through AllowExternalCommands.
	const limit = 1 << 20
	result, err := processcapture.Run(ctx, processcapture.Command{
		Args: step.Program, Dir: step.WorkingDir, Timeout: timeout,
		CombineOutput: true, RequireCompleteOutput: true, MaxStderr: limit,
	})
	if err != nil {
		if failure, ok := errors.AsType[*processcapture.Failure](err); ok {
			if failure.Kind == processcapture.FailureOutputLimit {
				return false, fmt.Sprintf("external %v failed: combined output exceeds the %d byte limit", step.Program, limit)
			}
			return false, fmt.Sprintf("external %v failed: %v: %s", step.Program, err, strings.TrimSpace(failure.Stderr))
		}
		return false, fmt.Sprintf("external %v failed: %v", step.Program, err)
	}
	return checkExternalOutput(step, strings.TrimSpace(result.Stderr))
}

// checkExternalOutput applies whichever expectation the step carries.
//
// A step with neither only asserts that the program exited successfully, which
// is the useful default for a fixture whose job is a side effect rather than a
// value.
func checkExternalOutput(step *ExternalStep, output string) (passed bool, detail string) {
	if step.Output != nil {
		expected := strings.TrimSpace(*step.Output)
		if output != expected {
			return false, fmt.Sprintf("expected external output %q, got %q", expected, output)
		}
		return true, fmt.Sprintf("external output %q", output)
	}
	if strings.TrimSpace(step.Match) != "" {
		pattern, err := regexp.Compile(step.Match)
		if err != nil {
			return false, fmt.Sprintf("external match %q is not a valid regular expression: %v", step.Match, err)
		}
		if !pattern.MatchString(output) {
			return false, fmt.Sprintf("expected external output %q to match %q", output, step.Match)
		}
		return true, fmt.Sprintf("external output matches %q", step.Match)
	}
	return true, "external ok"
}

// refuseExternalSteps reports the first external step in cases.
//
// The caller decides whether to ask: authorization is not a parameter here,
// because a helper that takes the answer and returns nil for one value of it is
// the caller's `if` moved somewhere a reader has to go looking for it.
//
// It runs over every case before the first is executed, so authorization is
// decided for the whole run rather than discovered when execution happens to
// reach the step -- a suite whose last case runs a program must not provision a
// database, apply a schema, and then refuse.
func refuseExternalSteps(cases []Case) error {
	for caseIndex := range cases {
		// Both slices, because a case holds its steps in two of them. The guard
		// walked only the body, so an external step in Cleanup ran a program
		// with no authorization at all -- measured, `AllowExternalCommands`
		// false and the program's side effect present afterwards. A case's
		// teardown is not a lesser place to run one from.
		if err := refuseExternalIn(cases[caseIndex].Name, "step", cases[caseIndex].Steps); err != nil {
			return err
		}
		if err := refuseExternalIn(cases[caseIndex].Name, "cleanup step", cases[caseIndex].Cleanup); err != nil {
			return err
		}
	}
	return nil
}

// refuseExternalIn reports the first external step among steps.
//
// The noun is a parameter so the refusal names which half of the case the step
// is in: an author told only "step 1" would go looking at the body.
func refuseExternalIn(caseName, noun string, steps []Step) error {
	for stepIndex := range steps {
		if steps[stepIndex].External == nil {
			continue
		}
		return fmt.Errorf(
			"%w: test case %q, %s %d runs %v; pass --allow-config-exec to authorize it",
			ErrExternalNotAuthorized,
			caseName,
			noun,
			stepIndex+1,
			steps[stepIndex].External.Program,
		)
	}
	return nil
}

// AllowExternalCommandsEnvVar names the older environment variable that
// authorizes external steps in the native test commands. They now ask the
// program policy that --allow-config-exec grants, and keep reading this name
// so a suite that sets it keeps working.
const AllowExternalCommandsEnvVar = "PTAH_ALLOW_EXTERNAL_TEST_COMMAND"
