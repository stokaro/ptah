package quickstart_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/quickstart"
)

// TestRenderScript_HappyPath pins the parts of the generated script that decide
// whether a failing step ends the run.
//
// Both shells need this and neither gets it for free: Bash needs `set -e`, and
// PowerShell's $ErrorActionPreference does not govern a native binary's exit
// status at all, so every step checks $LASTEXITCODE itself.
func TestRenderScript_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		shell        quickstart.Shell
		wantContains []string
	}{
		{
			name:  "bash",
			shell: quickstart.Bash,
			wantContains: []string{
				"set -euo pipefail\n",
				"cat >'schema.sql' <<'__ptah_quickstart_file__'\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n__ptah_quickstart_file__\n",
				"mkdir work && cd work\n",
				"printf '%s\\n' '__ptah_quickstart_step_1__'\n",
				"printf '%s\\n' '__ptah_quickstart_step_1__' >&2\n",
			},
		},
		{
			name:  "powershell",
			shell: quickstart.PowerShell,
			wantContains: []string{
				"$ErrorActionPreference = 'Stop'\n",
				"$PSNativeCommandUseErrorActionPreference = $false\n",
				"[System.IO.File]::WriteAllText($ptahQuickstartPath, @'\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n'@ + \"`n\")\n",
				"Set-Location work\n",
				"if ($null -ne $LASTEXITCODE -and $LASTEXITCODE -ne 0) { exit $LASTEXITCODE }\n",
				"Write-Output '__ptah_quickstart_step_1__'\n",
				"[Console]::Error.WriteLine('__ptah_quickstart_step_1__')\n",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			page := loadPage(c, optedInPage)
			found := program(c, page, test.shell)

			script, err := quickstart.RenderScript(found)

			c.Assert(err, qt.IsNil)
			for _, want := range test.wantContains {
				c.Assert(script, qt.Contains, want)
			}
		})
	}
}

// A PowerShell script holds the status of its last native command alone, so the
// check stands between the commands of a step as well as after it. Bash needs none:
// set -e ends the script at the first failure.
func TestRenderScript_ChecksEveryPtahCommandOfAStep(t *testing.T) {
	const check = "if ($null -ne $LASTEXITCODE -and $LASTEXITCODE -ne 0) { exit $LASTEXITCODE }\n"
	tests := []struct {
		name     string
		body     string
		exitCode int
		want     string
	}{
		{"two commands", "ptah a\nptah-compat b", 0, "\nptah a\n" + check + "ptah-compat b\n" + check},
		{"a setup line before the command", "New-Item x\nptah a", 0, "\nNew-Item x\nptah a\n" + check},
		{"a path that starts like the binary", "ptah a\nptahx b", 0, "\nptah a\nptahx b\n" + check},
		{"a declared status is compared once", "ptah a\nptah b", 2, "\nptah a\nptah b\nif ($LASTEXITCODE -ne 2) { exit 1 }\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			script, err := quickstart.RenderScript(&quickstart.Program{
				Shell:   quickstart.PowerShell,
				Actions: []quickstart.Action{{Kind: quickstart.ActionStep, Body: test.body, ExitCode: test.exitCode}},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(script, qt.Contains, test.want)
		})
	}
}

// TestRenderScript_FailurePath refuses a file whose own contents would close
// the here-document early. Emitting it anyway would run the rest of the file as
// shell commands.
func TestRenderScript_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		shell   quickstart.Shell
		body    string
		wantErr string
	}{
		{
			name:    "bash here-document terminator",
			shell:   quickstart.Bash,
			body:    "SELECT 1;\n__ptah_quickstart_file__\nSELECT 2;",
			wantErr: `file schema.sql contains the here-document terminator __ptah_quickstart_file__ on a line of its own`,
		},
		{
			name:    "powershell here-string terminator",
			shell:   quickstart.PowerShell,
			body:    "SELECT 1;\n'@\nSELECT 2;",
			wantErr: `file schema.sql contains the here-string terminator '@ on a line of its own`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			found := &quickstart.Program{
				Shell: test.shell,
				Actions: []quickstart.Action{
					{Kind: quickstart.ActionFile, Line: 1, Path: "schema.sql", Body: test.body},
				},
			}

			script, err := quickstart.RenderScript(found)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(script, qt.Equals, "")
		})
	}
}

// A step the page declared with `exits=` leaves its status in $LASTEXITCODE,
// and the next step inherits it unless the script clears it. A PowerShell step
// built only from cmdlets never sets the variable, so the zero-exit check that
// follows it reads the earlier step's status and ends a passing run with it.
//
// Bash has no equivalent: every step there is a command, and `set -e` reads
// that command's own status.
func TestRenderScript_ClearsADeclaredExitStatusForTheNextStep(t *testing.T) {
	tests := []struct {
		name     string
		shell    quickstart.Shell
		exitCode int
		want     string
		present  bool
	}{
		{name: "powershell after a declared failure", shell: quickstart.PowerShell, exitCode: 2, want: "$global:LASTEXITCODE = 0\n", present: true},
		{name: "powershell after a normal step", shell: quickstart.PowerShell, exitCode: 0, want: "$global:LASTEXITCODE = 0\n", present: false},
		{name: "bash after a declared failure", shell: quickstart.Bash, exitCode: 2, want: "LASTEXITCODE", present: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			program := &quickstart.Program{
				Shell: test.shell,
				Actions: []quickstart.Action{
					{Kind: quickstart.ActionStep, Body: "ptah version", ExitCode: test.exitCode},
				},
			}
			script, err := quickstart.RenderScript(program)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Contains(script, test.want), qt.Equals, test.present,
				qt.Commentf("script:\n%s", script))
		})
	}
}
