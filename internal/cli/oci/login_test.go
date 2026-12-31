package oci_test

import (
	"bytes"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/oci"
)

// runOCI executes the oci command tree with a scripted stdin and returns
// everything it wrote.
func runOCI(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()

	cmd := oci.NewCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetIn(strings.NewReader(stdin))
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

// The login and logout verbs exist and carry the flags the flow needs.
//
// Their absence was the defect: `ptah oci login` answered "unexpected
// positional arguments", and on a machine without Docker there was no supported
// way to authenticate at all (stokaro/ptah#2241).
func TestCommandTree_CarriesLoginAndLogout(t *testing.T) {
	c := qt.New(t)
	cmd := oci.NewCommand()

	login, _, err := cmd.Find([]string{"login"})
	c.Assert(err, qt.IsNil)
	c.Assert(login.CommandPath(), qt.Equals, "oci login")
	c.Assert(login.Flag("username"), qt.IsNotNil)
	c.Assert(login.Flag("password-stdin"), qt.IsNotNil)
	c.Assert(login.Flag("plain-http"), qt.IsNotNil)

	logout, _, err := cmd.Find([]string{"logout"})
	c.Assert(err, qt.IsNil)
	c.Assert(logout.CommandPath(), qt.Equals, "oci logout")
}

// There is no --password flag, and there must never be one.
//
// A credential passed on a command line lands in shell history and in the
// process list of every user on the machine. That rule is why Ptah had no login
// verb; the verb keeps the rule rather than trading it away.
func TestLogin_HasNoPasswordFlag(t *testing.T) {
	c := qt.New(t)
	cmd := oci.NewCommand()
	login, _, err := cmd.Find([]string{"login"})
	c.Assert(err, qt.IsNil)

	c.Assert(login.Flag("password"), qt.IsNil)
	c.Assert(login.Flag("pass"), qt.IsNil)
	c.Assert(login.Flag("secret"), qt.IsNil)
}

// --password-stdin without a username is refused before anything is read.
//
// Reading the password first and then failing would consume a secret from a
// pipe to report a usage error.
func TestLogin_PasswordStdinRequiresAUsername(t *testing.T) {
	c := qt.New(t)

	out, err := runOCI(t, "secret", "login", "registry.invalid", "--password-stdin")

	c.Assert(err, qt.ErrorMatches, `.*--password-stdin requires --username.*`)
	c.Assert(out, qt.Not(qt.Contains), "secret")
}

// An empty password is refused rather than sent to the registry.
func TestLogin_RefusesAnEmptyPassword(t *testing.T) {
	c := qt.New(t)

	_, err := runOCI(t, "\n", "login", "registry.invalid", "--username", "u")

	c.Assert(err, qt.IsNotNil)
}

// The secret never reaches the output, on the failure path as well as the
// success one.
//
// The failure path is the one worth pinning: an error that quoted what it had
// just read would put the password in the terminal, in CI logs, and in whatever
// collects them.
func TestLogin_NeverEchoesTheSecret(t *testing.T) {
	c := qt.New(t)

	out, err := runOCI(t, "hunter2", "login", "registry.invalid",
		"--username", "u", "--password-stdin", "--plain-http")

	c.Assert(err, qt.IsNotNil)
	c.Assert(out, qt.Not(qt.Contains), "hunter2")
	c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2")
}

func TestLogin_RejectsUnknownStoreBeforeReadingPassword(t *testing.T) {
	c := qt.New(t)
	c.Setenv("PTAH_OCI_CREDENTIAL_STORE", "files")
	out, err := runOCI(t, "", "login", "registry.invalid", "--username", "u", "--password-stdin")
	c.Assert(err, qt.ErrorMatches, ".*PTAH_OCI_CREDENTIAL_STORE.*file.*")
	c.Assert(out, qt.Not(qt.Contains), "Password:")
}

func TestLogin_UsesRegistryTLSSettings(t *testing.T) {
	c := qt.New(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	dir := t.TempDir()
	cert := filepath.Join(dir, "ca.pem")
	c.Assert(os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600), qt.IsNil)
	config := filepath.Join(dir, "config.json")
	c.Setenv("PTAH_OCI_CONFIG", config)
	c.Setenv("PTAH_OCI_CREDENTIAL_STORE", "file")
	c.Setenv("PTAH_OCI_CA_FILE", "")
	c.Setenv("PTAH_OCI_CLIENT_CERT", "")
	c.Setenv("PTAH_OCI_CLIENT_KEY", "")
	login := func() error {
		_, err := runOCI(t, "p", "login", strings.TrimPrefix(server.URL, "https://"), "--username", "u", "--password-stdin")
		return err
	}
	c.Assert(login(), qt.ErrorMatches, "(?s).*contact the registry.*")
	c.Setenv("PTAH_OCI_CA_FILE", cert)
	c.Setenv("PTAH_OCI_CLIENT_CERT", cert)
	c.Assert(login(), qt.ErrorMatches, ".*PTAH_OCI_CLIENT_KEY.*")
	_, err := os.Stat(config)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	c.Setenv("PTAH_OCI_CLIENT_CERT", "")
	c.Assert(login(), qt.IsNil)
	_, err = os.Stat(config)
	c.Assert(err, qt.IsNil)
}

// registryRecordingCredentials starts a registry that accepts any credential. It
// returns the address and the credentials the registry has seen.
func registryRecordingCredentials(c *qt.C) (address string, seen *[]string) {
	c.Helper()
	seen = new([]string)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, given := r.BasicAuth()
		if !given {
			w.Header().Set("WWW-Authenticate", `Basic realm="registry"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		*seen = append(*seen, username+"|"+password)
	}))
	c.Cleanup(server.Close)
	c.Setenv("PTAH_OCI_CONFIG", filepath.Join(c.TempDir(), "config.json"))
	c.Setenv("PTAH_OCI_CREDENTIAL_STORE", "file")
	return strings.TrimPrefix(server.URL, "http://"), seen
}

// TestLogin_SendsTheWholeLine gives the same credential in every way the
// command takes one, and reads it back from the registry.
func TestLogin_SendsTheWholeLine(t *testing.T) {
	tests := []struct {
		name  string
		stdin string
		args  []string
		want  string
	}{
		{name: "both prompts", stdin: "my user\nmy pass\n", want: "my user|my pass"},
		{name: "both prompts, Windows line endings", stdin: "my user\r\nmy pass\r\n", want: "my user|my pass"},
		{name: "the password prompt", stdin: "my pass\n", args: []string{"--username", "my user"}, want: "my user|my pass"},
		{name: "no line ending", stdin: " my pass ", args: []string{"--username", "u"}, want: "u| my pass "},
		{name: "the whole input", stdin: " my pass \n", args: []string{"--username", "u", "--password-stdin"}, want: "u| my pass "},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			address, seen := registryRecordingCredentials(c)

			out, err := runOCI(t, test.stdin, append([]string{"login", address, "--plain-http"}, test.args...)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(*seen, qt.DeepEquals, []string{test.want})
			c.Assert(out, qt.Not(qt.Contains), "my pass")
		})
	}
}

func TestLogin_RequiresBothValues(t *testing.T) {
	tests := []struct{ name, stdin, want string }{
		{name: "nothing to read", want: "a username is required"},
		{name: "an empty username", stdin: "  \npass\n", want: "a username is required"},
		{name: "no password line", stdin: "user\n", want: "a password is required"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			address, seen := registryRecordingCredentials(c)

			_, err := runOCI(t, test.stdin, "login", address, "--plain-http")

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(*seen, qt.HasLen, 0)
		})
	}
}
