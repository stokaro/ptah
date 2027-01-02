package dbcontainer_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
)

// No row needs a container runtime: each one is refused from what it says.
func TestDBStartAndStop_FailurePath(t *testing.T) {
	c := qt.New(t)
	project := filepath.Join(c.TempDir(), "atlas.hcl")
	c.Assert(os.WriteFile(project, []byte(`
docker "postgres" "dev" {
  image = "postgres:17"
}
env "block" {
  dev = docker.postgres.dev.url
}
env "server" {
  dev = "postgres://localhost:5432/app"
}
env "none" {
  url = "postgres://localhost:5432/app"
}
`), 0o600), qt.IsNil)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "nothing", args: []string{"start"}, want: "--docker-url, or an --env with a dev URL, is required"},
		{name: "no container name", args: []string{"start", "--docker-url", "docker://postgres/17/app"}, want: "--name is required.*"},
		{name: "the block of an env without a name", args: []string{"start", "--config", project, "--env", "block"}, want: "--name is required.*"},
		{name: "an env on a server", args: []string{"start", "--config", project, "--env", "server", "--name", "my-db"}, want: ".*docker.*"},
		{name: "an env without a dev database", args: []string{"start", "--config", project, "--env", "none", "--name", "my-db"}, want: "--docker-url, or an --env .*"},
		{name: "stop without a name", args: []string{"stop"}, want: "--name is required.*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := root.NewRootCommand()
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&bytes.Buffer{})
			cmd.SetArgs(append([]string{"db"}, test.args...))

			c.Assert(cmd.Execute(), qt.ErrorMatches, test.want)
			c.Assert(out.String(), qt.Equals, "")
		})
	}
}
