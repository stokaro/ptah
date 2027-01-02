//go:build integration

package integration_test

import (
	"bytes"
	"crypto/rand"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/clirun"
	"ptah.run/internal/devdocker"
)

// namedDatabaseProject builds its image, so a run that discards its dev
// database and a container that stays use one image tag.
const namedDatabaseProject = `docker "postgres" "dev" {
  image    = "%IMAGE%"
  database = "app"
  schema   = "public"
  build {
    context           = "."
    dockerfile_inline = <<DOCKERFILE
FROM postgres:16-alpine
%FILL%
DOCKERFILE
  }
  baseline = <<SQL
CREATE TABLE from_baseline (id int);
SQL
}

env "local" {
  dev = docker.postgres.dev.url
}
`

func writeNamedDatabaseProject(c *qt.C, image, fill string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "atlas.hcl")
	content := strings.NewReplacer("%IMAGE%", image, "%FILL%", fill).Replace(namedDatabaseProject)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// runNamedDatabase returns the two streams apart: a script keeps what standard
// output holds.
func runNamedDatabase(c *qt.C, args ...string) (stdout, stderr string, err error) {
	c.Helper()
	cmd := root.NewRootCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(append([]string{"db"}, args...))
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

// namedContainer draws a container name and removes the container on the way
// out, whatever the test left.
func namedContainer(c *qt.C) string {
	c.Helper()
	name := "ptah-named-" + strings.ToLower(rand.Text())
	c.Cleanup(func() {
		// #nosec G204 -- the name is drawn above.
		_ = exec.Command("docker", "rm", "--force", "--volumes", name).Run()
	})
	return name
}

func containerCount(c *qt.C, name string) int {
	c.Helper()
	// #nosec G204 -- the name is drawn by namedContainer.
	out, err := exec.Command("docker", "ps", "--all", "--quiet", "--filter", "name=^"+name+"$").Output()
	c.Assert(err, qt.IsNil)
	return len(strings.Fields(string(out)))
}

func namedImage(c *qt.C) string {
	c.Helper()
	image := "ptah-named-image:" + strings.ToLower(rand.Text())
	c.Cleanup(func() {
		// #nosec G204 -- the tag is drawn above.
		_ = exec.Command("docker", "image", "rm", image).Run()
	})
	return image
}

func TestNamedDatabase_StartsFromADockerBlockAndKeepsItsData(t *testing.T) {
	c := qt.New(t)
	name, image := namedContainer(c), namedImage(c)
	project := writeNamedDatabaseProject(c, image, "")
	discarded := devDockerCensus(c)
	start := []string{"start", "--config", project, "--env", "local", "--name", name}

	stdout, stderr, err := runNamedDatabase(c, start...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	address, err := url.Parse(strings.TrimSuffix(stdout, "\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(address.Path, qt.Equals, "/app")
	c.Assert(address.Query().Get("search_path"), qt.Equals, "public")
	// The documented command that removes leftover dev databases finds it not.
	c.Assert(devDockerCensus(c), qt.DeepEquals, discarded)

	conn, err := dbschema.ConnectToDatabase(t.Context(), address.String())
	c.Assert(err, qt.IsNil)
	defer conn.Close()
	_, err = conn.ExecContext(t.Context(), "INSERT INTO from_baseline VALUES (7)")
	c.Assert(err, qt.IsNil)

	// A run that discards its own container of this block removes the tag, and
	// this container runs from it.
	c.Assert(devdocker.DockerCLI{}.RemoveImage(t.Context(), image), qt.IsNil)

	stdout, _, err = runNamedDatabase(c, start...)
	c.Assert(err, qt.ErrorMatches, "a container named "+name+" exists, and its database is left as it is; .*")
	c.Assert(stdout, qt.Equals, "")
	var id int
	c.Assert(conn.QueryRowContext(t.Context(), "SELECT id FROM from_baseline").Scan(&id), qt.IsNil)
	c.Assert(id, qt.Equals, 7)

	stdout, stderr, err = runNamedDatabase(c, "stop", "--name", name)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Equals, "")
	c.Assert(containerCount(c, name), qt.Equals, 0)
}

// The reader of the URL is gone when the start writes it, as in
// `ptah db start ... | true`. Nobody has the password then, so the container goes.
func TestNamedDatabase_IsRemovedWhereItsURLCannotBeWritten(t *testing.T) {
	c := qt.New(t)
	name := namedContainer(c)
	reader, writer, err := os.Pipe()
	c.Assert(err, qt.IsNil)
	c.Assert(reader.Close(), qt.IsNil)
	defer writer.Close()
	// #nosec G204 -- the test builds the binary and draws the name.
	start := exec.CommandContext(t.Context(), clirun.Build(c, clirun.Ptah), "db", "start", "--docker-url", devDockerTestURL, "--name", name)
	var stderr bytes.Buffer
	start.Stdout, start.Stderr = writer, &stderr

	err = start.Run()

	c.Assert(err, qt.ErrorMatches, "exit status 2")
	c.Assert(stderr.String(), qt.Contains, "error: write the URL: ")
	c.Assert(containerCount(c, name), qt.Equals, 0)
}

// The image creates a table, so the baseline would run over objects that the
// project did not declare.
func TestNamedDatabase_RefusesAnImageThatFillsTheDatabase(t *testing.T) {
	c := qt.New(t)
	name := namedContainer(c)
	project := writeNamedDatabaseProject(c, namedImage(c),
		"RUN echo 'CREATE TABLE shipped (id int);' > /docker-entrypoint-initdb.d/shipped.sql")

	stdout, _, err := runNamedDatabase(c, "start", "--config", project, "--env", "local", "--name", name)

	c.Assert(err, qt.ErrorMatches, `the container did not start with an empty database: .*found table "shipped".*`)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(containerCount(c, name), qt.Equals, 0)
}

func TestCompatToolDocker(t *testing.T) {
	c := qt.New(t)
	name := namedContainer(c)
	run := func(policy atlascompatpolicy.Policy, args ...string) (string, error) {
		cmd := atlas.NewCompatCommandWithPolicy("atlas", policy)
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetArgs(append([]string{"tool", "docker"}, args...))
		err := cmd.Execute()
		return out.String(), err
	}

	_, err := run(atlascompatpolicy.StrictCE(), "--url", devDockerTestURL, "--name", name)
	c.Assert(err, qt.ErrorMatches, `(?s)unknown command "tool" for "atlas".*`)

	stdout, err := run(atlascompatpolicy.Full(), "--url", devDockerTestURL+"?search_path=public", "--name", name)
	c.Assert(err, qt.IsNil)
	conn, err := dbschema.ConnectToDatabase(t.Context(), strings.TrimSuffix(stdout, "\n"))
	c.Assert(err, qt.IsNil)
	c.Assert(conn.Close(), qt.IsNil)

	_, err = run(atlascompatpolicy.Full(), "kill", "--name", name)
	c.Assert(err, qt.IsNil)
	c.Assert(containerCount(c, name), qt.Equals, 0)
}
