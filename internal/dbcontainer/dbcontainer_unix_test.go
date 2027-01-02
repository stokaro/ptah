//go:build !windows

package dbcontainer_test

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbcontainer"
)

// dockerClient is a docker client whose daemon holds the containers that are
// files of $CONTAINERS. A file has the word that finds the container, which is
// its name or the start of its ID, and holds what an inspect prints. A `run`
// fails, and where $TAKEN is set another process takes the name just before it.
const dockerClient = `#!/bin/sh
printf '%s\n' "$*" >> "$CALLS"
for name; do :; done
case "$1" in
info) exit 0 ;;
context) echo unix:///var/run/docker.sock; exit 0 ;;
container)
  [ -f "$CONTAINERS/$name" ] || { echo "Error response from daemon: No such container: $name" >&2; exit 1; }
  cat "$CONTAINERS/$name" ;;
run)
  while [ "$1" != --name ]; do shift; done
  [ -z "$TAKEN" ] || echo "{\"id\":\"0ther\",\"name\":\"/$2\",\"labels\":{\"ptah-database\":\"$2.ANOTHERANOTHERANOTHERANOTHE\"}}" > "$CONTAINERS/$2"
  echo "docker: Error response from daemon: the start was refused" >&2
  exit 125 ;;
rm) rm "$(grep -l "\"id\":\"$name\"" "$CONTAINERS"/*)" ;;
esac
`

// daemon puts dockerClient on PATH and returns the directory of its containers
// and the file that lists the calls.
func daemon(c *qt.C) (containers, calls string) {
	c.Helper()
	bin, containers := c.TempDir(), c.TempDir()
	calls = filepath.Join(c.TempDir(), "calls")
	client := filepath.Join(bin, "docker")
	c.Assert(os.WriteFile(client, []byte(dockerClient), 0o600), qt.IsNil)
	c.Assert(os.Chmod(client, 0o700), qt.IsNil) // #nosec G302 -- the client has to be executable
	c.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	c.Setenv("CONTAINERS", containers)
	c.Setenv("CALLS", calls)
	c.Setenv("TAKEN", "")
	c.Setenv("DOCKER_HOST", "")
	return containers, calls
}

// container adds the container name with the given ID and labels, which word
// finds, and returns its file.
func container(c *qt.C, containers, word, id, name, labels string) string {
	c.Helper()
	path := filepath.Join(containers, word)
	c.Assert(os.WriteFile(path, []byte(`{"id":"`+id+`","name":"/`+name+`","labels":`+labels+`}`), 0o600), qt.IsNil)
	return path
}

// startLabels are the labels of a container that a start gave the name.
func startLabels(name string) string {
	return `{"ptah-database":"` + name + `.ABCDEFGHIJKLMNOPQRSTUVWXYZ"}`
}

// A name that is taken belongs to another database, whoever started it. No
// container is started or removed.
func TestStart_RefusesATakenName(t *testing.T) {
	tests := []struct {
		name   string
		labels string
	}{
		{name: "a database started by name", labels: startLabels("my-db")},
		{name: "a container of another tool", labels: `null`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			containers, calls := daemon(c)
			path := container(c, containers, "my-db", "7f7a1436", "my-db", test.labels)

			started, err := dbcontainer.Start(c.Context(), "docker://postgres/17/app", "my-db")

			c.Assert(err, qt.ErrorMatches, "a container named my-db exists, and its database is left as it is; .*")
			c.Assert(started, qt.Equals, "")
			c.Assert(path, qt.Satisfies, exists)
			c.Assert(read(c, calls), qt.Not(qt.Contains), "run ")
		})
	}
}

// Another process takes the name between the check and the start. Cleaning up
// after the failed start leaves the container of that process.
func TestStart_LeavesTheContainerThatTookTheName(t *testing.T) {
	c := qt.New(t)
	containers, calls := daemon(c)
	c.Setenv("TAKEN", "1")

	_, err := dbcontainer.Start(c.Context(), "docker://postgres/17/app", "my-db")

	c.Assert(err, qt.ErrorMatches, "start dev database container from postgres:17: .*the start was refused.*")
	c.Assert(filepath.Join(containers, "my-db"), qt.Satisfies, exists)
	c.Assert(read(c, calls), qt.Contains, " --label ptah-database=my-db.")
	c.Assert(read(c, calls), qt.Not(qt.Contains), "rm ")
}

// The daemon finds a container by the start of its ID as well. That one has
// another name, so the name is free.
func TestStart_TakesANameThatStartsAnID(t *testing.T) {
	c := qt.New(t)
	containers, calls := daemon(c)
	path := container(c, containers, "7f7a1436", "7f7a1436c0de", "web", "null")

	_, err := dbcontainer.Start(c.Context(), "docker://postgres/17/app", "7f7a1436")

	c.Assert(err, qt.ErrorMatches, "start dev database container from postgres:17: .*the start was refused.*")
	c.Assert(read(c, calls), qt.Contains, "--name 7f7a1436 ")
	c.Assert(read(c, calls), qt.Not(qt.Contains), "rm ")
	c.Assert(path, qt.Satisfies, exists)
}

// A daemon on another machine opens the port on every interface, and for as long
// as the container runs, which is longer than the start.
func TestStart_WarnsAboutARemoteDaemon(t *testing.T) {
	c := qt.New(t)
	daemon(c)
	c.Setenv("DOCKER_HOST", "tcp://db.example:2375")
	var log bytes.Buffer
	previous := slog.Default()
	c.Cleanup(func() { slog.SetDefault(previous) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))

	_, err := dbcontainer.Start(c.Context(), "docker://postgres/17/app", "my-db")

	c.Assert(err, qt.ErrorMatches, ".*the start was refused.*")
	c.Assert(log.String(), qt.Contains, "the database is published on every interface of that host while its container runs")
}

// The checks that need no daemon come first.
func TestStart_FailurePath(t *testing.T) {
	tests := []struct {
		name, url, container, want string
	}{
		{name: "no name", url: "docker://postgres/17/app", want: "--name is required.*"},
		{name: "a name that is an option", url: "docker://postgres/17/app", container: "--all", want: `container name "--all" does not match .*`},
		{name: "a path", url: "docker://postgres/17/app", container: "a/b", want: `container name "a/b" does not match .*`},
		{name: "a server", url: "postgres://localhost/app", container: "my-db", want: ".*docker.*"},
		{name: "an unknown image", url: "docker://sqlite/3/app", container: "my-db", want: ".*sqlite.*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("PATH", "")

			started, err := dbcontainer.Start(c.Context(), test.url, test.container)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(started, qt.Equals, "")
		})
	}
}

func TestStop_HappyPath(t *testing.T) {
	c := qt.New(t)
	containers, calls := daemon(c)
	path := container(c, containers, "my.db", "7f7a1436c0de", "my.db", startLabels("my.db"))

	c.Assert(dbcontainer.Stop(c.Context(), "my.db"), qt.IsNil)
	c.Assert(path, qt.Not(qt.Satisfies), exists)
	c.Assert(read(c, calls), qt.Contains, "rm --force --volumes 7f7a1436c0de\n")
}

func TestStop_FailurePath(t *testing.T) {
	tests := []struct {
		name, container, want string
	}{
		{name: "a container of another tool", container: "web", want: "container web is not a database that Ptah started by name, .*"},
		{name: "a dev database of a run", container: "ptah-dev-1", want: "container ptah-dev-1 is not a database .*"},
		{name: "a label written by hand", container: "labeled", want: "container labeled is not a database .*"},
		{name: "a label copied from another container", container: "copied", want: "container copied is not a database .*"},
		{name: "the start of an ID", container: "7f7a1436", want: "no container is named 7f7a1436"},
		{name: "no such container", container: "my-db", want: "no container is named my-db"},
		{name: "no name", want: "--name is required.*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			containers, calls := daemon(c)
			container(c, containers, "web", "1", "web", `{"app":"web"}`)
			container(c, containers, "ptah-dev-1", "2", "ptah-dev-1", `{"ptah-dev":"RUN"}`)
			container(c, containers, "labeled", "3", "labeled", `{"ptah-database":"1"}`)
			container(c, containers, "copied", "4", "copied", startLabels("another"))
			container(c, containers, "7f7a1436", "7f7a1436c0de", "another", startLabels("another"))

			c.Assert(dbcontainer.Stop(c.Context(), test.container), qt.ErrorMatches, test.want)
			c.Assert(read(c, calls), qt.Not(qt.Contains), "rm ")
		})
	}
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// read returns the content of path, or nothing for a file nobody wrote.
func read(c *qt.C, path string) string {
	c.Helper()
	content, err := os.ReadFile(path) // #nosec G304 -- the test names the file
	c.Assert(err == nil || os.IsNotExist(err), qt.IsTrue, qt.Commentf("%v", err))
	return string(content)
}
