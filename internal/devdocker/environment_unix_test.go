//go:build !windows

package devdocker_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devdocker"
)

// dockerClient is a docker client that starts nothing. For `run` and `build`
// it writes its arguments, one in a line, and what the container or the build
// receives: the variables of --env-file, and the variables --env and
// --build-arg name, read from the environment of the client.
const dockerClient = `#!/bin/sh
case "$1" in
context) echo unix:///var/run/docker.sock; exit 0 ;;
port) echo 127.0.0.1:32768; exit 0 ;;
esac
printf '%s\n' "$@" > "$RECORD/arguments"
: > "$RECORD/received"
while [ $# -gt 0 ]; do
  case "$1" in
  --env-file)
    ls -l "$2" | cut -c1-10 > "$RECORD/mode"
    cat "$2" >> "$RECORD/received" ;;
  --env | --build-arg)
    case "$2" in
    *=*) printf '%s\n' "$2" >> "$RECORD/received" ;;
    *) printf '%s=%s\n' "$2" "$(printenv "$2")" >> "$RECORD/received" ;;
    esac ;;
  esac
  shift
done
printf '%s\n' "$DOCKER_HOST" > "$RECORD/host"
`

// recordDocker puts dockerClient on PATH and returns the directory it writes to.
func recordDocker(c *qt.C) string {
	c.Helper()
	bin, record := c.TempDir(), c.TempDir()
	client := filepath.Join(bin, "docker")
	c.Assert(os.WriteFile(client, []byte(dockerClient), 0o600), qt.IsNil)
	c.Assert(os.Chmod(client, 0o700), qt.IsNil) // #nosec G302 -- the client has to be executable
	c.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	c.Setenv("RECORD", record)
	c.Setenv("TMPDIR", c.TempDir())
	c.Setenv("DOCKER_HOST", "")
	return record
}

func recorded(c *qt.C, record, name string) string {
	c.Helper()
	content, err := os.ReadFile(filepath.Join(record, name))
	c.Assert(err, qt.IsNil)
	return string(content)
}

// The container receives every variable, and no value stands in the arguments
// of the client. A variable the client reads for itself reaches the container
// through a file, so the client keeps its own setting.
func TestDockerCLIStart_KeepsValuesOutOfTheArguments(t *testing.T) {
	c := qt.New(t)
	record := recordDocker(c)

	address, err := devdocker.DockerCLI{}.Start(c.Context(), "ptah-dev-1", "postgres:17", "5432", []string{
		"LICENSE_WORD=s3cr%et/p@ss word#1",
		"PG_WORD=a='b'\"$HOME\"",
		"DOCKER_HOST=tcp://user:" + "s3cr3t@inner:2375",
		"https_proxy=http://user:" + "s3cr3t@proxy:3128",
		"EMPTY=",
	})

	c.Assert(err, qt.IsNil)
	c.Assert(address, qt.Equals, "127.0.0.1:32768")
	received := strings.Split(strings.TrimSpace(recorded(c, record, "received")), "\n")
	c.Assert(received, qt.ContentEquals, []string{
		"LICENSE_WORD=s3cr%et/p@ss word#1",
		"PG_WORD=a='b'\"$HOME\"",
		"DOCKER_HOST=tcp://user:" + "s3cr3t@inner:2375",
		"https_proxy=http://user:" + "s3cr3t@proxy:3128",
		"EMPTY=",
	})
	arguments := recorded(c, record, "arguments")
	c.Assert(arguments, qt.Contains, "--env\nLICENSE_WORD\n")
	c.Assert(arguments, qt.Not(qt.Contains), "s3cr")
	c.Assert(recorded(c, record, "host"), qt.Equals, "\n")
	c.Assert(recorded(c, record, "mode"), qt.Equals, "-rw-------\n")
	left, err := os.ReadDir(os.Getenv("TMPDIR"))
	c.Assert(err, qt.IsNil)
	c.Assert(left, qt.HasLen, 0)
}

func TestDockerCLIStart_RefusesAnEntryWithoutItsValue(t *testing.T) {
	tests := []struct {
		name    string
		entry   string
		wantErr string
	}{
		{name: "no name", entry: "=s3cr%et/p@ss", wantErr: "entry 2 of the container environment names no variable; write it as NAME=value"},
		{
			name: "a line break the file cannot hold", entry: "PATH=/bin\ns3cr%et",
			wantErr: "the value of PATH in the container environment holds a line break or is not valid UTF-8, .*",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			record := recordDocker(c)

			_, err := devdocker.DockerCLI{}.Start(c.Context(), "ptah-dev-1", "postgres:17", "5432", []string{"A=1", test.entry})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.Not(qt.ErrorMatches), "(?s).*s3cr.*")
			_, err = os.Stat(filepath.Join(record, "arguments"))
			c.Assert(err, qt.ErrorIs, os.ErrNotExist)
		})
	}
}

func TestDockerCLIBuild_KeepsValuesOutOfTheArguments(t *testing.T) {
	c := qt.New(t)
	record := recordDocker(c)

	err := devdocker.DockerCLI{}.Build(c.Context(), "ptah-dev:1", devdocker.Build{
		Context: ".",
		Args: map[string]string{
			"REGISTRY_WORD": "s3cr%et/p@ss word", "HTTP_PROXY": "http://user:" + "s3cr3t@proxy:3128", "BUILDKIT_INLINE_CACHE": "1",
		},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(recorded(c, record, "received"), qt.Equals,
		"BUILDKIT_INLINE_CACHE=1\nHTTP_PROXY=http://user:"+"s3cr3t@proxy:3128\nREGISTRY_WORD=s3cr%et/p@ss word\n")
	c.Assert(recorded(c, record, "arguments"), qt.Equals,
		"build\n--quiet\n--tag\nptah-dev:1\n--build-arg\nBUILDKIT_INLINE_CACHE\n--build-arg\nHTTP_PROXY\n--build-arg\nREGISTRY_WORD\n.\n")
}

func TestDockerCLIBuild_RefusesAnArgumentThatIsASettingOfTheClient(t *testing.T) {
	c := qt.New(t)
	recordDocker(c)

	err := devdocker.DockerCLI{}.Build(c.Context(), "ptah-dev:1", devdocker.Build{
		Context: ".", Args: map[string]string{"DOCKER_HOST": "tcp://user:" + "s3cr3t@inner:2375"},
	})

	c.Assert(err, qt.ErrorMatches, "the build argument DOCKER_HOST is a setting of the docker client itself, .*; rename the argument in the Dockerfile")
	c.Assert(err, qt.Not(qt.ErrorMatches), ".*s3cr.*")
}
