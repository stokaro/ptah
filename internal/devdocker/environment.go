package devdocker

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"unicode/utf8"
)

// This file hands the docker client the values of a container's environment and
// of the build arguments. A value never stands in the client's arguments: every
// user of the machine can read the command line of a process, and the values
// hold the password of the dev database and what the operator wrote in a
// `docker` block. The client takes a value from its own environment instead
// when it is given the name alone, and the environment of a process is readable
// by its owner only.

// clientNames are the variables that the docker client, or a program it starts
// such as ssh, reads for itself. Setting one of them to the value a container
// is to receive would change the daemon the client talks to, or stop it from
// starting. Names are compared in upper case: the proxy variables are read in
// both spellings, and Windows does not tell the cases apart.
var clientNames = map[string]bool{
	"APPDATA": true, "COMSPEC": true, "HOME": true, "HOMEDRIVE": true, "HOMEPATH": true, "LOCALAPPDATA": true, "PATH": true,
	"PATHEXT": true, "PROGRAMDATA": true, "PROGRAMFILES": true, "SSH_AUTH_SOCK": true, "SSL_CERT_DIR": true, "SSL_CERT_FILE": true,
	"SYSTEMROOT": true, "TEMP": true, "TMP": true, "TMPDIR": true, "USERPROFILE": true, "WINDIR": true,

	"BUILDKIT_HOST": true, "BUILDX_BUILDER": true, "BUILDX_CONFIG": true,
	"DOCKER_API_VERSION": true, "DOCKER_AUTH_CONFIG": true, "DOCKER_BUILDKIT": true, "DOCKER_CERT_PATH": true,
	"DOCKER_CONFIG": true, "DOCKER_CONTENT_TRUST": true, "DOCKER_CONTENT_TRUST_SERVER": true, "DOCKER_CONTEXT": true,
	"DOCKER_CUSTOM_HEADERS": true, "DOCKER_DEFAULT_PLATFORM": true, "DOCKER_HOST": true, "DOCKER_TLS": true, "DOCKER_TLS_VERIFY": true,
}

// proxyNames are the client names a build argument may carry: Docker defines
// them for every build. The client uses a proxy itself only to reach a daemon
// over tcp.
var proxyNames = map[string]bool{
	"ALL_PROXY": true, "HTTPS_PROXY": true, "HTTP_PROXY": true, "NO_PROXY": true,
}

// loaderPrefixes start the names the dynamic loader of the system reads when a
// program starts.
var loaderPrefixes = []string{"LD_", "DYLD_"}

func namesClientSetting(name string) bool {
	upper := strings.ToUpper(name)
	return clientNames[upper] || slices.ContainsFunc(loaderPrefixes, func(prefix string) bool { return strings.HasPrefix(upper, prefix) })
}

// containerEnvironment is what gives `docker run` the environment of a
// container without its values in the arguments.
type containerEnvironment struct {
	// args are the arguments, which name variables and a file.
	args []string
	// process holds the values, for the environment of the client.
	process []string
	// file is the file of the variables the client reads for itself, or "".
	file string
}

// newContainerEnvironment prepares env, entries in `NAME=value` form. The
// caller removes the file with [containerEnvironment.remove] after the client
// ends. An entry without `=` names a variable the client copies from its own
// environment, and stays as it is.
func newContainerEnvironment(env []string) (containerEnvironment, error) {
	var result containerEnvironment
	var lines []string
	for index, entry := range env {
		name, value, found := strings.Cut(entry, "=")
		switch {
		case name == "":
			return containerEnvironment{}, fmt.Errorf("entry %d of the container environment names no variable; write it as NAME=value", index+1)
		case !found:
			result.args = append(result.args, "--env", name)
		case !namesClientSetting(name) && !proxyNames[strings.ToUpper(name)]:
			result.args = append(result.args, "--env", name)
			result.process = append(result.process, entry)
		case strings.ContainsAny(value, "\r\n") || !utf8.ValidString(value):
			return containerEnvironment{}, fmt.Errorf("the value of %s in the container environment holds a line break or is not valid UTF-8, "+
				"and the docker client cannot be given it", name)
		default:
			lines = append(lines, entry)
		}
	}
	if len(lines) == 0 {
		return result, nil
	}
	path, err := writeEnvironmentFile(strings.Join(lines, "\n") + "\n")
	if err != nil {
		return containerEnvironment{}, err
	}
	result.file = path
	result.args = append(result.args, "--env-file", path)
	return result, nil
}

// writeEnvironmentFile writes content to a new file its owner alone can read:
// [os.CreateTemp] creates it with mode 0600.
func writeEnvironmentFile(content string) (path string, err error) {
	file, err := os.CreateTemp("", "ptah-docker-env-*")
	if err != nil {
		return "", fmt.Errorf("create the environment file of the container: %w", err)
	}
	_, writeErr := file.WriteString(content)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return "", errors.Join(fmt.Errorf("write the environment file of the container: %w", err), os.Remove(file.Name()))
	}
	return file.Name(), nil
}

func (e containerEnvironment) remove() error {
	if e.file == "" {
		return nil
	}
	if err := os.Remove(e.file); err != nil {
		return fmt.Errorf("remove the environment file of the container: %w", err)
	}
	return nil
}

// buildArguments gives `docker build` its build arguments: the names for the
// command line, and the values for the environment of the client. A name the
// client reads for itself is refused, because docker takes the value of a build
// argument from those two places only.
func buildArguments(names []string, values map[string]string) (args, process []string, err error) {
	for _, name := range names {
		if namesClientSetting(name) {
			return nil, nil, fmt.Errorf("the build argument %s is a setting of the docker client itself, "+
				"and its value would change the client; rename the argument in the Dockerfile", name)
		}
		args = append(args, "--build-arg", name)
		process = append(process, name+"="+values[name])
	}
	return args, process, nil
}
