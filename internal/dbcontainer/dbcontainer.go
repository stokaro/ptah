// Package dbcontainer starts and removes a database container that outlives the
// process. It takes the docker URLs that a dev database takes and provisions
// them through internal/devdocker. The caller names the container, and it runs
// until the caller removes it. `ptah db start`, `ptah db stop` and
// `ptah-compat tool docker` are its callers.
package dbcontainer

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"regexp"

	"ptah.run/dbschema"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/migrateclean"
)

// Label is the key of the label on every container [Start] starts, and [Stop]
// removes no container without it. Its value is drawn for each start. It is not
// [devdocker.ContainerLabel], because the documented command that removes
// leftover dev databases removes everything with that label.
const Label = "ptah-database"

// containerName is the rule of the docker daemon for a container name.
var containerName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]+$`)

// Start starts a container called name from rawURL, a docker URL that
// [devdocker.Parse] reads, runs the scripts and the baseline of its docker
// block, and returns the URL of the database. The container keeps running.
//
// It never touches a database that exists: a name that is taken is refused, and
// so is a database that holds objects before the baseline.
// After an error no container is left behind.
func Start(ctx context.Context, rawURL, name string) (string, error) {
	if err := checkName(name); err != nil {
		return "", err
	}
	if _, err := devdocker.Parse(rawURL); err != nil {
		return "", err
	}
	docker := devdocker.DockerCLI{}
	if err := docker.Available(ctx); err != nil {
		return "", err
	}
	switch _, _, err := docker.Label(ctx, name, Label); {
	case err == nil:
		return "", fmt.Errorf("a container named %s exists, and its database is left as it is; "+
			"connect with the URL that its start printed, or remove the container first", name)
	case !errors.Is(err, devdocker.ErrNoContainer):
		return "", err
	}
	token := rand.Text()
	instance, err := devdocker.Provision(ctx, rawURL, devdocker.Options{
		Runner:         startedRunner{DockerCLI: devdocker.DockerCLI{Labels: []string{Label + "=" + token}}, token: token},
		Name:           name,
		BeforeBaseline: refuseNotEmpty,
	})
	if err != nil {
		return "", err
	}
	return instance.URL(), nil
}

// Stop removes the container name and its data. It refuses a container that
// [Start] did not start.
func Stop(ctx context.Context, name string) error {
	if err := checkName(name); err != nil {
		return err
	}
	docker := devdocker.DockerCLI{}
	_, found, err := docker.Label(ctx, name, Label)
	switch {
	case errors.Is(err, devdocker.ErrNoContainer):
		return fmt.Errorf("no container is named %s", name)
	case err != nil:
		return err
	case !found:
		return fmt.Errorf("container %s is not a database that Ptah started by name, and it is left as it is", name)
	}
	if err := docker.Remove(ctx, name); err != nil {
		return fmt.Errorf("remove container %s: %w", name, err)
	}
	return nil
}

func checkName(name string) error {
	if name == "" {
		return errors.New("--name is required: it names the container")
	}
	if !containerName.MatchString(name) {
		return fmt.Errorf("container name %q does not match %s", name, containerName)
	}
	return nil
}

// startedRunner removes only the container this start created. A start fails
// when another process takes the name first, and [devdocker.Provision] then
// removes the container of that name.
type startedRunner struct {
	devdocker.DockerCLI
	token string
}

func (r startedRunner) Remove(ctx context.Context, name string) error {
	token, _, err := r.Label(ctx, name, Label)
	if err != nil && !errors.Is(err, devdocker.ErrNoContainer) {
		return err
	}
	if token != r.token {
		return nil
	}
	return r.DockerCLI.Remove(ctx, name)
}

// refuseNotEmpty refuses a database that the image or a mounted init script
// filled.
func refuseNotEmpty(ctx context.Context, rawURL string) (err error) {
	conn, err := dbschema.ConnectToServer(ctx, rawURL)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	if err := migrateclean.DevRefusal(ctx, conn); err != nil {
		return fmt.Errorf("the container did not start with an empty database: %w", err)
	}
	return nil
}
