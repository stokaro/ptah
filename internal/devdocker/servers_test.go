package devdocker_test

import (
	"context"
	"net/url"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/devdocker"
)

type presetRunner struct {
	fakeRunner
	command []string
	port    string
}

func (r *presetRunner) StartConfigured(ctx context.Context, name, image, port string, env, command, _ []string) (string, error) {
	r.command = command
	r.port = port
	return r.Start(ctx, name, image, port, env)
}

func TestDevelopmentServerLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name, tag, dialect, image, port, database, cmd string
	}{
		{"crdb", "v25.1.1", "cockroachdb", "cockroachdb/cockroach", "26257", "defaultdb", "start-single-node"},
		{"ysql", "latest", "yugabytedb", "yugabytedb/yugabyte", "5433", "yugabyte", "/bin/bash"},
		{"clickhouse", "24.8", "clickhouse", "clickhouse/clickhouse-server", "9000", "default", ""},
		{"sqlserver", "2022-latest", "sqlserver", "mcr.microsoft.com/mssql/server", "1433", "master", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			raw := "docker://" + tc.name + "/" + tc.tag + "/dev"
			spec, err := devdocker.Parse(raw)
			c.Assert(err, qt.IsNil)
			c.Assert(spec.Port(), qt.Equals, tc.port)
			r := &presetRunner{fakeRunner: fakeRunner{hostPort: "127.0.0.1:49153"}}
			var probe, create string
			instance, err := devdocker.Provision(t.Context(), raw, devdocker.Options{
				Runner: r, Ready: func(_ context.Context, dsn string) error { probe = dsn; return nil },
				CreateDatabase: func(_ context.Context, dsn, dialect, name string) error {
					c.Assert(dsn, qt.Equals, probe)
					c.Assert(dialect, qt.Equals, tc.dialect)
					create = name
					return nil
				},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(r.startedImages, qt.DeepEquals, []string{tc.image + ":" + tc.tag})
			c.Assert(create, qt.Equals, "dev")
			c.Assert(probe, qt.Contains, tc.database)
			parsed, err := url.Parse(instance.URL())
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Scheme, qt.Equals, tc.dialect)
			c.Assert(parsed.Host, qt.Equals, r.hostPort)
			c.Assert(instance.URL(), qt.Contains, "dev")
			c.Assert(spec.Anonymous(), qt.Equals, tc.cmd != "")
			c.Assert(r.command, qt.Not(qt.Contains), "--listen-addr=0.0.0.0:26257")
			c.Assert(strings.Join(r.command, " "), qt.Not(qt.Contains), "hostname -i")
			checkServerStart(c, r, parsed, tc.cmd, tc.port)
			c.Assert(instance.Close(), qt.IsNil)
			started, removed := r.calls()
			c.Assert(removed, qt.DeepEquals, started)
		})
	}
}

func TestStrictCERefusesExtendedDockerNames(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	policy, err := atlascompatpolicy.Resolve()
	c.Assert(err, qt.IsNil)
	for _, name := range []string{"crdb", "ysql", "clickhouse", "sqlserver"} {
		c.Assert(policy.ValidateURL("docker://"+name+"/latest/dev"), qt.ErrorMatches, `unsupported docker image "`+name+`"`)
	}
}

func TestAdditionalServersRefuseRedirectsAndUnprotectedRemotePorts(t *testing.T) {
	c := qt.New(t)
	for _, raw := range []string{"docker://crdb/v25/dev", "docker://ysql/latest/dev"} {
		r := &presetRunner{fakeRunner: fakeRunner{remoteHost: "remote.example"}}
		_, err := devdocker.Provision(t.Context(), raw, devdocker.Options{Runner: r})
		c.Assert(err, qt.ErrorMatches, `.*without a credential.*`)
		c.Assert(r.started, qt.HasLen, 0)
	}
	for _, raw := range []string{"docker://clickhouse/24/dev?host=example", "docker+sqlserver://_/mssql:2022/dev?FailoverPartner=example", "docker://sqlserver/2022-latest/dev?Database=other"} {
		_, err := devdocker.Parse(raw)
		c.Assert(err, qt.ErrorMatches, `.*would point the connection away.*`)
	}
}

func checkServerStart(c *qt.C, r *presetRunner, parsed *url.URL, cmd, port string) {
	c.Helper()
	if cmd != "" {
		c.Assert(r.command[0], qt.Equals, cmd)
		c.Assert(r.port, qt.Equals, port)
		return
	}
	password, present := parsed.User.Password()
	c.Assert(present, qt.IsTrue)
	c.Assert(password, qt.Not(qt.Equals), "")
	c.Assert(strings.Join(r.startedEnv[0], "\n"), qt.Contains, "PASSWORD="+password)
}
