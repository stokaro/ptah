package atlas_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/ecrtest"
)

// ecrProject writes a project whose desired schema and migrations live in the
// ECR registry, and a migration directory to push.
func ecrProject(c *qt.C, url string) {
	c.Helper()
	c.Chdir(c.TempDir())
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("ecr.hcl", []byte(`env "p" {
  url = "sqlite://a.db"
  dev = "sqlite://dev?mode=memory"
  schema {
    src = "file://schema.sql"
    repo {
      name = "app"
      url  = "`+url+`"
    }
  }
  migration {
    dir = "atlas://app"
    repo {
      name = "app"
      url  = "`+url+`"
    }
  }
}
`), 0o600), qt.IsNil)
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("migrations", "20260101000000_users.sql"),
		[]byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n"), 0o600), qt.IsNil)
	hashed := runTree(atlas.NewCompatCommand("atlas"), "migrate", "hash", "--dir", "file://migrations")
	c.Assert(hashed.code, qt.Equals, 0, qt.Commentf("%s", hashed.stderr))
}

// A repo block with an ecr:// url is written and read with the AWS identity of
// the environment, and no registry login exists.
func TestCompatRepoInECR_HappyPath(t *testing.T) {
	const role = "arn:aws:iam::210987654321:role/ci"
	tests := []struct {
		name         string
		url          string
		wantIdentity string
	}{
		{name: "the ambient identity", url: "ecr://" + ecrtest.Host + "/acme", wantIdentity: ecrtest.AccessKeyID},
		{name: "a role", url: "ecr://" + ecrtest.Host + "/acme?role_arn=" + role, wantIdentity: ecrtest.RoleAccessKeyID},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := ecrtest.Start(c, "acme/app")
			ecrProject(c, test.url)

			pushedSchema := runTree(atlas.NewCompatCommand("atlas"), "schema", "push", "-c", "file://ecr.hcl", "--env", "p", "--tag", "desired", "app")
			c.Assert(pushedSchema.code, qt.Equals, 0, qt.Commentf("%s%s", pushedSchema.stdout, pushedSchema.stderr))
			pushed := runTree(atlas.NewCompatCommand("atlas"), "migrate", "push", "-c", "file://ecr.hcl", "--env", "p",
				"--dir", "file://migrations", "app")
			c.Assert(pushed.code, qt.Equals, 0, qt.Commentf("%s%s", pushed.stdout, pushed.stderr))
			applied := runTree(atlas.NewCompatCommand("atlas"), "migrate", "apply", "-c", "file://ecr.hcl", "--env", "p")
			c.Assert(applied.code, qt.Equals, 0, qt.Commentf("%s%s", applied.stdout, applied.stderr))

			_, stored := server.Registry().Written("desired")
			c.Assert(stored, qt.IsTrue)
			c.Assert(applied.stdout, qt.Contains, "20260101000000")
			for _, identity := range server.Identities() {
				c.Assert(identity, qt.Equals, test.wantIdentity)
			}
			c.Assert(len(server.Identities()) > 0, qt.IsTrue)
		})
	}
}

// A user name or a password in the url is refused while the file is read, and
// is not repeated.
func TestCompatRepoInECR_CredentialsInTheURL_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := ecrtest.Start(c, "acme/app")
	ecrProject(c, "ecr://AWS:hunter2@"+ecrtest.Host+"/acme")

	got := runTree(atlas.NewCompatCommand("atlas"), "schema", "push", "-c", "file://ecr.hcl", "--env", "p", "app")

	c.Assert(got.code, qt.Equals, 1)
	c.Assert(got.stderr, qt.Contains, "it carries credentials; Ptah signs in to Amazon ECR with the AWS credential chain")
	c.Assert(got.stderr, qt.Not(qt.Contains), "hunter2")
	c.Assert(server.Identities(), qt.HasLen, 0)
}
