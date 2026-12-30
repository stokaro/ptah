package ociartifact_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"ptah.run/internal/ociartifact"
	"ptah.run/internal/ociregistrytest"
	"ptah.run/internal/testutils"
)

func TestClient_RegistryOperationTimeout(t *testing.T) {
	c := qt.New(t)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		<-request.Context().Done()
	}))
	defer server.Close()
	host := registryHost(c, server.URL)
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{
		PlainHTTP:        true,
		OperationTimeout: 50 * time.Millisecond,
	})
	c.Assert(err, qt.IsNil)
	startedAt := time.Now()

	_, err = client.Pull(
		t.Context(),
		"oci://"+host+"/acme/migrations:latest",
		ociartifact.PullOptions{},
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(time.Since(startedAt) < 2*time.Second, qt.IsTrue)
}

func TestClient_CredentialHelperTimeout(t *testing.T) {
	testutils.SkipWithoutPOSIXShell(t)
	c := qt.New(t)
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("WWW-Authenticate", `Basic realm="ptah-test"`)
		response.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	host := registryHost(c, server.URL)
	configDir := t.TempDir()
	helperDir := t.TempDir()
	c.Assert(
		os.WriteFile(
			filepath.Join(configDir, "config.json"),
			[]byte(`{"credHelpers":{"`+host+`":"ptahhang"}}`),
			0o600,
		),
		qt.IsNil,
	)
	c.Assert(
		os.WriteFile( // #nosec G306 -- Docker credential helpers must be executable.
			filepath.Join(helperDir, "docker-credential-ptahhang"),
			[]byte("#!/bin/sh\nexec sleep 10\n"),
			0o700,
		),
		qt.IsNil,
	)
	t.Setenv("DOCKER_CONFIG", configDir)
	t.Setenv("PATH", helperDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{
		PlainHTTP:        true,
		OperationTimeout: 50 * time.Millisecond,
	})
	c.Assert(err, qt.IsNil)
	startedAt := time.Now()

	_, err = client.Pull(
		t.Context(),
		"oci://"+host+"/acme/migrations:latest",
		ociartifact.PullOptions{},
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(time.Since(startedAt) < 2*time.Second, qt.IsTrue)
}

func registryHost(c *qt.C, rawURL string) string {
	parsed, err := url.Parse(rawURL)
	c.Assert(err, qt.IsNil)
	return parsed.Host
}

func TestPullFromASilentPrimary(t *testing.T) {
	t.Run("direct", func(t *testing.T) { pullFromSilentPrimary(qt.New(t), "") })
	t.Run("redirect", func(t *testing.T) { pullFromSilentPrimary(qt.New(t), "/silent") })
}

func pullFromSilentPrimary(c *qt.C, redirect string) {
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if redirect != "" && r.URL.Path != redirect {
			http.Redirect(w, r, redirect, http.StatusTemporaryRedirect)
			return
		}
		<-r.Context().Done()
	}))
	c.Cleanup(primary.Close)
	backup := ociregistrytest.Start(c, "team/app")
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true})
	c.Assert(err, qt.IsNil)
	pushed, err := client.Push(c.Context(), backup.Reference("prod"), fstest.MapFS{"a.sql": &fstest.MapFile{Data: []byte("SELECT 1")}}, ociartifact.PushOptions{ArtifactType: releaseTestArtifactType})
	c.Assert(err, qt.IsNil)
	reader, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true, OperationTimeout: 2 * time.Second, Backups: []string{"oci://" + backup.Host() + "/team/app"}})
	c.Assert(err, qt.IsNil)
	ref := "oci://" + registryHost(c, primary.URL) + "/team/app:prod"

	pulled, err := reader.Pull(c.Context(), ref, ociartifact.PullOptions{})

	c.Assert(err, qt.IsNil)
	c.Assert(pulled.Descriptor.Digest, qt.Equals, pushed.Descriptor.Digest)
	c.Assert(pulled.Backup, qt.Equals, backup.Reference("prod"))
}

func TestPullHonorsAnEarlierCallerDeadline(t *testing.T) {
	c := qt.New(t)
	primary := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	c.Cleanup(primary.Close)
	backup := ociregistrytest.Start(c, "team/app")
	reader, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true, Backups: []string{"oci://" + backup.Host() + "/team/app"}})
	c.Assert(err, qt.IsNil)
	ctx, cancel := context.WithTimeout(c.Context(), 200*time.Millisecond)
	defer cancel()

	_, err = reader.Pull(ctx, "oci://"+registryHost(c, primary.URL)+"/team/app:prod", ociartifact.PullOptions{})

	c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
	c.Assert(backup.Requests(), qt.Equals, int64(0))
}

func TestTransferRenewsTimeoutAndReusesLayers(t *testing.T) {
	c := qt.New(t)
	registry := ociregistrytest.Start(c, "team/app")
	registry.DelayBlobs(90 * time.Millisecond)
	ref := registry.Reference("dev")
	files := fstest.MapFS{}
	for i := range 12 {
		files[fmt.Sprintf("%02d.sql", i)] = &fstest.MapFile{Data: fmt.Appendf(nil, "SELECT %d", i)}
	}
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true, OperationTimeout: time.Second})
	c.Assert(err, qt.IsNil)
	// Both pushes must describe the same manifest even if the transfer
	// crosses a second boundary. The creation time contributes to its digest.
	options := ociartifact.PushOptions{
		ArtifactType: releaseTestArtifactType,
		Annotations:  map[string]string{ocispec.AnnotationCreated: fixedCreatedAt},
	}
	first, err := client.Push(c.Context(), ref, files, options)
	c.Assert(err, qt.IsNil)
	uploaded := registry.Uploads()
	c.Assert(uploaded >= int64(len(files)), qt.IsTrue)
	_, err = client.Push(c.Context(), ref, files, options)
	c.Assert(err, qt.IsNil)
	c.Assert(registry.Uploads(), qt.Equals, uploaded)
	pulled, err := client.Pull(c.Context(), ref, ociartifact.PullOptions{})
	c.Assert(err, qt.IsNil)
	c.Assert(pulled.Descriptor.Digest, qt.Equals, first.Descriptor.Digest)
}

func TestRecursiveCopyIncludesTagOnlyAttachments(t *testing.T) {
	c := qt.New(t)
	src := ociregistrytest.Start(c, "team/app")
	dst := ociregistrytest.Start(c, "team/published")
	ref := src.Reference("prod")
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true})
	c.Assert(err, qt.IsNil)
	files := fstest.MapFS{"a.sql": &fstest.MapFile{Data: []byte("SELECT 1")}}
	root, err := client.Push(c.Context(), ref, files, ociartifact.PushOptions{ArtifactType: releaseTestArtifactType})
	c.Assert(err, qt.IsNil)
	report, err := client.Attach(c.Context(), ref, files, ociartifact.AttachmentOptions{ArtifactType: releaseTestArtifactType, Policy: ociartifact.ReferrerPolicyTag})
	c.Assert(err, qt.IsNil)
	// Only the durable tag names the report when the fallback index is absent.
	src.RepointReads("sha256-"+root.Descriptor.Digest.Encoded(), digest.FromString("missing"))
	before, err := client.Referrers(c.Context(), ref, "")
	c.Assert(err, qt.IsNil)
	c.Assert(before, qt.HasLen, 1)
	_, err = client.CopyArtifact(c.Context(), ref, dst.Reference("prod"), ociartifact.ArtifactCopyOptions{Recursive: true})
	c.Assert(err, qt.IsNil)
	after, err := client.Referrers(c.Context(), dst.Reference("prod"), "")
	c.Assert(err, qt.IsNil)
	c.Assert(after, qt.HasLen, 1)
	c.Assert(after[0].Digest, qt.Equals, report.Descriptor.Digest)
}

func TestAttachConfirmsOnlyTheNewReport(t *testing.T) {
	c := qt.New(t)
	registry := ociregistrytest.Start(c, "team/app")
	registry.EnableIndex()
	ref := registry.Reference("prod")
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true, Limits: ociartifact.Limits{Referrers: 1}})
	c.Assert(err, qt.IsNil)
	files := fstest.MapFS{"a.sql": &fstest.MapFile{Data: []byte("SELECT 1")}}
	_, err = client.Push(c.Context(), ref, files, ociartifact.PushOptions{ArtifactType: releaseTestArtifactType})
	c.Assert(err, qt.IsNil)
	for i, policy := range []ociartifact.ReferrerPolicy{ociartifact.ReferrerPolicyTag, ociartifact.ReferrerPolicyTag, ociartifact.ReferrerPolicyAPI} {
		files["a.sql"].Data = fmt.Appendf(nil, "SELECT %d", i)
		_, err = client.Attach(c.Context(), ref, files, ociartifact.AttachmentOptions{ArtifactType: releaseTestArtifactType, Policy: policy})
		c.Assert(err, qt.IsNil)
	}
	_, err = client.Referrers(c.Context(), ref, "")
	c.Assert(err, qt.ErrorIs, ociartifact.ErrArtifactLimit)
}

func attachWithoutAPI(c *qt.C, policy ociartifact.ReferrerPolicy) (*ociartifact.Client, string, error) {
	c.Helper()
	registry := ociregistrytest.Start(c, "team/app")
	ref := registry.Reference("prod")
	client, err := ociartifact.NewClient(ociartifact.ClientOptions{PlainHTTP: true, ReferrerPolicy: policy})
	c.Assert(err, qt.IsNil)
	files := fstest.MapFS{"a.sql": &fstest.MapFile{Data: []byte("SELECT 1")}}
	_, err = client.Push(c.Context(), ref, files, ociartifact.PushOptions{ArtifactType: releaseTestArtifactType})
	c.Assert(err, qt.IsNil)
	_, err = client.Attach(c.Context(), ref, files, ociartifact.AttachmentOptions{ArtifactType: releaseTestArtifactType})
	return client, ref, err
}

func TestAttachmentPolicyWithoutReferrersAPI(t *testing.T) {
	for _, policy := range []ociartifact.ReferrerPolicy{ociartifact.ReferrerPolicyTag, ociartifact.ReferrerPolicyAuto} {
		t.Run(string(policy), func(t *testing.T) {
			c := qt.New(t)
			client, ref, err := attachWithoutAPI(c, policy)
			c.Assert(err, qt.IsNil)
			_, found, err := client.DiscoverReferrers(c.Context(), ref, "")
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.HasLen, 1)
			c.Assert(found[0].Source, qt.Equals, ociartifact.ReferrerSourceTagSchemaAndDurable)
		})
	}
}

func TestAttachmentRequiresReferrersAPI(t *testing.T) {
	for _, policy := range []ociartifact.ReferrerPolicy{ociartifact.ReferrerPolicyAPI, ociartifact.ReferrerPolicyRequiredAPI} {
		t.Run(string(policy), func(t *testing.T) {
			c := qt.New(t)
			_, _, err := attachWithoutAPI(c, policy)
			c.Assert(err, qt.ErrorIs, ociartifact.ErrReferrerIndexRequired)
		})
	}
}
