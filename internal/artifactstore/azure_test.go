package artifactstore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/artifactstore"
)

// isolateAzure leaves the Azure opener only what the test sets.
func isolateAzure(c *qt.C) {
	c.Helper()
	for _, name := range []string{
		"AZURE_STORAGE_CONNECTION_STRING", "AZURE_STORAGE_ACCOUNT", "AZURE_STORAGE_KEY", "AZURE_STORAGE_SAS_TOKEN",
	} {
		c.Setenv(name, "")
	}
}

func TestAzure_FailurePath(t *testing.T) {
	t.Run("a transport failure does not print the shared access signature", func(t *testing.T) {
		c := qt.New(t)
		isolateAzure(c)
		// A certificate nothing trusts fails the request before it is sent,
		// as a refused connection does, and is not retried.
		server := httptest.NewTLSServer(http.NotFoundHandler())
		c.Cleanup(server.Close)
		c.Setenv("AZURE_STORAGE_CONNECTION_STRING",
			"BlobEndpoint="+server.URL+"/account;SharedAccessSignature=sv=2024-11-04&sp=rw&sig=SECRETSIGNATURE")
		ref, err := artifactstore.ParseReference("azureblob://container/app")
		c.Assert(err, qt.IsNil)
		target, err := artifactstore.Open(context.Background(), ref)
		c.Assert(err, qt.IsNil)

		_, err = target.Resolve(context.Background(), "prod")
		c.Assert(err, qt.ErrorMatches, `(?s).*certificate.*`)
		c.Assert(artifactstore.IsUnavailable(err), qt.IsFalse)
		c.Assert(err.Error(), qt.Not(qt.Contains), "SECRETSIGNATURE")
		c.Assert(err.Error(), qt.Not(qt.Contains), "sig=")
	})

	t.Run("an account variable that is not an account name is refused before a request", func(t *testing.T) {
		c := qt.New(t)
		isolateAzure(c)
		c.Setenv("AZURE_STORAGE_ACCOUNT", "evil.example:443/x")
		c.Setenv("AZURE_STORAGE_KEY", "a2V5")
		ref, err := artifactstore.ParseReference("azureblob://container/app")
		c.Assert(err, qt.IsNil)
		target, err := artifactstore.Open(context.Background(), ref)
		c.Assert(err, qt.ErrorIs, artifactstore.ErrInvalidReference)
		c.Assert(err, qt.ErrorMatches,
			`.*AZURE_STORAGE_ACCOUNT is "evil.example:443/x"; an Azure storage account name is 3 to 24 lowercase letters and digits`)
		c.Assert(target, qt.IsNil)
	})
}

func TestAzureVerifiesTheBlobEndpointAccount(t *testing.T) {
	c := qt.New(t)
	isolateAzure(c)
	c.Setenv("AZURE_STORAGE_CONNECTION_STRING", "BlobEndpoint=https://team1.blob.core.windows.net;SharedAccessSignature=sig=test")
	ref, err := artifactstore.ParseReference("azureblob://container/app?storage_account=team1")
	c.Assert(err, qt.IsNil)

	_, err = artifactstore.Open(c.Context(), ref)
	c.Assert(err, qt.IsNil)
}

func TestAzureRefusesAnUnconfirmedAccount(t *testing.T) {
	for _, row := range []struct{ name, connection string }{
		{"different", "BlobEndpoint=https://team2.blob.core.windows.net"},
		{"custom", "BlobEndpoint=https://files.example.org/container"},
		{"conflict", "AccountName=team1;BlobEndpoint=https://team2.blob.core.windows.net"},
		{"repeated", "AccountName=team1;AccountName=team2"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			isolateAzure(c)
			c.Setenv("AZURE_STORAGE_CONNECTION_STRING", row.connection+";SharedAccessSignature=sig=TESTSECRET")
			ref, err := artifactstore.ParseReference("azureblob://container/app?storage_account=team1")
			c.Assert(err, qt.IsNil)

			_, err = artifactstore.Open(c.Context(), ref)

			c.Assert(err, qt.ErrorMatches, `.*AZURE_STORAGE_CONNECTION_STRING.*team1.*`)
			c.Assert(err.Error(), qt.Not(qt.Contains), "TESTSECRET")
		})
	}
}
