package connector_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/connector"
)

func TestURLScheme_HappyPath(t *testing.T) {
	for _, test := range []struct{ address, scheme string }{
		{"mongodb://a:27017,[::1]:27017/app", "mongodb"},
		{"MongoDB+SRV://user:p%40ss@cluster.example.com/app", "mongodb+srv"},
		{"mongodb://%2Ftmp%2Fmongodb-27017.sock/app", "mongodb"},
		{"postgres://user@host/db", "postgres"},
		{"x-1.y://", "x-1.y"},
	} {
		t.Run(test.address, func(t *testing.T) {
			c := qt.New(t)
			scheme, found := connector.URLScheme(test.address)
			c.Assert(found, qt.IsTrue)
			c.Assert(scheme, qt.Equals, test.scheme)
		})
	}
}

func TestURLScheme_FailurePath(t *testing.T) {
	for _, address := range []string{
		"", "://host/db", "user:secret@tcp(host:3306)/db", `C:\data\app.db`,
		"sqlite:app.db", "1mongodb://host/app", " mongodb://host/app", "user:p://w@host/db",
	} {
		t.Run(address, func(t *testing.T) {
			c := qt.New(t)
			scheme, found := connector.URLScheme(address)
			c.Assert(found, qt.IsFalse)
			c.Assert(scheme, qt.Equals, "")
		})
	}
}
