package provider_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/provider"
)

// Windows has paths that are neither absolute nor relative to the working
// directory alone: one rooted on the current drive, and one relative to the
// current directory of a drive. Each resolves as the operating system would
// resolve it in a process whose working directory is the base.
func TestAddressPath_WindowsVolumes(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, base, path, want string
	}{
		{name: "a rooted path takes the volume of the base", base: `C:\work\project`, path: `\app.db`, want: `C:\app.db`},
		{name: "a rooted path takes the share of the base", base: `\\server\share\project`, path: `\app.db`, want: `\\server\share\app.db`},
		{name: "a path relative to the base's drive resolves against the base", base: `C:\work\project`, path: `C:app.db`, want: `C:\work\project\app.db`},
		{name: "a drive letter matches in either case", base: `C:\work\project`, path: `c:data\app.db`, want: `C:\work\project\data\app.db`},
		{name: "a path relative to another drive is kept", base: `C:\work\project`, path: `D:app.db`, want: `D:app.db`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			c.Assert(provider.AddressPath(test.base, test.path), qt.Equals, test.want)
		})
	}
}
