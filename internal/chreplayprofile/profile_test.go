package chreplayprofile_test

import (
	"bytes"
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chreplayprofile"
)

// selecting is a context that keeps names, reporting on out.
func selecting(c *qt.C, out *bytes.Buffer, names ...string) context.Context {
	c.Helper()
	ctx, err := chreplayprofile.With(c.Context(), names, out)
	c.Assert(err, qt.IsNil)
	return ctx
}

func TestWith_HappyPath(t *testing.T) {
	c := qt.New(t)

	selection := chreplayprofile.FromContext(selecting(c, nil, "http_send_timeout", "allow_experimental_analyzer"))

	c.Assert(selection.Empty(), qt.IsFalse)
	c.Assert(selection.Keeps("http_send_timeout"), qt.IsTrue)
	// The server lists the one setting under either of its names.
	c.Assert(selection.Keeps("enable_analyzer"), qt.IsTrue)
	c.Assert(selection.Keeps("http_receive_timeout"), qt.IsFalse)
	c.Assert(selection.Chose("http_receive_timeout"), qt.IsFalse)
	c.Assert(chreplayprofile.FromContext(t.Context()).Empty(), qt.IsTrue)
}

// A setting the replay cannot run under may be named, since only the session
// says whether the profile changes it. Naming it does not keep it.
func TestWith_HappyPathSettingTheReplayCannotKeep(t *testing.T) {
	for _, name := range []string{"additional_result_filter", "read_overflow_mode", "load_balancing", "HTTP_SEND_TIMEOUT"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)

			selection := chreplayprofile.FromContext(selecting(c, nil, "http_send_timeout", name))

			c.Assert(selection.Chose(name), qt.IsTrue)
			c.Assert(selection.Keeps(name), qt.IsFalse)
			c.Assert(selection.Unlisted([]string{"http_send_timeout"}), qt.DeepEquals, []string{name})
		})
	}
}

// auto chooses every setting, and keeps no setting an explicit name would not.
func TestWith_HappyPathAuto(t *testing.T) {
	c := qt.New(t)

	selection := chreplayprofile.FromContext(selecting(c, nil, "auto"))

	c.Assert(selection.Empty(), qt.IsFalse)
	c.Assert(selection.Keeps("http_send_timeout"), qt.IsTrue)
	c.Assert(selection.Chose("join_use_nulls"), qt.IsTrue)
	c.Assert(selection.Keeps("join_use_nulls"), qt.IsFalse)
	c.Assert(selection.Unlisted(nil), qt.HasLen, 0)
}

// The names a session does not list come back once each, in the order given,
// and either spelling of the analyzer setting stands for the other.
func TestSelectionUnlisted(t *testing.T) {
	c := qt.New(t)
	selection := chreplayprofile.FromContext(selecting(c, nil,
		"load_balancing", "allow_experimental_analyzer", "auto", "http_send_timeout", "join_algorithm", "load_balancing"))

	unlisted := selection.Unlisted([]string{"enable_analyzer", "http_send_timeout", "max_threads"})

	c.Assert(unlisted, qt.DeepEquals, []string{"load_balancing", "join_algorithm"})
}

func TestWith_FailurePath(t *testing.T) {
	for _, name := range []string{"", " "} {
		t.Run("blank "+name, func(t *testing.T) {
			c := qt.New(t)

			ctx, err := chreplayprofile.With(t.Context(), []string{"http_send_timeout", name}, nil)

			c.Assert(err, qt.ErrorMatches, `--retain-clickhouse-profile-setting takes the name of a ClickHouse setting`)
			c.Assert(chreplayprofile.FromContext(ctx).Empty(), qt.IsTrue)
		})
	}
}

func TestCheckURL_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		names []string
		url   string
	}{
		{"a ClickHouse database", []string{"http_send_timeout"}, "clickhouse://localhost/shadow?dial_timeout=5s"},
		{"no database", []string{"http_send_timeout"}, " "},
		{"nothing selected on another dialect", nil, "postgres://localhost/shadow"},
		{"nothing selected and the setting in the URL", nil, "clickhouse://localhost/shadow?http_send_timeout=180"},
		{"auto and a setting the replay cannot keep", []string{"auto"}, "clickhouse://localhost/shadow?max_threads=1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := chreplayprofile.CheckURL(selecting(c, nil, test.names...), test.url)

			c.Assert(err, qt.IsNil)
		})
	}
}

func TestCheckURL_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		setting string
		want    string
	}{
		{"another dialect", "postgres://localhost/shadow", "http_send_timeout", `.*requires the URL of a ClickHouse dev or shadow database`},
		{"the setting in the URL", "clickhouse://localhost/shadow?http_send_timeout=60", "http_send_timeout",
			`.*requires "http_send_timeout" to come from the settings profile; remove it from the dev or shadow URL`},
		{"an analyzer alias in the URL", "clickhouse://localhost/shadow?enable_analyzer=0", "allow_experimental_analyzer",
			`.*requires "enable_analyzer" to come from the settings profile; .*`},
		{"auto on another dialect", "postgres://localhost/shadow", "auto", `.*requires the URL of a ClickHouse dev or shadow database`},
		{"auto and a setting it keeps in the URL", "clickhouse://localhost/shadow?http_send_timeout=60", "auto",
			`.*requires "http_send_timeout" to come from the settings profile; .*`},
		{"a named setting the replay cannot keep in the URL", "clickhouse://localhost/shadow?max_threads=1", "max_threads",
			`.*requires "max_threads" to come from the settings profile; .*`},
		{"a query that does not parse", "clickhouse://user:secret@localhost/shadow?a=%zz", "http_send_timeout", `.*: invalid query parameters`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := chreplayprofile.CheckURL(selecting(c, nil, test.setting), test.url)

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// The remedy names what the flag accepts among the refused settings, in the
// order the refusal lists them, and nothing where the flag cannot help or the
// command has none.
func TestSelectionRemedy(t *testing.T) {
	c := qt.New(t)
	offered := chreplayprofile.FromContext(selecting(c, nil))

	c.Assert(offered.Remedy([]string{"http_send_timeout", "join_use_nulls", "http_receive_timeout"}), qt.Equals,
		"--retain-clickhouse-profile-setting http_send_timeout,http_receive_timeout")
	c.Assert(offered.Remedy([]string{"join_use_nulls"}), qt.Equals, "")
	c.Assert(chreplayprofile.FromContext(t.Context()).Remedy([]string{"http_send_timeout"}), qt.Equals, "")
}

// A run that opens several sessions reports each set of kept values once.
func TestSelectionReport(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer
	ctx := selecting(c, &out, "http_send_timeout")

	chreplayprofile.FromContext(ctx).Report(nil)
	chreplayprofile.FromContext(ctx).Report([]string{`http_send_timeout = "180"`})
	chreplayprofile.FromContext(ctx).Report([]string{`http_send_timeout = "180"`})
	chreplayprofile.FromContext(ctx).Report([]string{`http_send_timeout = "60"`})
	chreplayprofile.FromContext(t.Context()).Report([]string{`http_send_timeout = "180"`})

	c.Assert(out.String(), qt.Equals,
		"warning: the ClickHouse replay keeps settings of its user's profile: http_send_timeout = \"180\"\n"+
			"warning: the ClickHouse replay keeps settings of its user's profile: http_send_timeout = \"60\"\n")
}
