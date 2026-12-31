package assistconfig_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/aiprovider"
	"ptah.run/internal/assistconfig"
)

// writeConfig puts a configuration file in a temporary directory and returns
// options that read it.
func writeConfig(c *qt.C, content string, environment map[string]string) assistconfig.Options {
	c.Helper()
	path := filepath.Join(c.TempDir(), assistconfig.FileName)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return assistconfig.Options{Path: path, Environ: environ(environment)}
}

// environ builds a lookup over a map, so a test never touches the process
// environment and two tests never race over it.
func environ(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, set := values[name]
		return value, set
	}
}

// noConfig points at a file that does not exist.
func noConfig(c *qt.C, environment map[string]string) assistconfig.Options {
	c.Helper()
	return assistconfig.Options{
		Path:    filepath.Join(c.TempDir(), "absent.yaml"),
		Environ: environ(environment),
	}
}

const twoProfiles = `
default: work

profiles:
  work:
    type: anthropic
    model: a-model
    credential: env:WORK_KEY
  local:
    type: openai-compatible
    base_url: http://127.0.0.1:11434/v1
    model: qwen
`

func TestLoad_HappyPath(t *testing.T) {
	c := qt.New(t)

	config, err := assistconfig.Load(writeConfig(c, twoProfiles, nil))

	c.Assert(err, qt.IsNil)
	c.Assert(config.Names(), qt.DeepEquals, []string{"local", "work"})
	c.Assert(config.Default, qt.Equals, "work")

	work, err := config.Profile("work")
	c.Assert(err, qt.IsNil)
	c.Assert(work.Type, qt.Equals, assistconfig.TypeAnthropic)
	c.Assert(work.Credential, qt.Equals, "env:WORK_KEY")
	c.Assert(config.Derived("work"), qt.IsFalse)
}

func TestLoad_AMissingFileIsNotAnError(t *testing.T) {
	// An operator who exported a key and nothing else should reach a working
	// provider test without writing configuration first.
	c := qt.New(t)

	config, err := assistconfig.Load(noConfig(c, nil))

	c.Assert(err, qt.IsNil)
	c.Assert(config.Names(), qt.HasLen, 0)
	c.Assert(config.Path, qt.Equals, "")
}

func TestLoad_DerivesProfilesFromTheEnvironment(t *testing.T) {
	tests := []struct {
		name        string
		environment map[string]string
		wantProfile string
		wantType    assistconfig.ProviderType
		wantBase    string
	}{
		{
			name:        "an OpenAI key",
			environment: map[string]string{"OPENAI_API_KEY": "k"},
			wantProfile: "openai",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "https://api.openai.com/v1",
		},
		{
			name: "an OpenAI key pointed at a gateway",
			environment: map[string]string{
				"OPENAI_API_KEY":  "k",
				"OPENAI_BASE_URL": "https://gateway.example/v1",
			},
			wantProfile: "openai",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "https://gateway.example/v1",
		},
		{
			name:        "an Anthropic key",
			environment: map[string]string{"ANTHROPIC_API_KEY": "k"},
			wantProfile: "anthropic",
			wantType:    assistconfig.TypeAnthropic,
			wantBase:    "",
		},
		{
			name:        "a local model server named by host",
			environment: map[string]string{"OLLAMA_HOST": "127.0.0.1:11434"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://127.0.0.1:11434/v1",
		},
		{
			name:        "a local model server named by URL",
			environment: map[string]string{"OLLAMA_HOST": "http://box.local:11434"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://box.local:11434/v1",
		},
		{
			name:        "every interface, on Ollama's own port",
			environment: map[string]string{"OLLAMA_HOST": "0.0.0.0"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://0.0.0.0:11434/v1",
		},
		{
			name:        "a host without a port",
			environment: map[string]string{"OLLAMA_HOST": "127.0.0.1"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://127.0.0.1:11434/v1",
		},
		{
			name:        "a host with an empty port",
			environment: map[string]string{"OLLAMA_HOST": "box.local:"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://box.local:11434/v1",
		},
		{
			name:        "an IPv6 address without a port",
			environment: map[string]string{"OLLAMA_HOST": "::1"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://[::1]:11434/v1",
		},
		{
			name:        "an IPv6 address in brackets",
			environment: map[string]string{"OLLAMA_HOST": "[::1]"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://[::1]:11434/v1",
		},
		{
			name:        "an IPv6 address with a port",
			environment: map[string]string{"OLLAMA_HOST": "[::1]:8080"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://[::1]:8080/v1",
		},
		{
			name:        "a host with the version segment",
			environment: map[string]string{"OLLAMA_HOST": "box.local/v1/"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://box.local:11434/v1",
		},
		{
			name:        "a URL that ends in the version segment and a slash",
			environment: map[string]string{"OLLAMA_HOST": "https://gpu.lan/v1/"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "https://gpu.lan/v1",
		},
		{
			name:        "a URL without a port keeps the port of its scheme",
			environment: map[string]string{"OLLAMA_HOST": "http://gpu.lan/ollama/"},
			wantProfile: "ollama",
			wantType:    assistconfig.TypeOpenAICompatible,
			wantBase:    "http://gpu.lan/ollama/v1",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			config, err := assistconfig.Load(noConfig(c, test.environment))

			c.Assert(err, qt.IsNil)
			profile, profileErr := config.Profile(test.wantProfile)
			c.Assert(profileErr, qt.IsNil)
			c.Assert(profile.Type, qt.Equals, test.wantType)
			c.Assert(profile.BaseURL, qt.Equals, test.wantBase)
			c.Assert(config.Derived(test.wantProfile), qt.IsTrue)
			c.Assert(config.Default, qt.Equals, test.wantProfile,
				qt.Commentf("one profile and no stated default is not a guess"))
		})
	}
}

func TestLoad_AWrittenProfileWinsOverADerivedOne(t *testing.T) {
	// An operator who wrote a profile called `openai` meant theirs.
	c := qt.New(t)
	written := `
profiles:
  openai:
    type: openai-compatible
    base_url: https://mine.example/v1
    model: mine
`
	opts := writeConfig(c, written, map[string]string{
		"OPENAI_API_KEY":  "k",
		"OPENAI_BASE_URL": "https://theirs.example/v1",
	})

	config, err := assistconfig.Load(opts)

	c.Assert(err, qt.IsNil)
	profile, err := config.Profile("openai")
	c.Assert(err, qt.IsNil)
	c.Assert(profile.BaseURL, qt.Equals, "https://mine.example/v1")
	c.Assert(config.Derived("openai"), qt.IsFalse)
}

func TestLoad_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{
			name:    "an unknown provider type",
			content: "profiles:\n  x:\n    type: telepathy\n",
			wantErr: `.*profile "x": unknown type "telepathy": want one of openai-compatible, anthropic`,
		},
		{
			name:    "an openai-compatible profile with no endpoint",
			content: "profiles:\n  x:\n    type: openai-compatible\n    model: m\n",
			wantErr: `(?s).*profile "x": an openai-compatible profile needs a base_url.*`,
		},
		{
			name:    "a credential reference that names nothing",
			content: "profiles:\n  x:\n    type: anthropic\n    credential: \"env:\"\n",
			wantErr: `.*profile "x": .*credential is env: and names nothing; write env:NAME or file:PATH`,
		},
		{
			name:    "a negative timeout",
			content: "profiles:\n  x:\n    type: anthropic\n    timeout_seconds: -5\n",
			wantErr: `.*profile "x": timeout_seconds is -5: write a positive number, or 0 for the default of 5m0s`,
		},
		{
			// A misspelled key that is silently ignored is a setting the
			// operator believes they made.
			name:    "a misspelled field",
			content: "profiles:\n  x:\n    type: anthropic\n    base_uri: https://example\n",
			wantErr: `(?s)parse .*field base_uri not found.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			config, err := assistconfig.Load(writeConfig(c, test.content, nil))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(config, qt.IsNil)
		})
	}
}

// Every profile is read when the file is, so a key pasted into one is refused
// whichever profile a command selects, and the error can reach a log.
func TestLoad_RefusesACredentialWithoutRepeatingIt(t *testing.T) {
	tests := []struct {
		name  string
		value string
		parts []string
	}{
		{name: "a key", value: "Zq7KpXk9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{name: "a key with reserved characters", value: "Zq7K%x/p@ss k9Lm", parts: []string{"Zq7K", "p@ss", "k9Lm"}},
		{name: "a value with a colon", value: "Zq7K:k9Lm", parts: []string{"Zq7K", "k9Lm"}},
		{name: "a reference of another kind", value: "keychain:ptah/work", parts: []string{"keychain", "ptah/work"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			content := "default: ok\nprofiles:\n  ok: {type: anthropic, model: m, credential: \"env:K\"}\n" +
				"  x: {type: anthropic, credential: '" + test.value + "'}\n"

			config, err := assistconfig.Load(writeConfig(c, content, nil))

			c.Assert(err, qt.ErrorIs, assistconfig.ErrCredential)
			c.Assert(err, qt.ErrorMatches, `.*profile "x": .*the value of credential is not a reference; write env:NAME or file:PATH\. .*`)
			for _, part := range test.parts {
				c.Assert(err.Error(), qt.Not(qt.Contains), part)
			}
			c.Assert(config, qt.IsNil)
		})
	}
}

func TestSelect_PrefersTheRequestThenTheDefault(t *testing.T) {
	c := qt.New(t)
	config, err := assistconfig.Load(writeConfig(c, twoProfiles, nil))
	c.Assert(err, qt.IsNil)

	requested, err := config.Select("local")
	c.Assert(err, qt.IsNil)
	c.Assert(requested.Name, qt.Equals, "local")

	fallback, err := config.Select("")
	c.Assert(err, qt.IsNil)
	c.Assert(fallback.Name, qt.Equals, "work")
}

func TestSelect_TheEnvironmentPicksTheDefaultWhenTheFileDoesNot(t *testing.T) {
	c := qt.New(t)
	noDefault := `
profiles:
  work:
    type: anthropic
    model: a-model
  local:
    type: openai-compatible
    base_url: http://127.0.0.1:11434/v1
    model: qwen
`
	opts := writeConfig(c, noDefault, map[string]string{"PTAH_ASSIST_PROFILE": "local"})

	config, err := assistconfig.Load(opts)
	c.Assert(err, qt.IsNil)

	selected, err := config.Select("")
	c.Assert(err, qt.IsNil)
	c.Assert(selected.Name, qt.Equals, "local")
}

func TestSelect_FailurePath(t *testing.T) {
	t.Run("two profiles and no default", func(t *testing.T) {
		// Resolving this alphabetically would be Ptah deciding which provider
		// an operator's schema is sent to.
		c := qt.New(t)
		noDefault := `
profiles:
  work:
    type: anthropic
    model: a-model
  local:
    type: openai-compatible
    base_url: http://127.0.0.1:11434/v1
    model: qwen
`
		config, err := assistconfig.Load(writeConfig(c, noDefault, nil))
		c.Assert(err, qt.IsNil)

		_, err = config.Select("")

		c.Assert(err, qt.ErrorIs, assistconfig.ErrNoProfile)
		c.Assert(err, qt.ErrorMatches, ".*configured profiles are local, work")
	})

	t.Run("a name no profile carries", func(t *testing.T) {
		c := qt.New(t)
		config, err := assistconfig.Load(writeConfig(c, twoProfiles, nil))
		c.Assert(err, qt.IsNil)

		_, err = config.Select("staging")

		c.Assert(err, qt.ErrorIs, assistconfig.ErrUnknownProfile)
		c.Assert(err, qt.ErrorMatches, `.*"staging".*local, work`)
	})
}

func TestProvider_BuildsTheAdapterTheProfileNames(t *testing.T) {
	tests := []struct {
		name        string
		content     string
		profile     string
		wantModel   string
		environment map[string]string
	}{
		{
			name:        "anthropic",
			content:     twoProfiles,
			profile:     "work",
			wantModel:   "a-model",
			environment: map[string]string{"WORK_KEY": "not-a-real-key"},
		},
		{
			name:      "openai-compatible",
			content:   twoProfiles,
			profile:   "local",
			wantModel: "qwen",
		},
		{
			name:        "a model from the environment",
			content:     "profiles:\n  work:\n    type: anthropic\n",
			profile:     "work",
			wantModel:   "from-the-environment",
			environment: map[string]string{"PTAH_ASSIST_MODEL": "from-the-environment"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := writeConfig(c, test.content, test.environment)
			config, err := assistconfig.Load(opts)
			c.Assert(err, qt.IsNil)
			profile, err := config.Profile(test.profile)
			c.Assert(err, qt.IsNil)

			provider, err := config.Provider(profile, opts)

			c.Assert(err, qt.IsNil)
			c.Assert(provider.Profile(), qt.Equals, test.profile)
			c.Assert(provider.Model(), qt.Equals, test.wantModel)
		})
	}
}

func TestProvider_FailurePath(t *testing.T) {
	tests := []struct {
		name        string
		content     string
		profile     string
		environment map[string]string
		wantErr     string
	}{
		{
			name:    "no model anywhere",
			content: "profiles:\n  work:\n    type: anthropic\n",
			profile: "work",
			wantErr: `profile "work" states no model: set it in the profile, ` +
				`export PTAH_ASSIST_MODEL, or pass --model`,
		},
		{
			name:    "a credential variable that is not set",
			content: twoProfiles,
			profile: "work",
			wantErr: `profile "work": .*WORK_KEY is not set in this environment`,
		},
		{
			name:        "a credential variable exported empty",
			content:     twoProfiles,
			profile:     "work",
			environment: map[string]string{"WORK_KEY": ""},
			wantErr:     `profile "work": .*WORK_KEY is set to an empty value`,
		},
		{
			name:        "a credential variable that holds a newline only",
			content:     twoProfiles,
			profile:     "work",
			environment: map[string]string{"WORK_KEY": "\n"},
			wantErr:     `profile "work": .*WORK_KEY is set to an empty value`,
		},
		{
			name:        "a credential variable with a line break inside",
			content:     twoProfiles,
			profile:     "work",
			environment: map[string]string{"WORK_KEY": "sk-first\nsk-second"},
			wantErr: `profile "work": provider credential could not be resolved: WORK_KEY holds a line break ` +
				`or another control character, which an HTTP header cannot carry`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := writeConfig(c, test.content, test.environment)
			config, err := assistconfig.Load(opts)
			c.Assert(err, qt.IsNil)
			profile, err := config.Profile(test.profile)
			c.Assert(err, qt.IsNil)

			provider, err := config.Provider(profile, opts)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(provider, qt.IsNil)
		})
	}
}

// A variable and a file give the endpoint the same key for the same bytes. The
// trailing newline is the one every editor adds: sent as a part of the key it
// stops the request before it leaves, and that reads as an endpoint that is not
// there.
func TestProvider_SendsTheSameKeyFromEverySource(t *testing.T) {
	for _, raw := range []string{"not-a-real-key", "not-a-real-key\n", "not-a-real-key\r\n"} {
		t.Run(raw, func(t *testing.T) {
			c := qt.New(t)
			var received []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				received = append(received, request.Header.Get("x-api-key"))
				_, _ = w.Write([]byte(`{"content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}`))
			}))
			c.Cleanup(server.Close)
			keyPath := filepath.Join(c.TempDir(), "key")
			c.Assert(os.WriteFile(keyPath, []byte(raw), 0o600), qt.IsNil)
			profile := func(credential string) string {
				return "{type: anthropic, model: m, base_url: '" + server.URL + "', credential: '" + credential + "'}\n"
			}
			opts := writeConfig(c, "profiles:\n  file: "+profile("file:"+keyPath)+"  variable: "+profile("env:KEY"),
				map[string]string{"KEY": raw})
			config, err := assistconfig.Load(opts)
			c.Assert(err, qt.IsNil)

			for _, name := range config.Names() {
				selected, err := config.Profile(name)
				c.Assert(err, qt.IsNil)
				provider, err := config.Provider(selected, opts)
				c.Assert(err, qt.IsNil)
				_, err = provider.Chat(c.Context(), aiprovider.Request{
					Messages: []aiprovider.Message{{Role: aiprovider.RoleUser, Content: "hello"}},
				})
				c.Assert(err, qt.IsNil)
			}

			c.Assert(received, qt.DeepEquals, []string{"not-a-real-key", "not-a-real-key"})
		})
	}
}

func TestDefaultPath_IsTheSameDotPtahThisTreeUsesBesideAProject(t *testing.T) {
	// One directory name in both positions: `./.ptah` beside a project already
	// holds the approval keys and the agent audit record, and a home-directory
	// location spelled `.config/ptah` would make "where does Ptah keep things"
	// two answers.
	c := qt.New(t)

	path, err := assistconfig.DefaultPath(assistconfig.Options{
		Environ: environ(nil),
		HomeDir: func() (string, error) { return "/somewhere/home", nil },
	})

	c.Assert(err, qt.IsNil)
	c.Assert(path, qt.Equals, filepath.Join("/somewhere/home", ".ptah", "assist.yaml"))
}

func TestDefaultPath_AnExplicitPathWins(t *testing.T) {
	c := qt.New(t)

	path, err := assistconfig.DefaultPath(assistconfig.Options{
		Environ: environ(map[string]string{"PTAH_ASSIST_CONFIG": "/somewhere/else.yaml"}),
		HomeDir: func() (string, error) { return "/somewhere/home", nil },
	})

	c.Assert(err, qt.IsNil)
	c.Assert(path, qt.Equals, "/somewhere/else.yaml")
}

func TestDefaultPath_ReportsAHomeDirectoryItCannotResolve(t *testing.T) {
	// A container with no HOME is a real environment, and answering with a
	// relative path there would write profiles into the working directory.
	c := qt.New(t)

	path, err := assistconfig.DefaultPath(assistconfig.Options{
		Environ: environ(nil),
		HomeDir: func() (string, error) { return "", errors.New("$HOME is not defined") },
	})

	c.Assert(err, qt.ErrorMatches, `resolve the home directory: \$HOME is not defined`)
	c.Assert(path, qt.Equals, "")
}

func TestLoad_MissingEnvironmentPath_FailurePath(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "gateway.yaml")
	opts := assistconfig.Options{Environ: environ(map[string]string{
		"PTAH_ASSIST_CONFIG": path, "OPENAI_API_KEY": "test-key",
	})}
	config, err := assistconfig.Load(opts)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	c.Assert(err.Error(), qt.Contains, "PTAH_ASSIST_CONFIG")
	c.Assert(err.Error(), qt.Contains, path)
	c.Assert(config, qt.IsNil)
}

func TestSelect_ProfilePrecedence_HappyPath(t *testing.T) {
	c := qt.New(t)
	config, err := assistconfig.Load(writeConfig(c, twoProfiles, map[string]string{"PTAH_ASSIST_PROFILE": "local"}))
	c.Assert(err, qt.IsNil)
	c.Assert(config.Default, qt.Equals, "local")
	p, err := config.Select("")
	c.Assert(err, qt.IsNil)
	c.Assert(p.Name, qt.Equals, "local")
	p, err = config.Select("work")
	c.Assert(err, qt.IsNil)
	c.Assert(p.Name, qt.Equals, "work")
}

func TestSelect_UnknownEnvironmentProfile_FailurePath(t *testing.T) {
	c := qt.New(t)
	config, err := assistconfig.Load(writeConfig(c, twoProfiles, map[string]string{"PTAH_ASSIST_PROFILE": "missing"}))
	c.Assert(err, qt.IsNil)
	_, err = config.Select("")
	c.Assert(err, qt.ErrorIs, assistconfig.ErrUnknownProfile)
}
