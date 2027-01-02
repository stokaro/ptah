package descriptor

// Capabilities states how core/platform/capability chooses a capability preset
// for a dialect: the one a dialect name selects offline, the product names a
// server's version string carries, and the ladder a server version climbs.
//
// A preset is named: a name is one of the presets core/platform/capability
// ships, as capability.NamedPresets lists them, or one the descriptor declares
// in Presets. The enumerated values are spelled as that package spells its VersionScheme and
// VersionAttribution values. That package checks every value when it reads
// a descriptor; see capability.NewResolver.
//
// The zero value states nothing: the dialect has no preset, and a capability
// question about it answers with the conservative empty set.
type Capabilities struct {
	// DefaultPreset names the preset a dialect name selects without a server
	// to ask: the current supported release line, such as "Postgres17".
	DefaultPreset string `json:"default_preset,omitempty"`
	// Presets are capability sets the descriptor declares itself, for an
	// engine whose sets core/platform/capability does not ship. Any preset
	// name in the descriptor may name one of them. A built-in descriptor
	// declares none: it names presets that package ships.
	Presets []Preset `json:"presets,omitempty"`
	// BannerTokens are lowercase texts whose presence in a server version
	// string names this product, such as "cockroachdb" or "-yb-". A version
	// string is compared with them ignoring case. A product whose version
	// string never names it leaves them empty; its ladder is then reached
	// only through the dialect the caller declared.
	//
	// A token may also appear in the banner of a product in the same family:
	// YugabyteDB reports "PostgreSQL 15.12-YB-...". Where two products match,
	// a family member wins over the head of its family.
	BannerTokens []string `json:"banner_tokens,omitempty"`
	// Versions is the ladder a server version climbs. The zero value is no
	// ladder: every version receives DefaultPreset.
	Versions Versions `json:"versions,omitzero"`
	// Compatible are servers of other products that speak the dialect and
	// have no dialect of their own here. Their version strings open with the
	// version of this dialect they imitate, so without an entry such a server
	// climbs Versions as if it were this product.
	Compatible []CompatibleServer `json:"compatible,omitempty"`
}

// CompatibleServer is a server of another product that speaks a dialect, such
// as TiDB, which answers the MySQL protocol as "8.0.11-TiDB-v8.5.8".
type CompatibleServer struct {
	// Name is the product as a message names it, such as "TiDB".
	Name string `json:"name"`
	// BannerToken is the lowercase text that names the product in its version
	// string, such as "-tidb-". The product's own version follows it.
	BannerToken string `json:"banner_token"`
	// Versions is the ladder the product's own version climbs. It is stated as
	// a dialect's is, and a product without one is refused.
	Versions Versions `json:"versions"`
}

// Preset is a capability set a descriptor declares by name.
type Preset struct {
	// Name is how the rest of the descriptor names the set. It is not the
	// name of a preset core/platform/capability ships, so one name means one
	// set everywhere.
	Name string `json:"name"`
	// Flags maps a capability name, as core/platform/capability spells it, to
	// whether the engine has it. A capability left out is not established,
	// which reads as absent.
	Flags map[string]bool `json:"flags,omitempty"`
}

// Versions is a version ladder: how a version is read out of the string a
// server reports, which preset each version receives, and which versions
// were measured.
type Versions struct {
	// Scheme is how the version is read out of the string, such as "dotted"
	// for the first dotted number in it. Empty means the dialect has no
	// ladder, and then every other field is empty too.
	Scheme string `json:"scheme,omitempty"`
	// Floor names the preset a version below every step receives.
	Floor string `json:"floor,omitempty"`
	// Steps are the versions at which the preset changes, oldest first. A
	// version receives the preset of the newest step at or below it.
	Steps []VersionStep `json:"steps,omitempty"`
	// Attribution is how a version is credited to a measured release line,
	// such as "measured-lines".
	Attribution string `json:"attribution,omitempty"`
	// Measured are the release lines a server was measured on, as
	// "major.minor". Only the "measured-lines" attribution reads them.
	Measured []string `json:"measured,omitempty"`
	// Oldest is the oldest measured major version, for the "through-newest"
	// attribution, which reads no list of lines. A version below it receives
	// its preset from the ladder and is not credited to a measured line. Empty
	// means every version up to Newest is credited.
	Oldest string `json:"oldest,omitempty"`
	// Newest is the newest measured release line. A version past it is
	// reported as past the top of the ladder: the preset it receives is a
	// stand-in, not a measurement. Empty means no line is the newest, and no
	// version is past it.
	//
	// Raising it claims that a newer server line behaves like the preset it
	// lands on. Do it in the change that measures that line, never as a side
	// effect of bumping a container tag.
	Newest string `json:"newest,omitempty"`
	// Unreadable is the answer for a string the scheme cannot read a version
	// out of.
	Unreadable UnreadableVersion `json:"unreadable,omitzero"`
}

// VersionStep is one step of a version ladder.
type VersionStep struct {
	// Min is the oldest version the step covers, as "major", "major.minor"
	// or "major.minor.patch".
	Min string `json:"min"`
	// Preset names the preset the step selects.
	Preset string `json:"preset"`
}

// UnreadableVersion is a ladder's answer for a string that names no version
// it can read.
type UnreadableVersion struct {
	// Preset names the preset such a string receives. Empty means
	// Capabilities.DefaultPreset.
	Preset string `json:"preset,omitempty"`
	// Recognized reports such a string as one that named the server even so,
	// as a product banner with no number in it does.
	Recognized bool `json:"recognized,omitempty"`
	// ReportNewest reports the ladder's newest measured line even so.
	ReportNewest bool `json:"report_newest,omitempty"`
}

// IdentifierLimit is the longest identifier an engine accepts, and the unit
// the length counts. The zero value states no limit. Unit is spelled as
// core/platform/capability spells its IdentifierUnit values, "bytes" or
// "characters", and that package checks it.
type IdentifierLimit struct {
	// Max is the limit, or zero when no limit is stated.
	Max int `json:"max,omitempty"`
	// Unit is what Max counts, empty exactly when Max is zero.
	Unit string `json:"unit,omitempty"`
	// Truncates reports that the server keeps a longer identifier cut to Max
	// on a character boundary, with a notice, where another engine refuses it
	// or keeps it whole. Every later use of the long spelling is cut the same
	// way, so the two spellings name one object. PostgreSQL 15.19 and
	// YugabyteDB 2026.1.2 do this for every identifier they read
	// (`identifier ... will be truncated to ...`); CockroachDB v26.1.8 keeps a
	// 70-byte table, constraint and index name whole.
	Truncates bool `json:"truncates,omitempty"`
}
