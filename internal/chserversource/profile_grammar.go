package chserversource

import (
	"fmt"
	"slices"

	"ptah.run/core/ptaherr"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chddl"
)

const profileLabel = "settings profile"

// profiles is one CREATE SETTINGS PROFILE statement: the profiles it creates,
// which share one definition. An inherited profile that stands after a setting is
// declared as one that stands before it: ClickHouse 26.12 stores them so, and the
// statement Ptah writes orders them so on every release.
type profiles struct {
	names []string
	chprofile.Definition
}

// readProfiles reads one CREATE SETTINGS PROFILE statement with the grammar of
// the server, measured on 24.10 and 26.12:
//
//	CREATE [SETTINGS] PROFILE name [, ...]
//	  [SETTINGS {NONE | INHERIT profile | setting [= value] [MIN [=] min] [MAX [=] max] [CONST | READONLY | WRITABLE | CHANGEABLE_IN_READONLY]} [, ...]]
//	  [TO {NONE | role [, ...] | ALL | ALL EXCEPT role [, ...]}]
//
// A form that is no declaration, such as IF NOT EXISTS, is refused by name.
func readProfiles(text string) (profiles, error) {
	p := profileReader{chddl.Read(profileLabel, text)}
	if err := p.Invalid(); err != nil {
		return profiles{}, err
	}
	if !p.Keyword("CREATE") {
		return profiles{}, p.Fail("expected CREATE")
	}
	p.Keyword("SETTINGS")
	if !p.Keyword("PROFILE") {
		return profiles{}, p.Fail("expected PROFILE")
	}
	if err := p.refuseForms(); err != nil {
		return profiles{}, err
	}
	var read profiles
	var err error
	if read.names, err = chddl.Names(p.Reader, p.NameOrText); err != nil {
		return profiles{}, err
	}
	if err := p.refuseForms(); err != nil {
		return profiles{}, err
	}
	if p.Keyword("SETTINGS") {
		if err := p.elements(&read); err != nil {
			return profiles{}, err
		}
	}
	if p.Keyword("TO") {
		if read.To, err = p.targets(); err != nil {
			return profiles{}, err
		}
	}
	return read, p.End()
}

// readProfileCommand reads one statement of these forms, measured on 24.10 and
// 26.12:
//
//	ALTER SETTINGS PROFILE [IF EXISTS] name [SETTINGS ...] [TO ...]
//	DROP SETTINGS PROFILE [IF EXISTS] name
//
// The server takes more: several names, RENAME TO, and the forms that change one
// setting. Those are refused, so a check that reads the statement says that it
// did not.
func readProfileCommand(text string) (*chprofile.Command, error) {
	p := profileReader{chddl.Read(profileLabel, text)}
	if err := p.Invalid(); err != nil {
		return nil, err
	}
	alter := p.Keyword("ALTER")
	if !alter && !p.Keyword("DROP") || !p.Keywords("SETTINGS", "PROFILE") {
		return nil, p.Fail("expected ALTER or DROP SETTINGS PROFILE")
	}
	name, err := existingName(p.Reader, p.NameOrText)
	if err != nil {
		return nil, err
	}
	if !alter {
		return &chprofile.Command{Name: name, Drop: true}, p.End()
	}
	var read profiles
	settings := p.Keyword("SETTINGS")
	if settings {
		if err := p.elements(&read); err != nil {
			return nil, err
		}
	}
	if !settings && !p.PeekKeyword("TO") {
		return nil, p.Fail("expected SETTINGS or TO after the name")
	}
	if p.Keyword("TO") {
		if _, err := p.targets(); err != nil {
			return nil, err
		}
	}
	return &chprofile.Command{Name: name}, p.End()
}

type profileReader struct{ *chddl.Reader }

// refuseForms refuses a clause that stands beside the name and states no
// profile.
func (p profileReader) refuseForms() error {
	switch {
	case p.PeekKeyword("IF") && p.PeekKeywordAt(1, "NOT"):
		return unsupportedForm(profileLabel, "IF NOT EXISTS leaves an existing one as it is, so a declaration cannot state it")
	case p.PeekKeyword("OR") && p.PeekKeywordAt(1, "REPLACE"):
		return unsupportedForm(profileLabel, "OR REPLACE is a migration operation; a declaration states the object with CREATE")
	case p.PeekKeyword("ON"):
		return unsupportedForm(profileLabel, "ON CLUSTER is not supported; Ptah manages the objects of the server it connects to")
	case p.PeekKeyword("IN") && !p.PeekKeywordAt(1, "IN"):
		return unsupportedForm(profileLabel, "IN chooses the access storage that holds the object, which Ptah does not model")
	}
	return nil
}

func unsupportedForm(label, reason string) error {
	return fmt.Errorf("%w: %s: %s", ptaherr.ErrUnsupportedFeature, label, reason)
}

// elements reads the list after SETTINGS.
func (p profileReader) elements(read *profiles) error {
	if p.PeekKeyword("NONE") && !p.peekSettingAt(1) {
		p.Skip(1)
		return nil
	}
	for {
		if p.inherits() {
			p.Skip(1)
			name, err := p.NameOrText()
			if err != nil {
				return err
			}
			read.Inherit = append(read.Inherit, name)
		} else {
			setting, err := p.setting()
			if err != nil {
				return err
			}
			read.Settings = append(read.Settings, setting)
		}
		if !p.Punct(",") {
			return nil
		}
	}
}

// inherits reports INHERIT or PROFILE in front of a profile's name, rather than
// a setting of that name: a server has the setting `profile`.
func (p profileReader) inherits() bool {
	return (p.PeekKeyword("INHERIT") || p.PeekKeyword("PROFILE")) && !p.peekSettingAt(1)
}

// peekSettingAt reports whether the token offset places on follows the name of
// a setting.
func (p profileReader) peekSettingAt(offset int) bool {
	if p.PeekPunctAt(offset, "=") || p.PeekPunctAt(offset, ".") {
		return true
	}
	return slices.ContainsFunc([]string{"MIN", "MAX", "CONST", "READONLY", "WRITABLE", "CHANGEABLE_IN_READONLY"},
		func(word string) bool { return p.PeekKeywordAt(offset, word) })
}

func (p profileReader) setting() (chprofile.Setting, error) {
	name, err := p.Name()
	if err != nil {
		return chprofile.Setting{}, err
	}
	for p.Punct(".") {
		part, err := p.Name()
		if err != nil {
			return chprofile.Setting{}, err
		}
		name += "." + part
	}
	setting := chprofile.Setting{Name: name}
	if p.Punct("=") {
		if setting.Value, err = p.Literal(); err != nil {
			return setting, err
		}
	}
	for {
		switch {
		case p.Keyword("MIN"):
			p.Punct("=")
			setting.Min, err = p.Literal()
		case p.Keyword("MAX"):
			p.Punct("=")
			setting.Max, err = p.Literal()
		case p.Keyword("CONST"), p.Keyword("READONLY"):
			setting.Writability = chprofile.Const
		case p.Keyword("WRITABLE"):
			setting.Writability = chprofile.Writable
		case p.Keyword("CHANGEABLE_IN_READONLY"):
			setting.Writability = chprofile.ChangeableInReadonly
		default:
			return setting, nil
		}
		if err != nil {
			return setting, err
		}
	}
}

// targets reads the selection after TO. CURRENT_USER is refused: the server
// records the user it stands for, so a declaration holding it would never match
// what a read reports.
func (p profileReader) targets() (chschema.RoleSelection, error) {
	if p.Keyword("NONE") {
		return chschema.RoleSelection{}, nil
	}
	if p.Keyword("ALL") {
		to := chschema.RoleSelection{All: true}
		if !p.Keyword("EXCEPT") {
			return to, nil
		}
		var err error
		to.Except, err = chddl.Names(p.Reader, p.role)
		return to, err
	}
	names, err := chddl.Names(p.Reader, p.role)
	return chschema.RoleSelection{Names: names}, err
}

func (p profileReader) role() (string, error) {
	if p.PeekKeyword("CURRENT_USER") {
		return "", unsupportedForm(profileLabel, "CURRENT_USER stands for the user that runs the statement; name the user")
	}
	return p.NameOrText()
}

// parseSettings reads the list after SETTINGS as a text of its own, which a Go
// annotation writes.
func parseSettings(text string) ([]chprofile.Setting, error) {
	p := profileReader{chddl.Read(profileLabel, text)}
	if err := p.Invalid(); err != nil {
		return nil, err
	}
	var read profiles
	if err := p.elements(&read); err != nil {
		return nil, err
	}
	if len(read.Inherit) > 0 {
		return nil, fmt.Errorf("%w: an inherited settings profile is named by the attribute inherit", ptaherr.ErrInvalidAttributeValue)
	}
	return read.Settings, p.End()
}

// parseTargets reads the selection after TO as a text of its own, which a Go
// annotation and a YAML entry write. An empty text names nobody.
func parseTargets(text string) (chschema.RoleSelection, error) {
	p := profileReader{chddl.Read(profileLabel, text)}
	if err := p.Invalid(); err != nil {
		return chschema.RoleSelection{}, err
	}
	if p.Done() {
		return chschema.RoleSelection{}, nil
	}
	to, err := p.targets()
	if err != nil {
		return chschema.RoleSelection{}, err
	}
	return to, p.End()
}

// parseProfileNames reads the profiles a Go annotation inherits.
func parseProfileNames(text string) ([]string, error) {
	p := profileReader{chddl.Read(profileLabel, text)}
	if err := p.Invalid(); err != nil {
		return nil, err
	}
	if p.Done() {
		return nil, nil
	}
	names, err := chddl.Names(p.Reader, p.NameOrText)
	if err != nil {
		return nil, err
	}
	return names, p.End()
}
