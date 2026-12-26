package parser

import (
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// Option configures parser behavior.
type Option func(*Parser)

// WithDialect selects the SQL dialect grammar for syntax that cannot be
// interpreted correctly by the compatibility parser alone.
func WithDialect(dialect string) Option {
	return func(p *Parser) {
		normalized := platform.NormalizeDialect(dialect)
		if normalized == "" {
			normalized = strings.ToLower(strings.TrimSpace(dialect))
		}
		p.dialect = normalized
	}
}

// WithCapabilities sets the target feature set used by dialect-specific
// parser decisions. The set is cloned so callers can reuse or mutate their
// original value safely.
func WithCapabilities(capabilities capability.Capabilities) Option {
	return func(p *Parser) {
		p.capabilities = capabilities
	}
}

// WithNameFolding states how the target compares database and table names, as
// a connection read it ([catalog.ServerInfo.NameFolding]). The zero value,
// [catalog.NameFoldingUnknown], is a file read before any server answered, and
// the parser then compares names as written where the answer would decide.
func WithNameFolding(folding catalog.NameFolding) Option {
	return func(p *Parser) {
		p.nameFolding = folding
	}
}

// WithOneDatabase states that the text declares the objects of the one
// database it is applied to, as a schema file does. On a dialect whose names
// carry their database ([ptah.run/core/platform/descriptor.StatementGrammar.DatabaseNames]), a name
// whose database part names another database, or a linked server, is then
// refused with [ptah.run/core/ptaherr.ErrUnsupportedFeature]. Without it such a name is
// returned as written, because a migration statement may address another
// database on the same server.
func WithOneDatabase() Option {
	return func(p *Parser) {
		p.oneDatabase = true
	}
}

// WithRoutineOwners makes `ALTER FUNCTION ... OWNER TO` and `ALTER PROCEDURE ...
// OWNER TO` a node, with the argument list in it. A desired schema does not
// manage the owner of a routine, so a document leaves the statement out, and a
// check of the statements a plan is about to run has to see it.
func WithRoutineOwners() Option {
	return func(p *Parser) {
		p.routineOwners = true
	}
}

// WithSingleBatch states that the text is one statement, or one batch, as a
// splitter or a linter cut it, so a routine in it runs to the end of the text
// rather than to where a schema file's next object would begin.
func WithSingleBatch() Option {
	return func(p *Parser) {
		p.singleBatch = true
	}
}

// WithTimeout sets the maximum time a Parse call may spend before returning a
// timeout error. Non-positive values keep the parser's default timeout.
func WithTimeout(timeout time.Duration) Option {
	return func(p *Parser) {
		if timeout > 0 {
			p.timeout = timeout
		}
	}
}

// Dialect returns the normalized dialect selected for this parser. An empty
// string means compatibility-oriented best-effort mode.
func (p *Parser) Dialect() string {
	return p.dialect
}

// Capabilities returns the parser capability set.
func (p *Parser) Capabilities() capability.Capabilities {
	return p.capabilities
}

// targetHas answers whether the parser's target has key: from the capability
// set where that set answers the key, and from the dialect's default where it
// does not. A set that answers no key leaves every decision to the dialect.
func (p *Parser) targetHas(key capability.Capability) bool {
	if p.capabilities.Established(key) {
		return p.capabilities.Has(key)
	}
	return capability.ForDialect(p.dialect).Has(key)
}
