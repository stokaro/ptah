package migratorext

import "ptah.run/internal/lexer"

// SessionEffect is what a statement that committed outside a transaction left
// in its session. A resumed run starts a new session, so it has to give that
// session what the committed statements left in the first one.
type SessionEffect uint8

const (
	// SessionEffectShared leaves the statement to the words every engine
	// shares.
	SessionEffectShared SessionEffect = iota
	// SessionEffectNone is a statement that left nothing in the session.
	SessionEffectNone
	// SessionEffectOnly is a statement that changed the session and nothing
	// else, so running it again on a new session restores what it left.
	SessionEffectOnly
	// SessionEffectMixed is a statement that may have changed both the
	// session and the database, so it can be neither skipped nor run again.
	SessionEffectMixed
)

// SessionEffects reads what an engine's own statements leave in the session.
type SessionEffects interface {
	// SessionEffect reads one statement: its text, and tokens, its tokens
	// without white space and comments, of which there is at least one.
	SessionEffect(statement string, tokens []lexer.Token) SessionEffect
}
