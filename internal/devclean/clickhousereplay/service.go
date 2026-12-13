// Package clickhousereplay is the ClickHouse migration replay guard: it
// refuses a statement whose effects cannot be confined to the dev database,
// such as ON CLUSTER, a table engine or a dictionary source that reaches
// outside it, or a write to another database, and on a run that trusts its SQL
// lifts the refusals whose only reason is confinement. A table of a
// Replicated MergeTree engine is accepted where the session proves its Keeper
// replica path new, and on an Atomic database the guard gives it the fresh
// UUID that path is derived from. The revision and log tables a replay creates
// with an engine configured for the target lose the engine's fixed replica
// path. A statement the guard accepts is read on the dev server too, and
// refused where the server reads it otherwise. internal/devclean asks it
// through the internal/devclean/replay contract.
package clickhousereplay

import (
	"context"
	"slices"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Services returns the ClickHouse replay guard.
func Services() []replay.Service {
	return []replay.Service{{Dialect: platform.ClickHouse, Guard: guard{}}}
}

// guard is the guard before a session is read. It refuses every table of a
// Replicated MergeTree engine, since nothing it knows proves a replica path
// new, and on a run that does not trust its SQL every setting, since it reads
// a setting's type from the session ([refuseUntypedSetting]). It reads a
// statement with the lexer alone: no server is there to read it too. Every run that executes statements validates them with the guard
// [guard.ValidateSession] returns.
type guard struct{}

// Validate refuses a statement whose effects cannot be confined to the dev
// database scope names. No realm widens what it accepts; a run that trusts its
// SQL lifts the refusals whose only reason is confinement, see
// [validateClickHouseReplayStatement].
func (guard) Validate(stmt string, scope replay.Scope) error {
	tokens, err := statementTokens(stmt)
	if err != nil {
		return err
	}
	if err := refuseUnreadCharacter(stmt, tokens, scope); err != nil {
		return err
	}
	if err := validateClickHouseReplayStatement(tokens, scope, keeperPlacement{}); err != nil {
		return err
	}
	return refuseUntypedSetting(tokens, scope, noSessionSettings)
}

// ValidateSession refuses a session that changes a setting the guard
// refuses a SET of under scope, as the dev URL's query string or a settings
// profile can ([refuseChangedSettings]), one that cannot lift the limits
// on a dropped table's size for Ptah's cleanup ([refuseFixedDropSizes]), one
// on which the cleanup cannot ask which table holds a materialized view's rows
// ([refuseFixedStorageUUIDSetting]), one whose user cannot drop what the
// run creates ([refuseMissingCleanupGrants]), and, for a run whose result is
// read, one whose user may not read the system tables the read of what the
// run creates needs ([refuseUnreadableCatalog]).
// Otherwise it reads where session places a table of a bare Replicated
// MergeTree engine, the types of the session's settings and the overflow
// modes that cut its limits, with the server's table functions and catalog
// tables where there are any ([readRemoteReads]), and returns
// the guard that reads the run's statements with them: a value it cannot read
// there leaves that engine, or every setting, refused, with the reason.
func (guard) ValidateSession(ctx context.Context, session replay.Session, scope replay.Scope) (replay.Guard, error) {
	cuts, err := refuseChangedSettings(ctx, session, scope)
	if err != nil {
		return nil, err
	}
	if err := refuseFixedDropSizes(ctx, session); err != nil {
		return nil, err
	}
	if err := refuseFixedStorageUUIDSetting(ctx, session); err != nil {
		return nil, err
	}
	if err := refuseMissingCleanupGrants(ctx, session, scope); err != nil {
		return nil, err
	}
	if err := refuseUnreadableCatalog(ctx, session, scope); err != nil {
		return nil, err
	}
	reads, err := readRemoteReads(ctx, session, cuts)
	if err != nil {
		return nil, err
	}
	return sessionGuard{
		reads:     reads,
		placement: readKeeperPlacement(ctx, session),
		server:    serverReader{ctx: ctx, session: session, settings: readSettingCatalog(ctx, session)},
	}, nil
}

// sessionGuard is the guard for the statements of a run on the session whose
// placement it holds, and which reads each statement it accepts on that
// session too; see server_reading.go.
type sessionGuard struct {
	// reads hold the overflow modes the session's limits are cut by
	// ([refuseCutStatement]), and what the guard reads of the server where
	// there are any ([refuseRemoteRead]).
	reads     remoteReads
	placement keeperPlacement
	server    serverReader
}

// Validate is [guard.Validate] with the session's placement, which decides a
// table of a Replicated MergeTree engine, and refuses a statement it accepts
// when the server reads it otherwise.
func (g sessionGuard) Validate(stmt string, scope replay.Scope) error {
	tokens, err := statementTokens(stmt)
	if err != nil {
		return err
	}
	if err := refuseUnreadCharacter(stmt, tokens, scope); err != nil {
		return err
	}
	if err := validateClickHouseReplayStatement(tokens, scope, g.placement); err != nil {
		return err
	}
	if err := refuseCutStatement(tokens, g.reads.modes); err != nil {
		return err
	}
	if err := refuseRemoteRead(tokens, g.reads, scope.Database); err != nil {
		return err
	}
	if err := refuseUntypedSetting(tokens, scope, g.server.settings); err != nil {
		return err
	}
	return g.server.confirm(stmt, tokens, scope, g.placement)
}

// Rewrite gives a statement that creates a table of a Replicated MergeTree
// engine on an Atomic database a fresh table UUID, which the server needs to
// expand {uuid} in the replica path and which makes the path new. It leaves
// every other statement as written, and a statement that names a UUID too,
// so a rewritten statement is not rewritten again.
func (g sessionGuard) Rewrite(stmt string, _ replay.Scope) string {
	return rewriteReplicatedTable(stmt, g.placement)
}

// ConfineMetadataTable removes the replica path and replica name from the
// engine of a migrator's own table; see [confineMetadataTable].
func (guard) ConfineMetadataTable(stmt string) string {
	return confineMetadataTable(stmt)
}

// ConfineMetadataTable is [guard.ConfineMetadataTable]: what it removes does
// not depend on the session.
func (sessionGuard) ConfineMetadataTable(stmt string) string {
	return confineMetadataTable(stmt)
}

// statementTokens returns the tokens of stmt the guard reads, and refuses a
// statement whose tokens depend on a reading [otherReadings] lists.
//
// The guard does not decide such a statement on one reading, whatever it
// holds, and a run that trusts its SQL is refused it too, since the refusal is
// about what the statement says, not about where its effects land.
func statementTokens(stmt string) ([]lexer.Token, error) {
	tokens := replay.Tokens(stmt, lexerOptions())
	for _, other := range otherReadings {
		options := lexerOptions()
		other.read(&options)
		if !slices.EqualFunc(tokens, replay.Tokens(stmt, options), sameToken) {
			refusal := other.refusal
			return nil, &refusal
		}
	}
	return tokens, nil
}

// otherReadings are the readings of a statement that differ from the
// descriptor's and that a server the replay may reach, or a reader on the
// way to it, takes. Each changes the lexer options the descriptor gives, and
// a statement whose tokens differ under one is refused with its refusal.
//
// ClickHouse reads a block comment that holds /* as one comment that ends at
// its matching */, and the lexer reads it that way too. A reader that ends
// the comment at the first */ reads text the server skips: an engine name
// followed by a commented-out argument list reads as a bare engine there,
// while the server creates the table at the replica path the list names.
//
// ClickHouse 24.10 reads a heredoc tag of any bytes but a dollar sign
// ([lexer.AnyByteHeredocDollarTags]), where 26.11 reads `$a-b$` as the name
// `$a`, a minus and the name `b$`. The descriptor follows 26.11, so on 24.10
// a statement such as `... DEFAULT $a-b$ /* $a-b$) ENGINE = URL(...) -- */`
// creates a URL table the 26.11 reading does not see.
var otherReadings = []struct {
	read    func(options *lexer.Options)
	refusal replay.Refusal
}{
	{
		read: func(options *lexer.Options) { options.NestedBlockComments = false },
		refusal: replay.Refusal{
			Dialect:   platform.ClickHouse,
			Operation: "nested block comment",
			Reason: "ClickHouse ends a block comment that holds /* at its matching */, " +
				"and a reader that ends it at the first */ reads other statements and arguments",
			Remedy: "remove the /* inside the comment",
		},
	},
	{
		read: func(options *lexer.Options) { options.DollarTags = lexer.AnyByteHeredocDollarTags },
		refusal: replay.Refusal{
			Dialect:   platform.ClickHouse,
			Operation: "heredoc tag",
			Reason: "ClickHouse 24.10 reads a heredoc tag of any characters but a dollar sign, such as $a-b$, " +
				"where 26.11 reads only letters, digits and underscores, so the two read other statements and arguments",
			Remedy: "spell the heredoc tag with letters, digits and underscores only",
		},
	},
}

// sameToken reports two tokens of the same type and text.
func sameToken(a, b lexer.Token) bool {
	return a.Type == b.Type && a.Value == b.Value
}

// lexerOptions reads backslash escapes in string literals, and the comment
// markers the ClickHouse descriptor lists.
func lexerOptions() lexer.Options {
	return dialectlexer.Options(platform.ClickHouse)
}
