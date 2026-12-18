package providerhost

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"ptah.run/core/renderer"
	"ptah.run/internal/migrationsplit"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

var _ migrationsplit.Encoder = (*session)(nil)

// migrationFormats returns the extensions of the native migration formats the
// engine declares. The negotiated description declares formats only when the
// host and the provider both list units.migration-format and
// units.migration-split.
func (t *target) migrationFormats() []string {
	formats := make([]string, 0, len(t.engine.GetMigrationFormats()))
	for _, format := range t.engine.GetMigrationFormats() {
		formats = append(formats, format.GetExtension())
	}
	return formats
}

// MigrationFormats returns the native migration formats the session's engine
// declares.
func (s *session) MigrationFormats() []string { return s.target.migrationFormats() }

// EncodeMigration asks the provider for the body of one migration file of
// format holding units. Each unit is encoded as an execution would send it,
// so a native operation reaches the provider as the value it executes.
//
// A body that is empty, or white space alone, is refused: a rollback refuses
// such a down file as one nobody wrote, so the file of a migration with no
// rollback has to hold something its format splits into no units.
func (s *session) EncodeMigration(
	ctx context.Context,
	format string,
	direction migrationsplit.Direction,
	description string,
	units []renderer.Fragment,
) (string, error) {
	if !slices.Contains(s.target.migrationFormats(), format) {
		return "", fmt.Errorf("engine %s declares no migration format %q", s.target.engine.GetId(), format)
	}
	for i, unit := range units {
		if len(unit.Inputs) != 0 {
			return "", fmt.Errorf("unit %d of the %s migration reads execution inputs, which a migration file cannot carry", i+1, direction)
		}
	}
	encoded, _, err := s.encodeUnits(ctx, units)
	if err != nil {
		return "", err
	}
	wireDirection := protocol.EncodeMigrationRequest_UP
	if direction == migrationsplit.Down {
		wireDirection = protocol.EncodeMigrationRequest_DOWN
	}
	reply, err := s.target.host.client.EncodeMigration(ctx, &protocol.EncodeMigrationRequest{
		Engine: s.target.engine.GetId(), Format: format, Direction: wireDirection, Description: description, Units: encoded,
	})
	if err != nil {
		return "", err
	}
	if refusal := reply.GetRefusal(); refusal != nil {
		if refusal.GetChangeId() == "" {
			return "", &migrationsplit.EncodeRefusalError{Format: format, Direction: direction, Reason: refusal.GetReason()}
		}
		// encodeUnits numbers the change IDs from zero, in order.
		index, err := strconv.Atoi(refusal.GetChangeId())
		if err != nil {
			return "", fmt.Errorf("%w: encode refusal names unknown change %q", provider.ErrProtocol, refusal.GetChangeId())
		}
		return "", &migrationsplit.EncodeRefusalError{Format: format, Direction: direction, Unit: index + 1, Reason: refusal.GetReason()}
	}
	if strings.TrimSpace(reply.GetBody()) == "" {
		return "", fmt.Errorf("engine %s wrote the %s migration in format %q as an empty file, which a rollback refuses as a file "+
			"nobody wrote; its provider has to write a file of no units as something its format splits into no units",
			s.target.engine.GetId(), direction, format)
	}
	return reply.GetBody(), nil
}

// ExecuteNative runs one unit of a native migration format outside any
// transaction. A dry-run session validates the unit and sends nothing.
func (s *session) ExecuteNative(ctx context.Context, unit migrationsplit.Native) error {
	return s.executeNative(ctx, "", unit)
}

// ExecuteNative runs one unit of a native migration format in the
// transaction.
func (t *transaction) ExecuteNative(ctx context.Context, unit migrationsplit.Native) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.executionReady(ctx); err != nil {
		return err
	}
	t.executionErr = t.session.executeNative(ctx, t.id, unit)
	return t.executionErr
}

// ExecuteNative runs the unit on the dry-run session, which validates it and
// sends nothing.
func (t dryTransaction) ExecuteNative(ctx context.Context, unit migrationsplit.Native) error {
	return t.session.ExecuteNative(ctx, unit)
}

// executeNative sends one native unit the provider split from a body. The
// unit's value is the provider's own and carries no input to resolve.
func (s *session) executeNative(ctx context.Context, transactionID string, unit migrationsplit.Native) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return fmt.Errorf("provider session is closed")
	}
	if err := s.lockError(); err != nil {
		return err
	}
	wire, err := s.nativeUnit(unit)
	if err != nil {
		return err
	}
	if s.IsDryRun() {
		return nil
	}
	return s.dispatchUnits(ctx, transactionID, &preparedExecution{units: []*protocol.Unit{wire}})
}

// nativeUnit is the execution unit of a native payload this host's split
// returned. A payload of any other origin, or one bound to another database
// context, is refused.
func (s *session) nativeUnit(unit migrationsplit.Native) (*protocol.Unit, error) {
	envelope, ok := unit.Value().(*protocol.Envelope)
	if !ok || envelope == nil {
		return nil, fmt.Errorf("%w: a native migration unit holds no provider value", provider.ErrProtocol)
	}
	if envelope.GetContext() != nil && !proto.Equal(envelope.GetContext(), s.remote.GetContext()) {
		return nil, fmt.Errorf("%w: native migration unit database context differs from the session", provider.ErrProtocol)
	}
	wire := &protocol.Unit{ChangeId: "0", Body: &protocol.Unit_Native{Native: proto.CloneOf(envelope)}}
	if err := provider.ValidateUnit(wire); err != nil {
		return nil, err
	}
	return wire, nil
}
