package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"example.com/ptah-fixture-provider/backend"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// statementPrefix opens every statement the program's executor reads.
const statementPrefix = "FIXTURE "

// statement is one change to a common object, as the program writes it in
// a unit: `FIXTURE {...};`.
type statement struct {
	Op         string   `json:"op"`
	Kind       string   `json:"kind,omitempty"`
	Table      string   `json:"table,omitempty"`
	Name       string   `json:"name"`
	Body       string   `json:"body,omitempty"`
	Text       string   `json:"text,omitempty"`
	Login      bool     `json:"login,omitempty"`
	Member     string   `json:"member,omitempty"`
	Privileges []string `json:"privileges,omitempty"`
	Columns    []string `json:"columns,omitempty"`
	WithOption bool     `json:"with_option,omitempty"`
	// Check is the level of a view's check option.
	Check string `json:"check,omitempty"`
}

// destructive are the statements that take state away, which the analyzer
// says so of.
var destructive = []string{"drop_view", "drop_materialized_view", "drop_role", "revoke", "remove_member"}

// Render writes each common object change as one statement and leaves every
// other change to the base fixture. The units are text in every form.
func (p *commonObjects) Render(ctx context.Context, request *protocol.RenderRequest) (*protocol.RenderResult, error) {
	result := &protocol.RenderResult{Complete: true}
	for _, change := range request.GetChanges() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		common := change.GetCommonObject()
		if common == nil {
			rendered, err := p.Provider.Render(ctx, &protocol.RenderRequest{Engine: request.GetEngine(), TargetFeatures: request.GetTargetFeatures(), Changes: []*protocol.Change{change}})
			if err != nil {
				return nil, err
			}
			result.Units = append(result.Units, rendered.GetUnits()...)
			continue
		}
		written, err := writeStatement(common)
		if err != nil {
			return nil, err
		}
		result.Units = append(result.Units, &protocol.Unit{ChangeId: change.GetId(), Body: &protocol.Unit_Sql{Sql: written}})
	}
	return result, nil
}

// writeStatement spells one change. The program keeps login alone of a
// role's attributes, so it refuses a role that declares another, or a
// password, and the change of another. An engine with common table identity
// has no schema.validate of its own: the host validates a declaration by
// rendering it, so this refusal is the provider's judgment of the role.
//
//nolint:gocyclo // One case per protocol change keeps the fixture statement vocabulary in one place.
func writeStatement(change *protocol.CommonObjectChange) (string, error) {
	var written statement
	switch operation := change.GetOperation().(type) {
	case *protocol.CommonObjectChange_CreateView:
		view := operation.CreateView.GetView()
		if view.GetWithCheck() && !viewCheckOptions() {
			return "", fmt.Errorf("view %s: a fixture view has no check option", view.GetName())
		}
		written = statement{Op: "create_view", Name: view.GetName(), Body: view.GetBody(), Text: view.GetComment(), Check: checkOptions[view.GetCheckOption()]}
		switch {
		case view.GetMaterialized():
			written.Op = "create_materialized_view"
		case operation.CreateView.GetReplace():
			written.Op = "replace_view"
		}
	case *protocol.CommonObjectChange_DropView:
		written = statement{Op: "drop_view", Name: operation.DropView.GetName()}
		if operation.DropView.GetKind() == "materialized_view" {
			written.Op = "drop_materialized_view"
		}
	case *protocol.CommonObjectChange_CreateSequence:
		written = statement{Op: "create_sequence", Name: operation.CreateSequence.GetName(), Text: operation.CreateSequence.GetOwnedBy()}
	case *protocol.CommonObjectChange_AlterSequence:
		written = statement{Op: "alter_sequence", Name: operation.AlterSequence.GetSequence().GetName(), Text: operation.AlterSequence.GetDesired().GetOwnedBy()}
	case *protocol.CommonObjectChange_DropSequence:
		written = statement{Op: "drop_sequence", Name: operation.DropSequence.GetName()}
	case *protocol.CommonObjectChange_CreateRole:
		role := operation.CreateRole.GetRole()
		if operation.CreateRole.GetPassword() != "" || role.GetPasswordDeclared() || role.GetSuperuser() || role.GetCreateDb() || role.GetCreateRole() || role.GetReplication() {
			return "", fmt.Errorf("role %s: A fixture role has a login and nothing else", role.GetName())
		}
		written = statement{Op: "create_role", Kind: principalKinds[role.GetGroup()], Name: role.GetName(), Login: role.GetLogin(), Text: role.GetComment()}
	case *protocol.CommonObjectChange_AlterRole:
		if !slices.Equal(operation.AlterRole.GetChanged(), []string{"login"}) {
			return "", fmt.Errorf("a fixture role changes only its login")
		}
		written = statement{Op: "alter_role", Name: operation.AlterRole.GetDesired().GetName(), Login: operation.AlterRole.GetDesired().GetLogin()}
	case *protocol.CommonObjectChange_DropRole:
		written = statement{Op: "drop_role", Kind: operation.DropRole.GetKind(), Name: operation.DropRole.GetName()}
	case *protocol.CommonObjectChange_AddMember:
		written = statement{Op: "add_member", Name: operation.AddMember.GetGroup(), Member: operation.AddMember.GetMember()}
	case *protocol.CommonObjectChange_RemoveMember:
		written = statement{Op: "remove_member", Name: operation.RemoveMember.GetGroup(), Member: operation.RemoveMember.GetMember()}
	case *protocol.CommonObjectChange_Grant:
		written = grantStatement("grant", operation.Grant)
	case *protocol.CommonObjectChange_Revoke:
		written = grantStatement("revoke", operation.Revoke)
	case *protocol.CommonObjectChange_SetComment:
		object := operation.SetComment.GetObject()
		written = statement{Op: "comment", Kind: object.GetKind(), Name: object.GetName(), Text: operation.SetComment.GetText()}
		if object.GetKind() == "column" {
			written.Table = object.GetPath()[0]
		}
	default:
		return "", fmt.Errorf("the fixture has no %T", operation)
	}
	encoded, err := json.Marshal(written)
	if err != nil {
		return "", err
	}
	return statementPrefix + string(encoded) + ";", nil
}

// checkOptions are the levels of a view's check option as the program writes
// and reads them.
var checkOptions = map[protocol.SQLView_CheckOption]string{protocol.SQLView_CASCADED: "CASCADED", protocol.SQLView_LOCAL: "LOCAL"}

// principalKinds names a principal by whether it is a group.
var principalKinds = map[bool]string{false: "role", true: "group"}

func grantStatement(op string, grant *protocol.SQLGrant) statement {
	return statement{Op: op, Kind: grant.GetTarget().GetKind(), Name: grant.GetTarget().GetName(), Member: grant.GetRole(),
		Privileges: slices.Clone(grant.GetPrivileges()), Columns: slices.Clone(grant.GetColumns()), WithOption: grant.GetWithGrantOption()}
}

// readStatement reads a unit the program wrote, and reports whether sql is one.
func readStatement(sql string) (statement, bool, error) {
	text, found := strings.CutPrefix(strings.TrimSpace(sql), statementPrefix)
	if !found {
		return statement{}, false, nil
	}
	text, terminated := strings.CutSuffix(text, ";")
	if !terminated {
		return statement{}, true, fmt.Errorf("an unterminated fixture statement")
	}
	var read statement
	decoder := json.NewDecoder(bytes.NewReader([]byte(text)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&read); err != nil {
		return statement{}, true, err
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return statement{}, true, fmt.Errorf("unexpected content after the fixture statement")
	}
	return read, true, nil
}

// AnalyzeSQL reads a source that is one of the program's statements as one
// statement whose safety its operation says, and leaves every other source to
// the base fixture.
func (p *commonObjects) AnalyzeSQL(ctx context.Context, request *protocol.AnalyzeSQLRequest) (*protocol.SQLAnalysis, error) {
	result := &protocol.SQLAnalysis{Complete: true}
	for _, source := range request.GetSources() {
		read, own, err := readStatement(source)
		if err != nil {
			return nil, err
		}
		if !own {
			analyzed, err := p.Provider.AnalyzeSQL(ctx, &protocol.AnalyzeSQLRequest{Engine: request.GetEngine(), Sources: []string{source}})
			if err != nil {
				return nil, err
			}
			result.Files = append(result.Files, analyzed.GetFiles()...)
			continue
		}
		start := strings.Index(source, statementPrefix)
		end := strings.LastIndex(source, ";") + 1
		safety := protocol.SQLStatement_BEHAVIORAL
		if slices.Contains(destructive, read.Op) {
			safety = protocol.SQLStatement_DESTRUCTIVE
		}
		words := []string{"FIXTURE", strings.ToUpper(read.Op)}
		result.Files = append(result.Files, &protocol.SQLFile{Statements: []*protocol.SQLStatement{{
			Start: uint32(start), End: uint32(end), Line: uint32(1 + strings.Count(source[:start], "\n")), // #nosec G115 -- a unit is far below 4 GiB
			Words: words, SourceWords: []string{"FIXTURE", read.Op}, Canonical: strings.Join(words, " "), Safety: safety,
			Reason: "The fixture changes a common object"}}})
	}
	return result, nil
}

// Execute runs the units in order. A statement of the program changes the
// database's views or its kept state; every other unit runs on the base
// fixture. A failure stops the batch after the units it applied.
func (p *commonObjects) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	var applied uint32
	for _, unit := range request.GetUnits() {
		read, own, err := readStatement(unit.GetSql())
		if err != nil {
			return &protocol.Execution{Outcome: outcomeAfter(applied), AppliedCount: applied, DiagnosticCode: "fixture.statement"}, nil
		}
		if !own {
			single := &protocol.ExecuteRequest{SessionId: request.GetSessionId(), RequestId: request.GetRequestId(), TransactionId: request.GetTransactionId(),
				Units: []*protocol.Unit{unit}, StatementTimeoutNanoseconds: request.GetStatementTimeoutNanoseconds()}
			execution, err := p.Provider.Execute(ctx, single)
			if err != nil || execution.GetOutcome() != protocol.Execution_APPLIED {
				return &protocol.Execution{Outcome: outcomeAfter(applied), AppliedCount: applied, DiagnosticCode: execution.GetDiagnosticCode()}, err
			}
			if table, dropped := droppedTable(unit.GetSql()); dropped {
				err = p.WithSession(ctx, request.GetSessionId(), request.GetTransactionId(), func(access backend.Access) error { return dropTableState(access, table) })
				if err != nil {
					return &protocol.Execution{Outcome: protocol.Execution_PARTIAL, AppliedCount: applied + 1, DiagnosticCode: "fixture.common-object"}, nil
				}
			}
			applied++
			continue
		}
		err = p.WithSession(ctx, request.GetSessionId(), request.GetTransactionId(), func(access backend.Access) error { return apply(ctx, access, read) })
		if err != nil {
			return &protocol.Execution{Outcome: outcomeAfter(applied), AppliedCount: applied, DiagnosticCode: "fixture.common-object"}, nil
		}
		applied++
	}
	return &protocol.Execution{Outcome: protocol.Execution_APPLIED, AppliedCount: applied}, nil
}

// droppedTable is the table a DROP TABLE the base fixture wrote names, and
// reports whether sql is one.
func droppedTable(sql string) (string, bool) {
	quoted, dropped := strings.CutPrefix(strings.TrimSpace(sql), "DROP TABLE ")
	quoted, terminated := strings.CutSuffix(quoted, ";")
	if !dropped || !terminated || len(quoted) < 2 || quoted[0] != '"' || quoted[len(quoted)-1] != '"' {
		return "", false
	}
	return strings.ReplaceAll(quoted[1:len(quoted)-1], `""`, `"`), true
}

// dropTableState removes grants and comments that belong to a dropped table.
func dropTableState(access backend.Access, table string) error {
	held, err := loadState(access.Path)
	if err != nil {
		return err
	}
	held.Grants = slices.DeleteFunc(held.Grants, func(grant stateGrant) bool { return grant.Kind == "table" && grant.Name == table })
	held.Comments = slices.DeleteFunc(held.Comments, func(comment stateComment) bool {
		return (comment.Kind == "table" && comment.Name == table) || (comment.Kind == "column" && comment.Table == table)
	})
	return saveState(access.Path, held)
}

func outcomeAfter(applied uint32) protocol.Execution_Outcome {
	if applied == 0 {
		return protocol.Execution_NOT_STARTED
	}
	return protocol.Execution_PARTIAL
}

// apply performs one statement: a view on the database, everything else on
// the kept state, which it writes back.
func apply(ctx context.Context, access backend.Access, read statement) error {
	held, err := loadState(access.Path)
	if err != nil {
		return err
	}
	switch read.Op {
	case "create_view", "replace_view":
		if read.Op == "replace_view" {
			if _, err := access.Querier.ExecContext(ctx, "DROP VIEW IF EXISTS "+quote(read.Name)); err != nil {
				return err
			}
		}
		if _, err := access.Querier.ExecContext(ctx, "CREATE VIEW "+quote(read.Name)+" AS "+read.Body); err != nil {
			return err
		}
		held.setComment(stateComment{Kind: "view", Name: read.Name, Text: read.Text})
		held.setCheckOption(read.Name, read.Check)
	case "drop_view":
		if _, err := access.Querier.ExecContext(ctx, "DROP VIEW "+quote(read.Name)); err != nil {
			return err
		}
		held.setComment(stateComment{Kind: "view", Name: read.Name})
		held.setCheckOption(read.Name, "")
		// A view's grants go with it, as an engine that keeps them in the
		// view's own access list drops them; a replacement in place keeps
		// them.
		held.Grants = slices.DeleteFunc(held.Grants, func(grant stateGrant) bool { return grant.Kind == "table" && grant.Name == read.Name })
	case "create_materialized_view":
		if held.matView(read.Name) >= 0 {
			return fmt.Errorf("materialized view %s exists", read.Name)
		}
		held.MatViews = append(held.MatViews, stateView{Name: read.Name, Body: read.Body})
		held.setComment(stateComment{Kind: "materialized_view", Name: read.Name, Text: read.Text})
	case "drop_materialized_view":
		i := held.matView(read.Name)
		if i < 0 {
			return fmt.Errorf("no materialized view %s", read.Name)
		}
		held.MatViews = slices.Delete(held.MatViews, i, i+1)
		held.setComment(stateComment{Kind: "materialized_view", Name: read.Name})
		// A materialized view's grants go with it, as a view's do.
		held.Grants = slices.DeleteFunc(held.Grants, func(grant stateGrant) bool { return grant.Kind == "table" && grant.Name == read.Name })
	case "grant", "revoke":
		if err := held.validateGrant(ctx, access.Querier, read); err != nil {
			return err
		}
		applyGrant(&held, read)
	case "comment":
		if err := held.requireTarget(ctx, access.Querier, read); err != nil {
			return err
		}
		held.setComment(stateComment{Kind: read.Kind, Table: read.Table, Name: read.Name, Text: read.Text})
	default:
		if err := held.applyRole(read); err != nil {
			return err
		}
	}
	return saveState(access.Path, held)
}

func (s *state) validateGrant(ctx context.Context, db backend.Querier, read statement) error {
	if read.Op == "revoke" {
		return nil
	}
	if s.role(read.Member) < 0 {
		return fmt.Errorf("no role %s", read.Member)
	}
	return s.requireTarget(ctx, db, read)
}

func (s *state) applyRole(read statement) error {
	switch read.Op {
	case "create_role":
		if s.role(read.Name) >= 0 {
			return fmt.Errorf("role %s exists", read.Name)
		}
		s.Roles = append(s.Roles, stateRole{Name: read.Name, Login: read.Login, Group: read.Kind == "group"})
		s.setComment(stateComment{Kind: "role", Name: read.Name, Text: read.Text})
	case "alter_role":
		i := s.role(read.Name)
		if i < 0 {
			return fmt.Errorf("no role %s", read.Name)
		}
		s.Roles[i].Login = read.Login
	case "drop_role":
		if s.role(read.Name) < 0 {
			return fmt.Errorf("no role %s", read.Name)
		}
		if slices.ContainsFunc(s.Grants, func(grant stateGrant) bool { return grant.Role == read.Name }) ||
			slices.ContainsFunc(s.Roles, func(role stateRole) bool {
				return slices.Contains(role.MemberOf, read.Name) || (role.Name == read.Name && len(role.MemberOf) != 0)
			}) {
			return fmt.Errorf("role %s still has grants or memberships", read.Name)
		}
		s.Roles = slices.DeleteFunc(s.Roles, func(role stateRole) bool { return role.Name == read.Name })
		s.setComment(stateComment{Kind: "role", Name: read.Name})
	case "add_member", "remove_member":
		i := s.role(read.Member)
		if i < 0 || s.role(read.Name) < 0 {
			return fmt.Errorf("no role %s or group %s", read.Member, read.Name)
		}
		s.Roles[i].MemberOf = slices.DeleteFunc(s.Roles[i].MemberOf, func(group string) bool { return group == read.Name })
		if read.Op == "add_member" {
			s.Roles[i].MemberOf = append(s.Roles[i].MemberOf, read.Name)
		}
	default:
		return fmt.Errorf("unknown fixture statement %s", read.Op)
	}
	return nil
}

// applyGrant adds or takes away each privilege of a statement on its object,
// or only the grant option of a revocation that names it.
func (s *state) requireTarget(ctx context.Context, db backend.Querier, read statement) error {
	var exists bool
	var err error
	switch read.Kind {
	case "role", "group":
		exists = s.role(read.Name) >= 0
	case "materialized_view":
		exists = s.matView(read.Name) >= 0
	case "column":
		err = db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pragma_table_info(?) WHERE name=?)", read.Table, read.Name).Scan(&exists)
	case "table":
		// Grants on a view carry the table kind as well.
		if read.Op == "grant" {
			exists = s.matView(read.Name) >= 0
			if !exists {
				err = db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type IN ('table','view') AND name=?)", read.Name).Scan(&exists)
			}
		} else {
			err = db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?)", read.Name).Scan(&exists)
		}
	case "view", "index":
		err = db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type=? AND name=?)", read.Kind, read.Name).Scan(&exists)
	}
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("no %s %s", read.Kind, read.Name)
	}
	for _, column := range read.Columns {
		if err := s.requireTarget(ctx, db, statement{Kind: "column", Table: read.Name, Name: column}); err != nil {
			return err
		}
	}
	return nil
}

func applyGrant(held *state, read statement) {
	for _, privilege := range read.Privileges {
		same := func(grant stateGrant) bool {
			return grant.Role == read.Member && grant.Privilege == privilege && grant.Kind == read.Kind && grant.Name == read.Name && slices.Equal(grant.Columns, read.Columns)
		}
		i := slices.IndexFunc(held.Grants, same)
		switch {
		case read.Op == "revoke" && read.WithOption && i >= 0:
			held.Grants[i].WithOption = false
		case read.Op == "revoke":
			held.Grants = slices.DeleteFunc(held.Grants, same)
		case i >= 0:
			held.Grants[i].WithOption = held.Grants[i].WithOption || read.WithOption
		default:
			held.Grants = append(held.Grants, stateGrant{Role: read.Member, Privilege: privilege, Kind: read.Kind, Name: read.Name,
				Columns: slices.Clone(read.Columns), WithOption: read.WithOption})
		}
	}
}

func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }
