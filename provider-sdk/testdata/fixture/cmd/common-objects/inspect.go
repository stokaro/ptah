package main

import (
	"context"
	"os"
	"slices"
	"strconv"
	"strings"

	"example.com/ptah-fixture-provider/backend"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// Inspect reports the tables as the base fixture does, and, to a host that
// lists the common-object wire, the database's views and the roles, grants
// and comments the program keeps, and to one that lists common access the
// owner FIXTURE_VIEW_OWNER names for each view. Every kind it carries is read
// completely.
// A comment whose object the read does not hold is left out, since the base
// executor drops a table without telling the file.
//
//nolint:gocognit // Views, roles and grants must describe the same fixture snapshot.
func (p *commonObjects) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	snapshot, err := p.Provider.Inspect(ctx, request)
	if err != nil || !slices.Contains(provider.HostFeatures(ctx), provider.CommonObjectsFeature) {
		return snapshot, err
	}
	observed := &protocol.ObservedCommonObjects{}
	observed.Sequences = heldSequences()
	owners := viewOwner() != "" && slices.Contains(provider.HostFeatures(ctx), provider.CommonAccessFeature)
	for _, kind := range commonKinds() {
		if kind == protocol.CommonObjectSupport_OBJECT_OWNER && !owners {
			continue
		}
		observed.Coverage = append(observed.Coverage, &protocol.CommonObjectCoverage{Kind: kind, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}})
	}
	err = p.WithSession(ctx, request.GetSessionId(), "", func(access backend.Access) error {
		views, err := readViews(ctx, access)
		if err != nil {
			return err
		}
		held, err := loadState(access.Path)
		if err != nil {
			return err
		}
		for _, view := range views {
			view.CheckOption = held.CheckOptions[view.GetIdentity().GetName()]
		}
		observed.Views = views
		if owners {
			for _, view := range views {
				observed.ObjectOwners = append(observed.ObjectOwners, &protocol.ObjectOwner{
					Object: &protocol.Reference{Engine: servedEngine(), Kind: "view", Name: view.GetIdentity().GetName()}, Owner: viewOwner(),
				})
			}
		}
		for _, view := range held.MatViews {
			observed.Views = append(observed.Views, &protocol.ObservedView{Identity: &protocol.Reference{Engine: servedEngine(), Kind: "materialized_view", Name: view.Name},
				Body: foldSpaces(view.Body)})
		}
		for _, role := range held.Roles {
			observed.Roles = append(observed.Roles, &protocol.ObservedRole{Name: role.Name, Login: role.Login, Group: role.Group,
				MemberOf: slices.Clone(role.MemberOf), Password: protocol.ObservedRole_PASSWORD_NONE})
		}
		observed.RolesOutOfScope = rolesOutOfScope()
		if len(observed.RolesOutOfScope) != 0 && slices.Contains(provider.HostFeatures(ctx), provider.RoleScopeReasonsFeature) {
			observed.RolesOutOfScopeReason = roleScopeReason()
		}
		for _, grant := range held.Grants {
			observed.Grants = append(observed.Grants, &protocol.ObservedGrant{Role: grant.Role, Privilege: grant.Privilege,
				Target: &protocol.Reference{Engine: servedEngine(), Kind: grant.Kind, Name: grant.Name}, WithGrantOption: grant.WithOption, Columns: slices.Clone(grant.Columns)})
		}
		for _, comment := range held.Comments {
			if object := commentedObject(snapshot, views, held, comment); object != nil {
				observed.Comments = append(observed.Comments, &protocol.ObjectComment{Object: object, Text: comment.Text})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	snapshot.CommonObjects = observed
	return snapshot, nil
}

// heldSequences is the one sequence FIXTURE_SEQUENCE_OWNER asks for, owned by a
// column of the schema it names, with the start FIXTURE_SEQUENCE_START gives.
func heldSequences() []*protocol.ObservedSequence {
	schema := os.Getenv("FIXTURE_SEQUENCE_OWNER")
	if schema == "" {
		return nil
	}
	sequence := &protocol.ObservedSequence{
		Identity: &protocol.Reference{Engine: servedEngine(), Kind: "sequence", Name: "items_seq"},
		DataType: "bigint",
		OwnedBy:  &protocol.Reference{Engine: servedEngine(), Kind: "column", Schema: schema, Path: []string{"items"}, Name: "id"},
	}
	if start, err := strconv.ParseInt(os.Getenv("FIXTURE_SEQUENCE_START"), 10, 64); err == nil {
		sequence.Start = &start
	}
	return []*protocol.ObservedSequence{sequence}
}

// rolesOutOfScope are the roles FIXTURE_ROLES_OUT_OF_SCOPE names, which the
// server holds outside the read's scope, as a YDB realm holds the database's
// users: the wire names them and carries none of their attributes.
func rolesOutOfScope() []string {
	return strings.FieldsFunc(os.Getenv("FIXTURE_ROLES_OUT_OF_SCOPE"), func(r rune) bool { return r == ',' })
}

// readViews reads each view and the query SQLite keeps for it, its spaces
// folded as PrepareCommonObjects folds a declared one.
func readViews(ctx context.Context, access backend.Access) ([]*protocol.ObservedView, error) {
	rows, err := access.Querier.QueryContext(ctx, "SELECT name, sql FROM sqlite_schema WHERE type = 'view' ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var views []*protocol.ObservedView
	for rows.Next() {
		var name, definition string
		if err := rows.Scan(&name, &definition); err != nil {
			return nil, err
		}
		_, body, _ := strings.Cut(definition, " AS ")
		views = append(views, &protocol.ObservedView{Identity: &protocol.Reference{Engine: servedEngine(), Kind: "view", Name: name}, Body: foldSpaces(body)})
	}
	return views, rows.Err()
}

// foldSpaces writes a query with its runs of white space as one space, which
// is how the program compares queries.
func foldSpaces(query string) string { return strings.Join(strings.Fields(query), " ") }

// commentedObject is the reference of the object a kept comment belongs to,
// or nil when the read does not hold it.
func commentedObject(snapshot *protocol.Schema, views []*protocol.ObservedView, held state, comment stateComment) *protocol.Reference {
	tableHeld := func(name string) (*protocol.Table, bool) {
		i := slices.IndexFunc(snapshot.GetTables(), func(table *protocol.Table) bool { return table.GetIdentity().GetName() == name })
		if i < 0 {
			return nil, false
		}
		return snapshot.GetTables()[i], true
	}
	switch comment.Kind {
	case "table":
		if _, found := tableHeld(comment.Name); found {
			return &protocol.Reference{Engine: servedEngine(), Kind: "table", Name: comment.Name}
		}
	case "column":
		if table, found := tableHeld(comment.Table); found && slices.ContainsFunc(table.GetColumns(), func(column *protocol.Column) bool { return column.GetName() == comment.Name }) {
			return &protocol.Reference{Engine: servedEngine(), Kind: "column", Path: []string{comment.Table}, Name: comment.Name}
		}
	case "view":
		if slices.ContainsFunc(views, func(view *protocol.ObservedView) bool { return view.GetIdentity().GetName() == comment.Name }) {
			return &protocol.Reference{Engine: servedEngine(), Kind: "view", Name: comment.Name}
		}
	case "materialized_view":
		if held.matView(comment.Name) >= 0 {
			return &protocol.Reference{Engine: servedEngine(), Kind: "materialized_view", Name: comment.Name}
		}
	case "role":
		if held.role(comment.Name) >= 0 {
			return &protocol.Reference{Engine: servedEngine(), Kind: "role", Name: comment.Name}
		}
	}
	return nil
}
