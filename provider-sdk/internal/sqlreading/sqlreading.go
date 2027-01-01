// Package sqlreading holds what both ends of the transport do to the reading of a
// SQL document.
package sqlreading

import (
	"slices"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// WithoutRepeatedMemberships returns a SQL reading whose roles list each group
// once, at its first place, and result itself when no role repeats one. A
// document may grant one group to a role twice, which states one membership.
// A reading may say so, and the declaration a host sends back may not, so the
// SDK's client and server pass each reading through this function. result is
// never changed.
func WithoutRepeatedMemberships(result *protocol.SQLSchema) *protocol.SQLSchema {
	repeats := func(role *protocol.SQLRole) bool {
		return len(distinctGroups(role.GetMemberOf())) != len(role.GetMemberOf())
	}
	if !slices.ContainsFunc(result.GetRoles(), repeats) {
		return result
	}
	result = proto.CloneOf(result)
	for _, role := range result.GetRoles() {
		role.MemberOf = distinctGroups(role.GetMemberOf())
	}
	return result
}

// distinctGroups is groups without the later copies of a name.
func distinctGroups(groups []string) []string {
	var distinct []string
	for _, group := range groups {
		if !slices.Contains(distinct, group) {
			distinct = append(distinct, group)
		}
	}
	return distinct
}
