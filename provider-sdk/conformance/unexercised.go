package conformance

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"ptah.run/provider-sdk/provider"
)

// transportFeatures change how messages travel and not what a service does.
// The suite negotiates them on every connection, and resolves what they share
// in each reply.
var transportFeatures = []string{provider.LargeMessagesFeature, provider.SharedCoverageFeature, provider.ModelReferencesFeature}

// used records a call of the run: its method, and the features its request or
// its reply names as the ones it uses. The probes of every RPC and the calls
// that name an unknown session are not recorded, because a provider refuses
// them before its service does anything.
func (r *run) used(method string, messages ...proto.Message) {
	r.mu.Lock()
	r.methods[method] = true
	r.mu.Unlock()
	for _, message := range messages {
		r.usedFeature(targetFeatures(message)...)
	}
}

func (r *run) usedFeature(features ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, feature := range features {
		r.features[feature] = true
	}
}

// targetFeatures reads the target_features of a message, by which a request
// or a reply names the features it uses.
func targetFeatures(message proto.Message) []string {
	reflected := message.ProtoReflect()
	field := reflected.Descriptor().Fields().ByName("target_features")
	if field == nil || !field.IsList() || field.Kind() != protoreflect.StringKind {
		return nil
	}
	list := reflected.Get(field).List()
	named := make([]string, 0, list.Len())
	for i := range list.Len() {
		named = append(named, list.Get(i).String())
	}
	return named
}

// unexercised names the features the provider offers that the run did not put
// to use. An empty request reaches every RPC, and every answer to it but
// Unimplemented passes, so without this check a service that does nothing
// looks like one the suite checked. It fails no provider: what a run
// exercises is the configuration's choice.
func (r *run) unexercised() {
	r.mu.Lock()
	methods, features := r.methods, r.features
	r.mu.Unlock()
	served := make(map[string][]string)
	for _, entry := range probes() {
		if entry.feature != "" {
			served[entry.feature] = append(served[entry.feature], entry.method)
		}
	}
	var lines, unused []string
	offered := slices.Clone(r.full.GetFeatures())
	slices.Sort(offered)
	for _, feature := range offered {
		if serving, hasRPC := served[feature]; hasRPC {
			silent := slices.DeleteFunc(slices.Clone(serving), func(method string) bool { return methods[method] })
			if len(silent) != 0 {
				lines = append(lines, fmt.Sprintf("%s: %s received no request but an empty one", feature, strings.Join(silent, ", ")))
			}
			continue
		}
		if !features[feature] && !slices.Contains(transportFeatures, feature) {
			unused = append(unused, feature)
		}
	}
	if len(unused) != 0 {
		lines = append(lines, "no request or reply used "+strings.Join(unused, ", ")+"; only the description and its negotiation were checked")
	}
	if len(lines) == 0 {
		r.pass(checkExercised)
		return
	}
	r.add(checkExercised, NotApplicable, joinFailures(lines))
}
