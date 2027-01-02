package main

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// separator is the character that separates nested schemas, which the engine
// declares where a read leaves some out.
func (o *documentOwner) separator() string {
	if len(o.unread) == 0 {
		return ""
	}
	return schemaSeparator
}

// sessionRules are the identifier rules of a session under the host of ctx: a
// host that reads no subtree region receives no separator.
func (o *documentOwner) sessionRules(ctx context.Context) *protocol.IdentifierRules {
	if !o.subtrees(ctx) {
		return identifierRules("")
	}
	return identifierRules(o.separator())
}

// subtrees reports whether the engine's schemas nest and the host of ctx
// reads a coverage region that covers a schema and everything below it.
func (o *documentOwner) subtrees(ctx context.Context) bool {
	return len(o.unread) != 0 && slices.Contains(provider.HostFeatures(ctx), provider.SchemaSubtreeCoverageFeature)
}

// readFeatures are the features of a session and its reads under the host of
// ctx.
func (o *documentOwner) readFeatures(ctx context.Context) []string {
	features := o.engineFeatures()
	if o.subtrees(ctx) {
		return features
	}
	return slices.DeleteFunc(features, func(feature string) bool { return feature == provider.SchemaSubtreeCoverageFeature })
}

// leftOut reports whether a read leaves a schema out.
func (o *documentOwner) leftOut(schema string) bool {
	return slices.ContainsFunc(o.unread, func(unread string) bool { return provider.SchemaWithin(unread, schema, schemaSeparator) })
}

// inspectSchemas reads the collections of every schema the read does not
// leave out. Where the host reads subtree regions, the read claims the whole
// store and names each schema it left out as unknown with all below it.
// Otherwise it claims the schemas that hold a collection, one by one, and
// nothing of a schema that does not exist.
func (o *documentOwner) inspectSchemas(ctx context.Context, path string, current *state) *protocol.Schema {
	region := func(schema string, subtree bool, knowledge *protocol.ModelKnowledge) *protocol.ModelNamespaceKnowledge {
		return &protocol.ModelNamespaceKnowledge{Knowledge: knowledge, Scope: &protocol.ModelNamespace{SchemaSubtree: subtree,
			Database: &protocol.NamespaceComponent{Source: path, Normalized: path}, Schema: &protocol.NamespaceComponent{Source: schema, Normalized: schema}}}
	}
	complete := &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}
	kind := &protocol.ModelKindCoverage{Model: modelOf(collectionKind, protocol.ValueInput_OBSERVED),
		Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED, Reason: "the read lists the schemas it read"}}
	snapshot := &protocol.Schema{Complete: true, Engine: engineID, TargetFeatures: o.readFeatures(ctx),
		Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED, Kinds: []*protocol.ModelKindCoverage{kind}}}
	claimed := make(map[string]bool)
	if o.subtrees(ctx) {
		kind.Regions = append(kind.Regions, region("", true, complete))
		for _, schema := range o.unread {
			kind.Regions = append(kind.Regions, region(schema, true, &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED, Reason: "the read leaves this schema out"}))
		}
	}
	for _, stored := range current.collections() {
		if o.leftOut(stored.Schema) {
			continue
		}
		if !o.subtrees(ctx) && !claimed[stored.Schema] {
			claimed[stored.Schema] = true
			kind.Regions = append(kind.Regions, region(stored.Schema, false, complete))
		}
		owner := o.collectionOwner(stored.Schema, stored.Name)
		owner.Database = path
		snapshot.NativeObjects = append(snapshot.NativeObjects, envelope(collectionKind, protocol.ValueInput_OBSERVED, owner,
			payload{Capacity: &stored.Capacity, Shape: stored.Shape, Instance: stored.Instance}))
		snapshot.Coverage.Subjects = append(snapshot.Coverage.Subjects, &protocol.ModelSubjectCoverage{Kind: collectionKind, Subject: proto.CloneOf(owner),
			NormalizedSubject: proto.CloneOf(owner), Knowledge: complete})
	}
	return snapshot
}

// established reports whether coverage knows whether the store holds the
// collection of subject: in every source of the kind, a matching region is
// complete and none is unknown, or, where no region matches, the knowledge
// outside them is complete. A request names one store, so a region is matched
// by its schema.
func established(coverage *protocol.ComparisonCoverage, subject *protocol.ComparisonIdentity) bool {
	for _, kind := range coverage.GetKinds() {
		if kind.GetModel().GetKind() != collectionKind {
			continue
		}
		for _, source := range kind.GetSources() {
			if !establishedBy(source, subject.GetSchema().GetNormalized()) {
				return false
			}
		}
	}
	return true
}

func establishedBy(source *protocol.ComparisonKnowledgeSource, schema string) bool {
	matched := false
	for _, region := range source.GetRegions() {
		scope := region.GetScope()
		within := scope.GetSchema() == nil || scope.GetSchema().GetNormalized() == schema ||
			scope.GetSchemaSubtree() && provider.SchemaWithin(scope.GetSchema().GetNormalized(), schema, schemaSeparator)
		if !within {
			continue
		}
		if region.GetKnowledge().GetState() != protocol.ModelKnowledge_COMPLETE {
			return false
		}
		matched = true
	}
	return matched || source.GetOutside().GetState() == protocol.ModelKnowledge_COMPLETE
}
