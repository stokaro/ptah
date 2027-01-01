# Architecture decision records

An ADR records a decision that shapes more than one package: the alternatives
weighed, the one chosen, and why. It exists so a later reader can tell a
decision from an accident, and so revisiting one starts from what was known at
the time rather than from a reconstruction.

A record is never edited to reflect a later change of mind. It is superseded by
a new record that names it, and its own status line is updated to point there.

| Number | Title | Status |
| --- | --- | --- |
| [0001](0001-canonical-schema-state-and-pipeline-boundaries.md) | Canonical schema state and pipeline boundaries | Proposed |
| [0002](0002-read-only-agent-mvp-scope-and-transport.md) | Read-only agent MVP scope, operation ownership, and transport | Accepted |
| [0003](0003-agent-surface-trust-boundaries.md) | Agent-surface trust boundaries and threat model | Accepted |
| [0004](0004-constrained-artifact-mutation.md) | Capability broker, artifact digests, and constrained mutation | Accepted |
| [0005](0005-agent-surface-inventory.md) | The agent-exposure inventory is generated, and classified by what a verb does to a database | Accepted |
| [0006](0006-one-authorized-agent-runtime.md) | One policy-bearing agent runtime, and an operator-bound database target | Accepted |
| [0007](0007-agent-error-taxonomy.md) | A closed agent error taxonomy, assigned at the sentinel and carried in `_meta` | Accepted |
| [0008](0008-agent-surface-promotion.md) | The agent surfaces are experimental, and these are the criteria that end that | Accepted |
| [0009](0009-remote-transport-authentication.md) | What a remote MCP transport would have to decide before it could exist | Superseded by 0018 |
| [0010](0010-retrieval-quality-is-not-a-schema-property.md) | Retrieval quality is not a property of the schema, and what follows for verification | Superseded by 0013 |
| [0011](0011-database-code-analysis-starts-from-what-the-tree-already-derives.md) | Database-code analysis starts from what the tree already derives | Proposed |
| [0012](0012-the-canonical-core-is-removed-and-the-shipping-pipeline-migrates-in-place.md) | The canonical core is removed, and the shipping pipeline migrates in place | Accepted |
| [0013](0013-inference-state-transitions-answer-with-their-provenance.md) | An inference-state transition answers with its provenance, and its approval binds to exact content | Accepted |
| [0014](0014-the-outbox-boundary-is-a-transaction-and-the-order-is-a-sequence.md) | The outbox boundary is a transaction, the order is a sequence, and the trigger does not watch itself | Accepted |
| [0015](0015-a-declared-fact-has-a-disposition-and-a-physical-object-has-one-emitter.md) | A declared fact carries a disposition, and a physical object has one emitter | Accepted |
| [0016](0016-an-outbox-event-lives-until-every-live-generation-has-passed-it.md) | An outbox event lives until every usable live feeder has passed it | Accepted |
| [0017](0017-a-chunked-corpus-is-a-set-per-source-row.md) | A chunked corpus is a set per source row, and the set is the unit of identity, correctness and replacement | Accepted |
| [0018](0018-the-session-is-the-unit-of-shared-agent-state.md) | The session is the unit of shared agent state, and Phase 9's deferred items are evaluated against it | Accepted |
| [0019](0019-a-declared-row-set-is-artifact-content.md) | A declared row set is artifact content, and a checkpoint carries the rows its successors read | Accepted |
| [0020](0020-row-access-policies-keep-their-engine-semantics.md) | Row-access policies keep their engine semantics | Proposed |
| [0021](0021-provider-recognition-does-not-authorize-execution.md) | Provider recognition does not authorize execution | Accepted |
| [0022](0022-provider-values-are-resolved-in-semantic-batches.md) | Provider values are resolved in semantic batches | Accepted |
| [0023](0023-engine-knowledge-moves-with-the-provider.md) | Engine knowledge moves with the provider | Proposed |
| [0024](0024-the-provider-owns-table-changes-through-one-lifecycle-service.md) | The provider owns table changes through one lifecycle service | Accepted |
| [0025](0025-a-provider-declares-the-source-syntax-it-owns.md) | A provider declares the source syntax it owns | Accepted |
| [0026](0026-official-providers-are-pinned-in-the-release-installed-explicitly-and-bundled-by-the-distribution.md) | Official providers are pinned in the release, installed explicitly, and bundled by the distribution | Superseded by 0031 |
| [0027](0027-a-provider-reads-the-sql-schema-documents-of-its-own-dialect.md) | A provider reads the SQL schema documents of its own dialect | Accepted |
| [0028](0028-a-provider-owns-how-rows-are-read-written-and-seeded.md) | A provider owns how rows are read, written and seeded | Accepted |
| [0029](0029-column-tables-need-no-protocol-change-and-the-address-stays-provider-owned.md) | Column tables need no protocol change, and the connection address stays provider-owned | Accepted |
| [0030](0030-ptah-compat-resolves-providers-through-the-native-pipeline.md) | ptah-compat resolves providers through the native pipeline | Accepted |
| [0031](0031-official-providers-are-installed-separately-and-ptah-pins-no-provider-release.md) | Official providers are installed separately, and Ptah pins no provider release | Accepted |
| [0032](0032-the-embedding-store-is-a-provider-service-and-the-host-keeps-the-lifecycle.md) | The embedding store is a provider service, and the host keeps the lifecycle | Accepted |
| [0033](0033-common-objects-reach-a-provider-through-the-common-wire.md) | Common objects reach a provider through the common wire | Accepted |
| [0034](0034-a-provider-renders-text-units-where-the-host-writes-text.md) | A provider renders text units where the host writes text | Accepted |
| [0035](0035-the-operators-planning-policy-reaches-the-provider.md) | The operator's planning policy reaches the provider | Accepted |
| [0036](0036-a-provider-claims-yaml-entry-keys-and-hcl-blocks.md) | A provider claims YAML entry keys and HCL blocks | Accepted |
| [0037](0037-a-provider-encodes-the-source-it-decodes.md) | A provider encodes the source it decodes | Accepted |
| [0038](0038-a-provider-runs-the-operators-statements-and-returns-what-they-read.md) | A provider runs the operator's statements and returns what they read | Accepted |
| [0039](0039-a-provider-declares-how-a-scope-names-its-objects-and-which-grants-name-them.md) | A provider declares how a scope names its objects and which grants name them | Accepted |
| [0040](0040-a-source-value-can-require-several-claimed-declarations.md) | A source value can require several claimed declarations | Accepted |
| [0041](0041-a-provider-plans-authored-declarations-without-inventing-observed-absence.md) | A provider plans authored declarations without inventing observed absence | Accepted |
| [0042](0042-access-observations-have-independent-coverage.md) | Access observations have independent coverage | Accepted |
| [0043](0043-sensitive-input-references-are-approved-before-values-are-bound.md) | Sensitive input references are approved before values are bound | Accepted |
| [0044](0044-lifecycle-operations-use-the-complete-common-sequence.md) | Lifecycle operations use the complete common sequence | Accepted |
| [0045](0045-a-provider-states-common-column-comparison-and-readback-semantics.md) | A provider states common column comparison and readback semantics | Accepted |
| [0046](0046-database-context-is-bound-before-provider-dependencies-are-used.md) | Database context is bound before provider dependencies are used | Accepted |
| [0047](0047-common-view-facets-retain-authored-and-observed-state.md) | Common view facets retain authored and observed state | Accepted |
| [0048](0048-common-column-observations-have-one-complete-wire-representation.md) | Common column observations have one complete wire representation | Accepted |
| [0049](0049-native-object-context-is-assessed-without-inventing-schema-differences.md) | Native object context is assessed without inventing schema differences | Accepted |
| [0050](0050-statement-style-reaches-feature-owners.md) | Statement style reaches feature owners | Proposed |
| [0051](0051-inspected-primary-keys-retain-their-common-order.md) | Inspected primary keys retain their common order | Proposed |
| [0052](0052-inspected-indexes-reach-the-host-and-index-changes-reach-the-table-owner.md) | Inspected indexes reach the host, and index changes reach the table owner | Proposed |
| [0053](0053-a-machine-readable-failure-names-why-the-target-could-not-be-opened.md) | A machine-readable failure names why the target could not be opened | Proposed |
| [0054](0054-a-filtered-read-carries-the-planning-context-it-does-not-compare.md) | A filtered read carries the planning context it does not compare | Proposed |
| [0055](0055-a-provider-splits-a-migration-body-into-the-units-its-engine-runs.md) | A provider splits a migration body into the units its engine runs | Proposed |
| [0056](0056-a-comparison-service-counts-the-objects-it-compares.md) | A comparison service counts the objects it compares | Proposed |
| [0057](0057-a-provider-spells-a-declared-index-kind-as-it-reports-a-held-one.md) | A provider spells a declared index's kind as it reports a held one | Proposed |
| [0058](0058-a-statement-argument-carries-the-type-its-caller-bound-it-at.md) | A statement argument carries the type its caller bound it at | Proposed |
| [0059](0059-a-provider-says-why-a-call-failed-in-text-it-wrote.md) | A provider says why a call failed, in text it wrote | Proposed |
| [0060](0060-a-table-owner-renames-an-index-in-place.md) | A table owner renames an index in place | Proposed |
| [0061](0061-a-failed-execution-says-why-in-text-the-provider-wrote.md) | A failed execution says why, in text the provider wrote | Proposed |
| [0062](0062-a-provider-reverses-the-changes-its-comparison-returned.md) | A provider reverses the changes its comparison returned | Proposed |
| [0063](0063-a-read-names-the-tables-it-leaves-out.md) | A read names the tables it leaves out | Proposed |
| [0064](0064-a-read-covers-a-directory-and-everything-below-it.md) | A read covers a directory and everything below it | Proposed |
| [0065](0065-a-filtered-read-reports-the-objects-of-its-database.md) | A filtered read reports the objects of its database | Proposed |
| [0066](0066-a-sql-schema-reading-carries-the-facets-of-its-tables.md) | A SQL schema reading carries the facets of its tables | Proposed |
| [0067](0067-a-provider-counts-what-its-values-hold.md) | A provider counts what its values hold | Proposed |
| [0068](0068-an-inspected-index-carries-its-own-facets.md) | An inspected index carries its own facets | Proposed |
| [0069](0069-a-provider-scans-the-sql-text-of-its-engine.md) | A provider scans the SQL text of its engine | Proposed |
| [0070](0070-a-provider-states-the-capabilities-its-engine-is-planned-with-offline.md) | A provider states the capabilities its engine is planned with offline | Proposed |
| [0071](0071-a-declared-password-travels-as-an-execution-input.md) | A declared password travels as an execution input | Proposed |
| [0072](0072-a-provider-claims-the-platform-group-of-a-table.md) | A provider claims the platform group of a table | Proposed |
| [0073](0073-a-lint-check-says-who-opens-each-files-transaction.md) | A lint check says who opens each file's transaction | Proposed |
| [0074](0074-a-provider-claims-the-index-kinds-it-models.md) | A provider claims the index kinds it models | Proposed |
| [0075](0075-a-provider-names-the-identities-its-models-had-before.md) | A provider names the identities its models had before | Proposed |
| [0076](0076-a-provider-says-why-a-read-leaves-roles-out.md) | A provider says why a read leaves roles out | Proposed |
| [0077](0077-a-provider-says-where-its-go-directives-stand.md) | A provider says where its Go directives stand | Proposed |
| [0078](0078-a-provider-plans-the-change-of-a-primary-key.md) | A provider plans the change of a primary key | Proposed |
| [0079](0079-a-described-model-travels-by-reference.md) | A described model travels by reference, and a schema fits one message | Proposed |
| [0080](0080-a-call-that-grows-with-a-schema-is-bounded-by-its-caller.md) | A call that grows with a schema is bounded by its caller | Proposed |
| [0081](0081-a-planning-service-reads-the-outlines-of-its-tables.md) | A planning service reads the outlines of its tables | Proposed |
| [0082](0082-a-call-validates-its-request-once-on-each-side.md) | A call validates its request once on each side | Proposed |
| [0083](0083-a-list-of-coverage-kinds-travels-once-per-message.md) | A list of coverage kinds travels once per message | Proposed |
| [0084](0084-a-captured-claim-names-a-providers-model-by-the-identity-the-provider-owns.md) | A captured claim names a provider's model by the identity the provider owns | Proposed |
| [0085](0085-a-schema-read-does-not-depend-on-the-connecting-role.md) | A schema read does not depend on the connecting role | Accepted |
| [0086](0086-a-rehearsal-moves-the-targets-values-into-its-dev-realm.md) | A rehearsal moves the target's values into its dev realm | Proposed |
| [0087](0087-a-mysql-family-read-refuses-what-the-account-cannot-see.md) | A MySQL-family read refuses what the account cannot see | Accepted |
| [0088](0088-a-read-reports-the-foreign-keys-and-checks-a-table-holds.md) | A read reports the foreign keys and checks a table holds | Proposed |
| [0089](0089-a-provider-plans-the-constraint-changes-of-a-table-it-owns.md) | A provider plans the constraint changes of a table it owns | Proposed |
| [0090](0090-a-provider-decides-whether-two-checks-are-one.md) | A provider decides whether two checks are one | Proposed |
| [0091](0091-an-engine-states-the-nulls-order-of-every-index-key.md) | An engine states the NULLS order of every index key | Proposed |
| [0092](0092-a-provider-is-checked-by-a-suite-that-acts-as-a-strict-host.md) | A provider is checked by a suite that acts as a strict host | Proposed |
| [0093](0093-an-engines-namespaces-travel-on-the-common-object-wire.md) | An engine's namespaces travel on the common-object wire | Proposed |
| [0094](0094-an-engine-claims-a-table-clause-of-the-shared-sql-grammar.md) | An engine claims a table clause of the shared SQL grammar | Proposed |
| [0095](0095-a-read-reserves-the-seed-ledger.md) | A read reserves the seed ledger | Proposed |
| [0096](0096-an-engine-states-a-partial-indexs-predicate-as-its-server-holds-it.md) | An engine states a partial index's predicate as its server holds it | Proposed |
| [0097](0097-a-relative-address-resolves-against-the-hosts-working-directory.md) | A relative address resolves against the host's working directory | Proposed |
| [0098](0098-a-linked-engine-is-a-release-lines-evidence.md) | A linked engine is a release line's evidence | Proposed |
| [0099](0099-an-engine-states-how-it-builds-an-enum-column.md) | An engine states how it builds an enum column | Proposed |
| [0100](0100-a-read-reports-the-unique-constraints-an-engine-keeps-apart-from-its-indexes.md) | A read reports the UNIQUE constraints an engine keeps apart from its indexes | Proposed |
| [0101](0101-the-sdk-servers-refusal-of-a-request-is-not-the-providers.md) | The SDK server's refusal of a request is not the provider's | Proposed |
| [0102](0102-the-provider-contract-freezes-with-ptah-1-0-and-keeps-major-25.md) | The provider contract freezes with Ptah 1.0 and keeps major 25 (the major: 0127) | Accepted |
| [0103](0103-a-column-comparison-states-collation-apart-from-the-type.md) | A column comparison states collation apart from the type | Proposed |
| [0104](0104-a-declared-view-states-the-level-of-its-check-option.md) | A declared view states the level of its check option | Proposed |
| [0105](0105-a-comparison-knows-every-relation-the-desired-schema-declares.md) | A comparison knows every relation the desired schema declares | Proposed |
| [0106](0106-a-planning-service-owns-tables-without-a-table-setting.md) | A planning service owns tables without a table setting | Proposed |
| [0107](0107-the-lock-check-of-an-engine-one-process-holds-contends-from-that-process.md) | The lock check of an engine one process holds contends from that process | Proposed |
| [0108](0108-a-provider-decides-whether-two-view-queries-are-one.md) | A provider decides whether two view queries are one | Proposed |
| [0109](0109-a-comparison-knows-the-declared-objects-of-another-comparisons-models.md) | A comparison knows the declared objects of another comparison's models | Proposed |
| [0110](0110-a-render-reports-what-it-leaves-out.md) | A render reports what it leaves out | Proposed |
| [0111](0111-a-planning-service-receives-the-grants-of-each-held-table.md) | A planning service receives the grants of each held table | Proposed |
| [0112](0112-a-sql-reading-returns-the-password-a-document-gives-a-role.md) | A SQL reading returns the password a document gives a role | Proposed |
| [0113](0113-an-engine-states-how-its-server-reads-a-schema-documents-statements.md) | An engine states how its server reads a schema document's statements | Proposed |
| [0114](0114-a-host-that-lists-no-two-way-feature-is-the-narrowest-host.md) | A host that lists no two-way feature is the narrowest host | Proposed |
| [0115](0115-a-provider-engine-states-the-lexical-rules-of-its-text.md) | A provider engine states the lexical rules of its text | Proposed |
| [0116](0116-an-engine-states-where-its-connection-reads-capabilities.md) | An engine states where its connection reads capabilities | Proposed |
| [0117](0117-a-comparison-keeps-what-its-desired-side-requires-on-both-sides.md) | A comparison keeps what its desired side requires on both sides | Proposed |
| [0118](0118-a-view-query-comparison-receives-the-declared-columns-and-may-leave-a-pair-undecided.md) | A view query comparison receives the declared columns and may leave a pair undecided | Proposed |
| [0119](0119-a-comparison-reads-the-declared-facets-of-another-comparisons-models.md) | A comparison reads the declared facets of another comparison's models | Proposed |
| [0120](0120-a-sql-schema-reading-names-a-statement-its-load-does-not-declare.md) | A SQL schema reading names a statement its load does not declare | Proposed |
| [0121](0121-a-read-reports-the-objects-outside-the-model-that-block-a-tables-removal.md) | A read reports the objects outside the model that block a table's removal | Proposed |
| [0122](0122-a-comparison-reads-the-current-state-of-another-comparisons-models.md) | A comparison reads the current state of another comparison's models | Proposed |
| [0123](0123-a-read-reports-the-kinds-of-object-it-does-not-describe.md) | A read reports the kinds of object it does not describe | Proposed |
| [0124](0124-a-provider-receives-the-operators-trust-in-replayed-sql.md) | A provider receives the operator's trust in replayed SQL | Proposed |
| [0125](0125-a-provider-keeps-the-record-of-repeatable-migrations.md) | A provider keeps the record of repeatable migrations | Proposed |
| [0126](0126-an-engine-without-sql-owns-its-migration-files.md) | An engine without SQL owns its migration files | Proposed |
| [0127](0127-ptah-1-0-freezes-the-contract-major-that-is-current-at-its-release.md) | Ptah 1.0 freezes the contract major that is current at its release | Accepted |

## Writing one

- Number it in sequence, and name the file for the decision rather than for the
  issue that prompted it.
- State the status, the deciders, and the issue it answers.
- Give every decision at least two credible alternatives, or write down why only
  one is viable. An alternatives section that lists options nobody considered is
  worse than none.
- Ground the context in something measured. A record that argues from how the
  code ought to look cannot be checked by the next reader.
- End with the consequences accepted, including the ones that are costs.

## Statuses

The status line of a record and its row in the index carry one of these values:

- **Proposed**: the record is written and the maintainers have not accepted it.
  The code may already follow it.
- **Accepted**: the maintainers accepted the decision.
- **Superseded by NNNN**: a later record replaces the decision. Read that record
  for what holds.
- **Obsolete**: no record replaces the decision, and it governs nothing that
  exists. The status line gives the reason in one sentence.

A record that a later one contradicts only in part keeps its status. Its header
("Superseded in part") or an "Amendments" section at its end names each part
that changed and links the record that changed it.
