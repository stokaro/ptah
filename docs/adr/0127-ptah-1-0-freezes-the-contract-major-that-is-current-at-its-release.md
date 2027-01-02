# ADR 0127: Ptah 1.0 freezes the contract major that is current at its release

Status: Accepted

Contract: 26.10 at the time of this record

Deciders: Ptah maintainers

Issue: [stokaro/ptah#9244](https://github.com/stokaro/ptah/issues/9244)

Supersedes in part: [ADR 0102](0102-the-provider-contract-freezes-with-ptah-1-0-and-keeps-major-25.md),
decision 2 and the part of decision 1 that keeps the contract at 25.x

Relates to: [ADR 0021](0021-provider-recognition-does-not-authorize-execution.md),
[ADR 0031](0031-official-providers-are-installed-separately-and-ptah-pins-no-provider-release.md)

## Context

ADR 0102 ties the freeze of the provider contract to Ptah 1.0 and names the
major that freezes: 25. It keeps the contract at 25.x until then, and puts an
incompatible change into a minor.

The contract is at major 26. [stokaro/ptah#6411](https://github.com/stokaro/ptah/pull/6411)
raised it when a lint rule got a name in place of a numeric code: a field kept
its number and its type, and its value got another meaning. The first SDK
release of the major is `provider-sdk/v0.45.0`, and every later release speaks
a minor of 26.

The records state two rules for such a change. ADRs 0021 to 0025 say that an
incompatible change before Ptah 1.0 may raise the major. ADR 0102 says that the
major stays 25.

What a host does with each part of the version decides between them, and the
code is the same in both directions:

- A host and a provider of different majors refuse each other in `Describe`,
  before a session opens. The message names both versions.
- A host starts a provider whose minimum minor it meets, whatever the other
  minors change. Features negotiate additions. Nothing negotiates a field that
  got another meaning.

A third kind of change sits between the two. The SDK refuses a reply that its
README already excluded, such as a grant on an object without a name, or an
unfinished page that repeats the token of its request. Such a check adds no
vocabulary and changes the meaning of no reply that the README allows, but a
provider with that defect stops working under a newer host.

## Decision

1. **Ptah 1.0 freezes the contract major that is current at its release.** That
   is 26 today. The newest minor of that major is the first stable one.
2. **Before Ptah 1.0 an incompatible change raises the major.** A minor holds
   compatible additions only. Raising the major before 1.0 needs no deprecation
   period, because Ptah owes no compatibility with its own earlier behavior
   before that release.
3. **A check keeps the version when it starts to refuse what the README already
   excluded, or a read that cannot be told from an endless one.** The release
   notes of the SDK name each such check. A check that refuses a reply the
   README of an earlier release allows is an incompatible change under
   decision 2.

These parts of ADR 0102 stay as they are: the freeze happens together with Ptah
1.0, the proto package, the Go import path and the bootstrap keep their names,
an older major gets no promised support window, and a minor after the freeze
may add what the section "What freezing means" lists. Where that section, the
checklist and the appendices say "major 25", read the major of decision 1.

The version table in [`provider-sdk/README.md`](../../provider-sdk/README.md#contract-versions)
says which contract each SDK release speaks. A record links it instead of
naming a current version, which the next release would make wrong.

## Alternatives considered

**Keep major 25 as the one that freezes.** Released SDKs and providers of major
26 exist, so this means going back to a smaller number. A host of 25.46 would
then start a provider built for 25.45 and read its numeric lint codes as names.

**Put an incompatible change into a minor before 1.0**, as ADR 0102 decided.
The host starts a provider of an earlier minor, so the two meet at the changed
message: a call fails in the middle of a command, or a value is read with
another meaning. A raised major refuses the pair at its start and names both
versions. That costs a rebuild of every provider, which an incompatible change
costs anyway.

**Raise the major once at the release of 1.0**, so that the stable contract has
a number of its own. Every installed provider would be refused at that release
without a change in any message.

**Raise the major for each check of decision 3.** Every provider would need a
rebuild because of a reply that few or none of them send. The providers that
send it have a defect, and the others would pay for it.

## Consequences

- An SDK release that raises the major refuses every provider of the earlier
  one. Each provider repository has to release again, and an operator installs
  that release together with the new Ptah.
- A provider author reads the release notes of an SDK release that keeps the
  major, too, because a check of decision 3 can refuse a defect that the
  earlier host let through.
- The number that Ptah 1.0 freezes is not known before its release. It is the
  major in the version table on that day.
