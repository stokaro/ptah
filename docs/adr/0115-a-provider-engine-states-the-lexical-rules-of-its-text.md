# ADR 0115: A provider engine states the lexical rules of its text

Status: Proposed

Contract: 25.34, 26.1, 26.4, 26.10

Deciders: Ptah maintainers

Issue: [stokaro/ptah#5754](https://github.com/stokaro/ptah/issues/5754)

Relates to: [ADR 0069](0069-a-provider-scans-the-sql-text-of-its-engine.md)

## Context

The host reads an engine's SQL text with its shared lexer wherever it takes
the text apart without a provider call: a SQL schema document in FRAGMENTS
mode, the directives of a migration body, lint, lineage and placeholder
rewriting. `internal/dialectlexer.Options` configures that lexer from the
lexical section of the engine's dialect descriptor. A provider engine has no
descriptor, so the lexer reads its text by the SQL standard's rules alone.

For a PostgreSQL-family engine that misreads text the server accepts. Measured
with host 76572d2b2 and stokaro/ptah-spanner-plugin 7666e83, a Spanner schema
file whose column default is `E'it\'s'`:

```console
$ ptah schema lineage --dialect spanner --schema-file plain.sql --provider-config providers.json --provider-engine spanner
error: error parsing schema file: read SQL schema file plain.sql:1:61: unsupported column attribute: S
```

The lexer reads `E`, then `'it\'`, then a string that opens at `s'`. Nested
block comments, continued strings and `U&'...'` fail the same way.

ADR 0069 gave a provider a way to hand the host its own scanner, `sql.scan`.
It does not fit here. The host takes an engine with a scanner of its own to
write a language of its own, as YQL is, and `internal/parser` refuses every
SQL schema document of such an engine. Measured with the same file and a
Spanner provider build that lists `sql.scan`:

```console
error: error parsing schema file: read SQL schema file plain.sql: unsupported feature: the shared SQL grammar does not read spanner documents; the owner of the target reads them
```

A PostgreSQL-family engine writes the shared grammar. What it lacks is the
switches a built-in descriptor sets.

## Decision

Contract 25.34 adds `QueryDialect.lexical`, a `QueryLexical` message, under
the two-way feature `query.lexical`. Its fields are the descriptor's lexical
section with the descriptor's JSON names, limited to the rules the shared
lexer reads:

- `backslash_escapes`, `escape_strings`, `continued_strings`,
  `unicode_strings` and `nested_comments`;
- `dash_comment_needs_space`, `executable_comments`, `bracket_identifiers`
  and `hash_names`.

The provider and each engine that states the rules list the feature, and so
does a host that reads them.

The SDK refuses:

- an engine that lists the feature and states no rules, or states rules
  without listing it;
- an engine that lists it without the provider's feature;
- an engine that lists both `query.lexical` and `sql.scan`, since a scanner
  reads the text in place of the shared lexer, as a descriptor that names a
  lexer of its own states no rule;
- an executable comment style that is not a word.

The host owns that style's vocabulary and refuses a value it does not know.

A host that does not list the feature receives the query dialect without the
rules, and the feature is removed from the engine. A host that does not list
`query.dialect` receives neither, since the rules travel inside the dialect.

While the provider is selected, the host registers the rules for the engine's
ID and aliases beside its quoting. `dialectlexer.Options` answers them for an
engine the process registry does not describe, so every reader of the
engine's text through the shared lexer reads the engine's rules. No reader
changes for this.

## Consequences

- A PostgreSQL-family provider engine's SQL schema documents, migration
  directives and lint input are lexed as the built-in PostgreSQL engine's
  are, with no provider call.
- The fields mirror the descriptor, so a new rule the shared lexer learns
  becomes a new field here, in a later minor.
- Rules the shared lexer does not read stay out: `identifier_backslash_escapes`
  serves only the body scanner of `internal/deporder`, and
  `alternative_quoting` is a refusal on Oracle. The shared lexer reads
  `line_comments`, but the `query.lexical` message has no field for it, so a
  provider engine has no `#` comments. [Amendments](#amendments) adds
  all three, in contracts 26.4 and 26.10.
- An engine with a language of its own keeps `sql.scan`.

## Amendments

Contract 26.1 adds the dollar rules, `heredoc_dollar_tags` and
`dollar_parameters`, under the two-way feature `query.lexical-dollars`
(stokaro/ptah#6520). They are the descriptor's fields of the same names. A
ClickHouse-family engine reads `$1abc$` as a heredoc tag, and a
PostgreSQL-family engine reads `$1` as a parameter that ends with its digits,
so a dollar quote may open right after it. Without them the shared lexer reads
both by the PostgreSQL family's tag rule.

A separate feature keeps a host of contract 26.0 working: it receives the
other lexical rules without the dollar ones, and the feature is removed from
the engine. The provider and each engine that states a dollar rule list the
feature beside `query.lexical`, and the SDK refuses an engine that lists it
and states no dollar rule, one that states a dollar rule without listing it,
and one that lists it without the provider's feature.

Contract 26.4 adds `identifier_backslash_escapes` under the two-way feature
`query.lexical-identifier-escapes` (stokaro/ptah#6700), and takes it out of
the rules the decision above leaves out. The descriptor field of that name
decides how a quoted name is written as well as how a body is scanned: on an
engine that reads a backslash escape inside a quoted name, the writer doubles
every backslash in a name it quotes. Without the field a provider engine of
that kind receives names with single backslashes, and the server reads another
name.

The SDK checks the field as it checks the dollar rules: the provider and
each engine that states it list the feature beside `query.lexical`, and a host
that does not list the feature receives the other lexical rules without it.
The host registers the rule with the engine's quote style, because the shared
lexer reads a backslash inside a backtick-quoted name as a character only when
the style is backticks and the rule is not stated, as MySQL reads one.

Contract 26.10 adds the rest of the descriptor's lexical section under the
two-way feature `query.lexical-text` (stokaro/ptah#8782):

- `line_comments` and `line_comments_end_at_line_feed`;
- `alternative_quoting`, `unicode_quotes` and `control_and_hex_escapes`;
- `whitespace`;
- `dollar_names`, `digit_leading_names` and `non_ascii_names`.

The shared lexer reads each of them for a built-in dialect, and a provider
engine of the same family could not state them. Measured with a fixture engine
that states every MySQL rule of the earlier minors, and with the ClickHouse
rules for the last row; the built-in dialect reads each file:

| Schema file | What the host answers |
| --- | --- |
| `CREATE TABLE 1other (id INTEGER);` | `unsupported table option: OTHER` |
| `CREATE TABLE $$a (...); CREATE TABLE $$b (...);` | `expected table name: expected identifier, got String` |
| a `--` comment that contains a carriage return | the text after the carriage return is read as a statement |
| a column name that contains U+00A0 | `unsupported column attribute: INTEGER` |
| a default written with curly quotes | `unexpected token for default value` |

This takes `alternative_quoting` and `line_comments` out of the rules the
decision above leaves out. The shared lexer reads Oracle's `q'[...]'`, and
`internal/sqlreach` alone refuses one. With `line_comments`, a provider engine
states which markers open a comment, and a `#` that it does not list stays an
operator character, as on a built-in engine that lists none.

One field of the descriptor's section stays out. `lexer` names a lexer of the
host's own, and an engine whose text needs another lexer lists `sql.scan`.

One feature holds all nine rules, because an engine of a family needs several
of them together and no host reads a part of them. The provider and each engine
that states one list it beside `query.lexical`, and a host that does not list it
receives the other lexical rules without these. Such a host can also misread a
file without an error and plan to drop a table it lost, so an engine whose files
depend on one of the rules sets its minimum contract to 26.10. The SDK refuses a comment
marker or a white space character of an invalid shape, and two rules that read
the same characters in different ways, such as `dollar_names` beside
`dollar_parameters`: the lexer would drop one of them without a word, and the
author of the provider would learn it from a user.

`TestLexicalRulesCarryEveryRuleOfADescriptor` compares the field names of the
two sections. A rule that the descriptor gains fails it until the message has
the field or the test names the exception.
