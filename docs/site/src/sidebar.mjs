// The Starlight navigation, as a value rather than as text inside
// astro.config.mjs.
//
// It lives here because two readers need it and only one of them is Astro.
// `scripts/check-page-health.mjs` reads the sidebar in both directions — every
// page is named by an entry, every entry names something that exists — and it
// cannot import the config: Astro's config imports `@astrojs/starlight`, whose
// entry point is TypeScript inside `node_modules`, and Node refuses to strip
// types there (`ERR_UNSUPPORTED_NODE_MODULES_TYPE_STRIPPING`). That left the
// gate reading the config as text, with a regex, and a regex was measured blind
// in four ways at once: it cannot see a nested group, it cannot see a `link:`
// entry in either direction, and it accepts a commented-out entry as coverage —
// the page then disappears from every other page's navigation and the gate
// prints OK.
//
// So the array is declared where a plain Node script can import it, and the
// config imports the same value the gate reads. There is no second copy to
// drift.
//
// Keep this module dependency-free for the same reason: the moment it imports
// anything from `node_modules` that is not plain JavaScript, the gate goes back
// to reading text.
//
// Adding a page means adding an entry here in the same change. That is not a
// convention, it is the gate: a page named by no entry is an orphan, and an
// entry naming no page is a dead link.
//
// THE SHAPE OF THE TREE. A group may contain a group, recursively — Starlight's
// `items` schema is a lazy union that includes the group schema itself. This
// sidebar uses at most two levels below a root row, group → subgroup → page,
// and that cap is a reading rule rather than a limit anything enforces: a third
// level would pass every gate in this directory. Hold it in review, along with
// the rule that no list inside a root row runs past about eight.
//
// A group carries a `label` and `items` and nothing else that navigates: the
// schema has no `link` or `slug`, and the heading renders as a disclosure
// control (a root row) or as a static label (a subgroup, see below) rather than
// as a link. A landing page is therefore an ordinary first item inside its
// group. Label it `Overview` when the page title would only repeat the group
// label; use a more specific label when the page has one.
//
// Only four entry shapes are safe here, because `scripts/lib/docroutes.mjs`
// tests `items` before `link`: a bare slug string, `{ slug }`, `{ slug, label }`
// and `{ label, items }` (optionally with `collapsed`). An object carrying both
// `link` and `items` is counted as a group by the gate and refused by
// Starlight's schema at build time, which is the one way to be green here and
// red in CI.
//
// `collapsed: true` on every root row is a navigation decision, taken here on
// purpose rather than arriving with the styling: it changes what a reader lands
// on, it outlives the design work, and it is the kind of thing to have a
// before and after on. It is the rail's resting state: a reader
// arrives to one open group, the one holding the current page, and nine closed
// rows, instead of ~130 links at once. Starlight opens a collapsed group when
// any link inside it, at any depth, is the current page
// (SidebarSublist.astro: `open={... some(isCurrent) || !entry.collapsed}`),
// and remembers the rows a reader opened or closed for the rest of the browser
// session (SidebarPersister). A subgroup never carries `collapsed`: the site's
// SidebarSublist.astro renders it as a static label above its pages, not as a
// second level of disclosure, so the flag would have nothing to act on.

// PROVIDER PAGES. A provider repository's own pages arrive through the import
// step (scripts/import-provider-docs.mjs), so their entries cannot be written
// here: they are whatever the imported release holds, in the order its pages
// declare with `sidebar.order`. providerSidebarGroups() reads them from the
// import, one subgroup per provider after the official providers' host pages.
// It only reads src/lib/provider-docs.mjs, which is as dependency-free as this
// module, and it never throws: a self-test that imports the sidebar in a fresh
// checkout must still load. The gates that enumerate pages refuse a missing
// import instead.
import { providerSidebarGroups } from './lib/provider-docs.mjs';

/** @type {import('@astrojs/starlight/types').StarlightUserConfig['sidebar']} */
export const sidebar = [
  {
    label: 'Getting started',
    collapsed: true,
    items: [
      { slug: 'start/overview', label: 'Overview' },
      { slug: 'start/ecosystem' },
      { slug: 'start/install' },
      { slug: 'start/install-options' },
      { slug: 'start/quick-start' },
      { slug: 'start/quick-start-postgresql' },
      { slug: 'start/quick-start-migrations' },
      { slug: 'start/quick-start-direct', label: 'Update a schema and detect drift' },
      { slug: 'start/choose-a-workflow' },
      { slug: 'start/adopt-an-existing-database' },
    ],
  },
  {
    label: 'Versioned migrations',
    collapsed: true,
    items: [
      { slug: 'versioned/overview', label: 'Overview' },
      { slug: 'versioned/generate' },
      { slug: 'versioned/apply' },
      { slug: 'versioned/drift' },
      { slug: 'versioned/stored-schemas' },
      { slug: 'versioned/repeatable' },
      { slug: 'versioned/rollback' },
      { slug: 'versioned/integrity-and-safety' },
      { slug: 'versioned/lint' },
      { slug: 'versioned/lint-conventions' },
      { slug: 'versioned/online-mode' },
      { slug: 'versioned/migration-log' },
      { slug: 'versioned/maintain-history' },
      { slug: 'versioned/import' },
      { slug: 'versioned/checkpoints' },
    ],
  },
  {
    label: 'Migrate from another tool',
    collapsed: true,
    items: [
      { slug: 'migrate-from/overview', label: 'Overview' },
      { slug: 'migrate-from/golang-migrate' },
      { slug: 'migrate-from/goose' },
      { slug: 'migrate-from/dbmate' },
      { slug: 'migrate-from/flyway' },
      { slug: 'migrate-from/liquibase' },
      { slug: 'migrate-from/atlas', label: 'Atlas' },
    ],
  },
  {
    label: 'Direct schema changes',
    collapsed: true,
    items: [
      { slug: 'direct/overview', label: 'Overview' },
      { slug: 'direct/inspect' },
      { slug: 'direct/compare-and-drift' },
      { slug: 'direct/plan-and-approve' },
      { slug: 'direct/apply' },
      { slug: 'direct/apply-log' },
    ],
  },
  {
    label: 'Inference migrations',
    collapsed: true,
    items: [
      { slug: 'inference/overview', label: 'Overview' },
      { slug: 'inference/quick-start' },
      {
        label: 'Concepts',
        items: [
          { slug: 'inference/concepts/embeddings-and-inference-state' },
          { slug: 'inference/concepts/generations' },
          { slug: 'inference/concepts/lifecycle' },
          { slug: 'inference/concepts/consistency' },
          { slug: 'inference/concepts/verification-and-cutover' },
          { slug: 'inference/concepts/security-and-data-boundaries' },
        ],
      },
      {
        label: 'Guides',
        items: [
          { slug: 'inference/guides/create-first-generation' },
          { slug: 'inference/guides/configure-a-provider' },
          { slug: 'inference/guides/migrate-to-another-model' },
          { slug: 'inference/guides/migrate-a-live-table' },
          { slug: 'inference/guides/migrate-a-paused-source' },
          { slug: 'inference/guides/resume-and-recover' },
          { slug: 'inference/guides/rollback-and-retire' },
          { slug: 'inference/guides/run-in-kubernetes' },
        ],
      },
      {
        label: 'Strategies',
        items: [
          { slug: 'inference/strategies/choose-a-consistency-mode' },
          { slug: 'inference/strategies/choose-a-target-layout' },
          { slug: 'inference/strategies/plan-provider-capacity' },
          { slug: 'inference/strategies/plan-vector-indexes' },
          { slug: 'inference/strategies/production-rollout' },
        ],
      },
      {
        label: 'Reference',
        items: [
          { slug: 'inference/reference/specification' },
          { slug: 'inference/reference/commands' },
          { slug: 'inference/reference/evaluation-corpus' },
          { slug: 'inference/reference/run-status-and-findings' },
          { slug: 'inference/reference/support-and-limitations' },
        ],
      },
      { slug: 'inference/troubleshooting' },
    ],
  },
  {
    label: 'Schemas',
    collapsed: true,
    items: [
      { slug: 'schema/overview', label: 'Overview' },
      {
        label: 'Sources',
        items: [
          { slug: 'schema/work-with-a-source' },
          { slug: 'schema/sql' },
          { slug: 'schema/postgres-role-bootstrap' },
          { slug: 'schema/yaml' },
          { slug: 'schema/hcl' },
          { slug: 'schema/dbml' },
          { slug: 'schema/go-annotations' },
          { slug: 'schema/orm-and-external' },
          { slug: 'schema/composite' },
        ],
      },
      {
        label: 'Analysis and documentation',
        items: [
          { slug: 'schema/validate-and-format' },
          { slug: 'schema/visualize' },
          { slug: 'schema/document' },
          { slug: 'schema/serve' },
          { slug: 'schema/stats' },
          { slug: 'schema/lineage' },
          { slug: 'schema/security' },
        ],
      },
      {
        label: 'API schema exports',
        items: [
          { slug: 'schema/export' },
          { slug: 'schema/protobuf' },
        ],
      },
    ],
  },
  {
    label: 'Databases',
    collapsed: true,
    items: [
      { slug: 'databases/overview', label: 'Overview' },
      { slug: 'databases/support-matrix' },
      { slug: 'databases/support-policy' },
      { slug: 'databases/support-evidence' },
      { slug: 'databases/capability-status' },
      { slug: 'databases/postgresql' },
      { slug: 'databases/mysql' },
      { slug: 'databases/sqlite' },
      { slug: 'databases/oracle' },
      { slug: 'databases/clickhouse' },
      { slug: 'databases/distributed' },
      { slug: 'databases/sqlserver' },
    ],
  },
  {
    label: 'Testing and safety',
    collapsed: true,
    items: [
      { slug: 'testing/overview', label: 'Overview' },
      { slug: 'testing/migrations-and-schema' },
      { slug: 'testing/profile-migrations' },
      { slug: 'testing/ci', label: 'Run checks in CI' },
    ],
  },
  {
    label: 'Deliver and operate',
    collapsed: true,
    items: [
      { slug: 'operate/overview', label: 'Overview' },
      { slug: 'operate/deliver' },
      { slug: 'operate/zero-downtime-changes' },
      { slug: 'operate/verify-a-release' },
      { slug: 'operate/staged-rollout' },
      { slug: 'operate/vulnerability-scan' },
      { slug: 'operate/advisory-source' },
      { slug: 'operate/trace-migrations' },
      { slug: 'operate/database-credentials' },
      { slug: 'operate/local-database' },
      { slug: 'operate/oci-registry', label: 'Use OCI registries' },
      { slug: 'operate/amazon-ecr', label: 'Use Amazon ECR' },
      { slug: 'operate/object-storage', label: 'Use object storage' },
      { slug: 'operate/deployment-reports', label: 'Record deployments' },
      { slug: 'operate/git-sources', label: 'Pull from Git' },
      { slug: 'operate/https-sources', label: 'Pull from HTTPS' },
      { slug: 'operate/kubernetes-operator' },
      { slug: 'versioned/reference-data' },
      { slug: 'operate/seed-data' },
    ],
  },
  {
    label: 'Extend and integrate',
    collapsed: true,
    items: [
      { slug: 'extend/overview', label: 'Overview' },
      { slug: 'extend/editor-and-shell' },
      { slug: 'extend/executable-providers' },
      { label: 'Official providers', items: [
        { slug: 'extend/providers/ydb' },
        { slug: 'extend/providers/duckdb' },
        { slug: 'extend/providers/spanner' },
        { slug: 'extend/providers/mongodb' },
      ] },
      ...providerSidebarGroups(),
      {
        label: 'Write a provider',
        items: [
          { slug: 'extend/write-a-provider/tutorial' },
          { slug: 'extend/write-a-provider/another-language' },
          { slug: 'extend/write-a-provider/architecture' },
          { slug: 'extend/write-a-provider/models-and-planning' },
          { slug: 'extend/write-a-provider/ydb-walkthrough' },
          { slug: 'extend/write-a-provider/ydb-walkthrough-explore' },
          { slug: 'extend/write-a-provider/ydb-walkthrough-run' },
          { slug: 'extend/write-a-provider/ydb-incomplete-knowledge' },
          { slug: 'extend/write-a-provider/testing' },
          { slug: 'extend/write-a-provider/release' },
          { slug: 'extend/write-a-provider/sdk-reference' },
        ],
      },
      {
        label: 'Go integration',
        items: [
          { slug: 'extend/public-api' },
          { slug: 'extend/components' },
          { slug: 'extend/application-pool' },
          { slug: 'extend/query-builder' },
        ],
      },
      {
        label: 'AI and agents',
        items: [
          { slug: 'operate/ai-agents', label: 'Overview' },
          { slug: 'operate/ai-assist' },
          { slug: 'operate/ai-assist-providers' },
          { slug: 'operate/ai-assist-sessions' },
          { slug: 'operate/ai-agent-connect' },
          { slug: 'operate/ai-agent-permissions' },
          { slug: 'operate/ai-agent-changes' },
          { slug: 'operate/ai-agent-skill' },
          { slug: 'operate/ai-agent-troubleshooting' },
        ],
      },
    ],
  },
  {
    label: 'Reference',
    collapsed: true,
    items: [
      { slug: 'reference/overview', label: 'Overview' },
      {
        label: 'Concepts',
        items: [
          { slug: 'concepts/desired-schema-and-sources' },
          { slug: 'concepts/migration-directory' },
          { slug: 'concepts/database-urls-and-dev-databases' },
          { slug: 'concepts/dialects-and-capabilities' },
        ],
      },
      {
        label: 'Command reference',
        items: [
          { slug: 'reference/native-commands' },
          { slug: 'reference/atlas-commands' },
          { slug: 'reference/command-flags' },
          { slug: 'reference/extension-variables' },
          { slug: 'reference/test-cases' },
          { slug: 'reference/test-datasets' },
        ],
      },
      {
        label: 'Format reference',
        items: [
          { slug: 'reference/configuration' },
          { slug: 'reference/oci-variables' },
          { slug: 'reference/rollout-definition' },
          { slug: 'reference/go-annotations' },
          { slug: 'reference/hcl-schema' },
          { slug: 'reference/yaml-schema' },
        ],
      },
      {
        label: 'Rules and diagnostics',
        items: [
          { slug: 'reference/capabilities' },
          { slug: 'reference/lint-rules' },
          { slug: 'reference/drift-findings' },
          { slug: 'reference/statement-effects' },
          { slug: 'reference/exit-codes' },
          { slug: 'reference/mcp-tools' },
        ],
      },
    ],
  },
  {
    label: 'Atlas compatibility',
    collapsed: true,
    items: [
      { slug: 'atlas/overview', label: 'Overview' },
      { slug: 'atlas/adoption' },
      { slug: 'atlas/strict-ce-mode' },
      {
        label: 'Commands and configuration',
        items: [
          { slug: 'atlas/migrate-commands' },
          { slug: 'atlas/schema-commands' },
          { slug: 'atlas/project-config' },
          { slug: 'atlas/output-and-redaction' },
        ],
      },
      {
        label: 'Differences and evidence',
        items: [
          { slug: 'atlas/feature-matrix' },
          { slug: 'atlas/retained-divergences' },
          { slug: 'atlas/conformance' },
          { slug: 'atlas/docs-coverage' },
          { slug: 'atlas/license-boundary' },
        ],
      },
    ],
  },
  { slug: 'operate/troubleshooting' },
  { slug: 'faq', badge: { text: '81', variant: 'default' } },
  { slug: 'reference/glossary' },
];
