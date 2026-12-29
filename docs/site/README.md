# Ptah Docs Site

This directory contains the Astro + Starlight documentation site.

```bash
npm ci
ASTRO_TELEMETRY_DISABLED=1 npm run check:links:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:links
ASTRO_TELEMETRY_DISABLED=1 npm run check:route-retirement:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:route-retirement
ASTRO_TELEMETRY_DISABLED=1 npm run check:core-doc-links
ASTRO_TELEMETRY_DISABLED=1 npm run check:page-health:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:page-health
ASTRO_TELEMETRY_DISABLED=1 npm run check:content-inventory:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:support-matrix:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:support-matrix
ASTRO_TELEMETRY_DISABLED=1 npm run check:exit-codes
ASTRO_TELEMETRY_DISABLED=1 npm run check:examples:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:examples
ASTRO_TELEMETRY_DISABLED=1 npm run check:visual-assets:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:visual-assets
ASTRO_TELEMETRY_DISABLED=1 npm run check:navigation:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:search-ranking:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:accessibility:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run check:visual-snapshots:selftest
ASTRO_TELEMETRY_DISABLED=1 npm run build
ASTRO_TELEMETRY_DISABLED=1 npm run check:accessibility
ASTRO_TELEMETRY_DISABLED=1 npm run check:visual-snapshots -- --output /tmp/ptah-docs-snapshots
ASTRO_TELEMETRY_DISABLED=1 npm run check:navigation
ASTRO_TELEMETRY_DISABLED=1 npm run check:search-ranking
npm run versions:selftest
npm run root-assets:selftest
npm run check:pages-root:selftest
npm run check:pages-root
npm audit --audit-level=low
```

From the repository root, execute the non-site examples and the service-backed
inference tutorial:

```bash
scripts/check-examples.sh
PTAH_DOCKER_CONTEXT=default docs/site/scripts/check-inference-quick-start.sh
```

For local development:

```bash
ASTRO_TELEMETRY_DISABLED=1 npm run dev
```

The site is versioned by `DOCS_VERSION`; `edge` tracks `master`.
The docs workflow runs internal link validation, core-reference link checks,
page-health checks, route-retirement checks, and exit-code reference validation
before building `edge` and before building released tags that include the
relevant checker scripts. Older historical tags without those checkers are still
built with a warning.

## Design

The documentation and https://ptah.run are one product and read as one:
Instrument Sans for prose and interface chrome, IBM Plex Mono only for what can
be pasted into a terminal, the brand blue as the single accent, 2px radii, 1px
rules, no shadows, and the same light and dark surfaces. The documentation
follows the docs concept in the design handoff: a reading column with a wide
gutter, commands and their output as two different blocks, a navigation rail
that opens to the current group, and page actions out of the reader's way. The
design lives in these places, each holding one part:

- `src/styles/ptah.css` imports one file per surface from `src/styles/ptah/`:
  `tokens.css` (Starlight's variables set to the palette for both themes, the
  type scale, the focus ring, smooth scrolling), `header.css`, `sidebar.css`,
  `toc.css`, `content.css` (running text, headings, links, tables, asides,
  badges, cards), `code.css` (the three kinds of code frame and tabbed blocks),
  `figures.css` (product previews, the gallery, wide tables, the reference
  filter) and `furniture.css` (the article footer and previous / next).
- `src/styles/fonts.css` declares the two faces, self-hosted from `src/fonts/`
  with their licenses beside them.
- `src/lib/code-theme.mjs` holds the two syntax themes: keywords and flags in
  the accent, strings green, numbers, types and booleans amber, comments and a
  prompt's prefix muted, a shell prompt's `$` amber, a transcript's output one
  step down, everything else ink. Its colors are the hex forms of the tokens
  in `tokens.css`, because Expressive Code writes them into the page inline.
- `src/lib/markdown-expected-output.mjs` and `src/lib/markdown-asides.mjs`
  are Sätteri plugins on `markdown.processor` in `astro.config.mjs` (Astro 7
  renders Markdown and MDX through Sätteri; the remark and rehype options are
  gone). The first titles a `text` fence that follows a paragraph announcing
  output, so the page draws it as an output block; the second tells an aside's
  default title from an author's own, so the type is a label and the title a
  heading.
- Component overrides carry what Starlight decides in markup: `SiteTitle`,
  `HeaderLinks`, `ThemeToggle` and `LayoutToggle` under `HeaderToggles` (the
  header), `Sidebar` with its own
  `SidebarSublist` (collapsed groups, subgroup labels), `PageTitle` (breadcrumb
  row, page-type badge, lede), `PageActions` (the "Copy as Markdown" split
  button), `TableOfContents` and `MobileTableOfContents` (the contents rail
  and the "On this page" strip), `Footer` (the meta row, the source links,
  previous / next) and `Head` (applies the stored layout before paint).

The article frame has two layouts. The default keeps the measures documented
in `src/styles/global.css`: a 60rem prose column, a 70rem shell for wide
content, the article-and-contents frame centered until its gutters reach a
cap. The concept's layout, a 44rem prose column with a 60rem shell and the
frame weighted toward the navigation on wide screens, is under
`:root[data-ptah-layout='column']`. The site keeps both
(stokaro/ptah#2913), and the header carries a toggle beside the theme toggle
(`LayoutToggle.astro`);
the choice is stored in the browser and `Head.astro` applies it before the
first paint, and `?layout=column` or `?layout=envelope` in the URL sets it
too. A page without a stored choice renders the envelope.
`scripts/check-responsive.mjs` measures and pins both layouts, the column
through `?layout=column`.

When a token changes on ptah.run, change it in `tokens.css` and, for the
colors it repeats, in `code-theme.mjs`; there is no second source for it
here. Either change needs the cache cleared: Astro caches each rendered `.md`
page, token colors and the code stylesheet's link included, and only a change
to the page's source or to `astro.config.mjs` outside `integrations`
invalidates it. The stylesheet's name is a hash of its content, so a theme
change renames it while cached pages keep the old link. Delete
`node_modules/.astro` and `.astro` before the next build or dev server after
editing `code-theme.mjs` or the `expressiveCode` option.

`PageTitle.astro`, `PageActions.astro` and `Sidebar.astro` carry their own
styles rather than a file under `src/styles/ptah/`, because
`scripts/apply-release-ui-overlay.mjs` copies them into the checkout of a
released version, whose stylesheets are its own. There
the heading also carries the page actions and the source links, since that
checkout registers neither the contents-rail nor the footer override.

## Content metadata and inventory

Every published page declares its page type, audience, reader question,
outcome, sources of truth, generated status, overlaps, and editorial
disposition. `src/content.config.ts` validates the contract. Status pages also
name a verification date and evidence; fully generated pages name their
generator and edit source.

`scripts/build-content-inventory.mjs` computes the page inventory from that
metadata, the content collection, the sidebar, and the internal link graph.
Nothing stores it: `check-editorial-shape.mjs`, `check-navigation.mjs`, and
`check-source-page-contracts.mjs` build it from the current tree each time
they run. To read it:

```bash
node scripts/build-content-inventory.mjs --print
```

`CONTENT_INVENTORY.md` contains reader journeys and editorial decisions only.

## Published routes

`scripts/data/published-routes.json` records every route this site has
published, and `scripts/check-route-retirement.mjs` requires each of them to be
either a live page today or the source of a redirect in `astro.config.mjs`.
That is the one thing no other gate here can see: `check-redirects` validates
the redirects that exist, `check-links` reports a broken link between pages,
and a page renamed with no redirect involves neither. It 404s for every bookmark
and search result instead.

Add a page, then record its route in the same change:

```bash
node scripts/check-route-retirement.mjs --write
```

The regeneration only adds, and it adds to the ledger on disk. It never drops
an entry, because the entry for a route whose page this change deleted is
exactly what the gate is looking for -- and it refuses to run at all when the
ledger file is missing, since rebuilding it from the tree would erase the same
evidence a different way. A ledger git still tracks is reported as a deletion to
restore; `--seed` is the separate flag for a repository that has never had one.

Two further modes:

```bash
# Nothing recorded at the merge base has been dropped from the ledger.
node scripts/check-route-retirement.mjs --against origin/master

# Drop a route this branch invented and renamed before it merged. Refused for
# any route the ledger at the merge base already recorded.
node scripts/check-route-retirement.mjs --forget /schema/newthing/ --against origin/master
```

`--against` runs in the docs `build` job, which is checked out with
`fetch-depth: 0`. It is the answer to the one escape the primary invariant
cannot see: the check iterates the ledger, so a hand-deleted line is a line it
never visits.

The ledger sits under `scripts/data/` rather than in the content collection
because `docs/docs.go` embeds that collection whole, and a file placed there
would ship inside every `ptah` binary.

## Which files are routes

`scripts/lib/docroutes.mjs` is the single answer to "which routes does this site
publish", and `check-links`, `check-redirects`, `check-page-health` and
`check-route-retirement` all read the tree through it. It enumerates pages with
`git ls-files` rather than by walking the directory, so a checkout parked under
the content root contributes nothing, and it derives each route the way Astro
does:

- a frontmatter `slug:` replaces the file path;
- a basename starting with `_` is a partial and publishes no route;
- two files that resolve to one route are refused, not silently merged;
- a path segment Astro would put through github-slugger -- anything outside
  `[a-z0-9_-]` -- is refused by name. These gates carry no npm dependency, so
  the slugifier is not available to them, and an unmodeled route is reported
  loudly rather than recorded wrongly. Rename the file.

The one exception to `git ls-files` is the provider pages, which git ignores;
see the next section.

## Provider documentation

A provider's pages live in the provider's repository, in its `docs/` folder,
beside the code they describe. The site publishes them with its own pages, so a
reader has one site and a provider has one pull request for a change and its
documentation. `scripts/data/provider-docs.json` declares which providers the
site imports and at which release:

```json
{
  "engine": "ydb",
  "name": "YDB",
  "repository": "stokaro/ptah-ydb-plugin",
  "release": "v0.3.0",
  "ref": "<full commit>",
  "refReason": "v0.3.0 predates the provider's docs/ folder. ..."
}
```

`release` names the provider release this Ptah installs: the newest release
whose minimum contract this Ptah meets, which is what `ptah providers install
<engine>` chooses at run time. Nothing derives the one from the other, so a
change that moves this Ptah's provider contract past a release moves `release`
too. `ref` is a full commit imported in place of the release,
allowed only with a `refReason`, for a release that predates the provider's
`docs/` folder. The import refuses a `ref` once the release carries the folder.
A released version of this site shows the provider pages its own declaration
names.

`scripts/import-provider-docs.mjs` fetches the folder at that commit, through a
blobless clone cached in `.cache/provider-docs/`, and writes every page but the
folder's `README.md` to `src/content/docs/_providers/<engine>/`, with the route
`extend/providers/<engine>/<page>/`. `npm run build` and `npm run dev` run it
first; a gate run directly needs `npm run providers:import` once. The directory
is ignored by git, and the binaries do not carry it: `docs/docs.go` embeds the
content collection, and `go:embed` leaves out a name starting with `_`.

Every gate reads the import through `src/lib/provider-docs.mjs`.
`scripts/lib/docroutes.mjs` and the terminology corpus add its pages to what git
lists, the walking checks find them under the content root, and the sidebar
gives each provider a subgroup after the official providers' pages, in the
order the pages declare with `sidebar.order`. A missing or stale import, an
import of a provider nothing declares, and a page edited where the import wrote
it are refused rather than read around. The page actions of an imported page
view, edit and report it in the provider repository.

The import turns a GitHub page into a site page:

- a link to another page of the folder becomes that page's route, and a link to
  the folder's `README.md` becomes the provider's host page;
- a link to any other file of the provider repository, and a repository path in
  `sourceOfTruth` or `evidence`, become a GitHub address at the imported commit;
- an address on the site's edge version becomes a relative route, so a released
  version links within itself and `check-links` reads it;
- native `migrations hash`, `migrations lint` and `migrations validate`
  examples use the host CLI's `--migrations-dir` spelling;
- a leading `# Title` that repeats `title` is dropped;
- it adds `slug`, `lastUpdated` (the last commit that changed the file) and the
  `providerRepository`, `providerCommit` and `providerSource` fields the page
  actions read.

It refuses an MDX page, a relative image, a link to a path the commit does not
hold, a second `#` title, and a frontmatter key that would move the route or
claim a host gate's input: `slug`, `lastUpdated`, `owns`, `quickstart`,
`quickstartContinues`, `faqVerdicts` and the three `provider*` fields. A page
declares `generated: false`.

`extend/providers/<engine>.md` is this site's own page for the provider:
installing and selecting it, its refusals, and a table that links the imported
pages. The import refuses a provider without one.

### Move to a newer provider release

1. Set `release` to the new tag, and drop `ref` and `refReason`.
2. Run `node scripts/import-provider-docs.mjs`.
3. Run `node scripts/check-route-retirement.mjs --write` to record a page the
   release adds. A page it removes or renames needs a `redirectRoutes` entry in
   `astro.config.mjs`.
4. Update the provider's host page when its pages changed, and run the
   documentation suite.

### Add a provider

1. Give the provider's `docs/` pages the site's frontmatter; the YDB provider's
   `docs/README.md` shows the shape.
2. Add its entry to `scripts/data/provider-docs.json`. The provider needs a
   catalog entry in `internal/providercatalog` and a host page at
   `extend/providers/<engine>.md`, which links the imported pages.
3. Import, record the routes with `--write`, and run the suite.
4. In the provider repository, add a workflow that calls this repository's
   checks on every pull request:

   ```yaml
   jobs:
     pages:
       uses: stokaro/ptah/.github/workflows/provider-docs.yml@master
       with:
         engine: <engine>
   ```

`.github/workflows/provider-docs.yml` checks out this repository at its own
commit, imports the caller's checkout with `--source`, and runs the content
checks, the command-line test and a build of the whole site. A route the
provider's change would retire is reported and does not fail its pull request,
because only this repository can add the redirect. `check-skill-suite.mjs`
refuses a check there that `docs.yml` does not run. To read a provider's pages
here before a release declares them:

```bash
node scripts/import-provider-docs.mjs --source ydb=../../../ptah-ydb-plugin
npm run dev
```

`--force` imports the declared release again in place of a local checkout.

## Navigation

The sidebar is `src/sidebar.mjs`, a module `astro.config.mjs` imports. It lives
outside the config because `scripts/check-page-health.mjs` reads it, and a plain
Node script cannot import the config: Starlight's entry point is TypeScript
inside `node_modules`, which Node refuses to strip types for. Keep the module
dependency-free so the gate keeps reading a value rather than a regex over a
file.

The gate reads it in both directions. Every page needs an entry, and every entry
needs something at the other end: a `slug:` names a page, an internal `link:`
names a route the site publishes or a redirect `astro.config.mjs` declares.
Either kind counts as coverage. External `link:` values are left alone.

The root list names product domains directly. A root row may hold pages or one
further subgroup level. Starlight nests groups to any depth and the gate
flattens whatever it finds, so the cap is a reading rule that review holds, as
is the rule that no list inside a root row runs much past eight.

A Starlight group carries a `label` and `items`, but no `link` or `slug`.
The group heading is always a disclosure control. Put a landing page first in
the group's `items` as an ordinary child link. Use `Overview` when the page
title repeats the group label, or give the child a more specific label when it
answers a narrower question. `check-navigation.mjs` requires this first child
to have `type: landing` and renders a descendant of every top-level group to
verify that the parent breadcrumb links back to it. `collapsed: true` hides a
subgroup's items until the reader opens it, and opens the group anyway whenever
the current page is inside it.

Below 50rem the header has no room for its links -- ptah.run, Install, the
Playground, the operator, the blog, GitHub -- so they appear only in the
drawer the menu button opens. `Sidebar.astro` puts them first there, above the
documentation tree, one per row with a 44px target, the way ptah.run's menu
lists its own. `check-navigation.mjs` opens the drawer at 390px and requires
the same links the wide header shows, each above the tree and at least 44px
tall.

## Page context and actions

`src/components/PageTitle.astro` replaces Starlight's page-title component. It
derives each breadcrumb from the rendered sidebar tree, including its current
page marker, so the page hierarchy has no second label map to maintain. The
home crumb uses Starlight's version-aware site URL.

`Copy page` reads a generated Markdown representation from
`page-source/<page-id>.md`. The endpoint strips frontmatter, restores the title
and description, and records the canonical page URL. Keeping that text outside
the HTML avoids sending a second copy of a long reference page to every reader.
The remaining actions link to edit, source, and issue-reporting destinations in
that order. `check-navigation.mjs` exercises the menu's keyboard open and Escape
paths. `check-search-ranking.mjs` queries the built Pagefind index and requires
each recorded canonical page in the first three results.

The source endpoints are build artifacts, not reader pages. They are omitted
from the sitemap and from the published-route ledger, and no sidebar entry
points at them.

## Visuals, screenshots, and accessibility

`visual-output-inventory.json` records every product command that creates
visual, browser, report, contract, lineage, or metrics output. A row names the
fixture, generator, primary artifact, variants, downloads, theme behavior,
placement, acceptance test, and implementation owner. `visual-assets.json`
declares the corresponding files; it replaces the former hard-coded filename
sets in the checker.

Authored diagrams live under `src/assets/` as semantic SVG. Real schema UI
screenshots come from `fixtures/schema-ui/` through
`scripts/generate-schema-ui-assets.mjs`; the source record beside the PNGs
states the fixed viewport and sanitization. `check-visual-assets.mjs` rejects
an undeclared raster file, an inaccessible semantic SVG, a missing fixture or
generator, and an incomplete product-output inventory.

`src/components/ProductPreview.astro` is the primary-output wrapper. It emits
a figure and caption, a plain-link full-size fallback, a "what to notice"
description, download/source actions, and an optional reproduction command.
The home-page usage is the executable contract for the component.

`GraphicPreview.astro`, rendered once by `SiteTitle.astro`, keeps inspection inside
the article. Its client module, `src/lib/graphic-preview.mjs`, enhances full-size
and image links while keeping their original destinations available without
JavaScript. Image previews support Fit image and Fit width controls, original-size
inspection, zoom controls, scrolling, dragging, and touch pinching. Closing the
dialog restores the reading position and focus. Theme-specific SVGs keep the
displayed theme. Generated HTML reports open in an embedded view with the same
close control. Download and source actions keep their file destinations.
The release UI overlay copies the viewer and its client module with the header.

`check-visual-snapshots.mjs` also runs `check-graphic-preview.mjs` against the
built pages and a tall SVG fixture in light and dark themes at mobile and
desktop widths. It checks the bottom of the image at fit width, original-pixel
magnification, responsive SVG coordinates, pan and pinch, modal focus, error
handling, HTML reports, variants, and the no-script fallback. Its screenshots
join the visual snapshot artifacts in CI.

`check-accessibility.mjs` runs axe at mobile and desktop widths and exercises
sidebar disclosures, tabs, glossary popovers, breadcrumbs, and page actions by
keyboard. `check-visual-snapshots.mjs` derives its routes and proof assertions
from `visual-assets.json`. It captures selected full pages at mobile and
desktop widths in light and dark themes, and verifies the declared primary
visual's caption, placement, dimensions, full-size/download/source actions,
keyboard focus, and local overflow. CI uploads all snapshots for human review;
it does not compare platform-dependent pixels.

## The ecosystem map

`start/ecosystem` is the one page with an interactive diagram of its own, and
every view on it comes from one declaration, `src/ecosystem.mjs`: components,
relationships, usage paths, and what each owning repository says about its
maturity. To add a repository, or change a relationship or a status, edit that
file. `src/ecosystem-layout.mjs` places each component and routes each
relationship in the drawing, keyed by the same ids.

`src/lib/ecosystem-map.mjs` validates the two files when the site builds, so an
unknown id, a component the layout does not place, or a link to a route or
heading no page has fails the build. It also draws the map as SVG. The same
function produces the inline map, whose colors come from
`src/styles/ptah/ecosystem.css`, and the full-size files under
`src/pages/diagrams/`, which embed the colors of one theme. Nothing is committed
as a render, and no raster is involved.

`EcosystemMap.astro` is a figure with ProductPreview's bar and caption. Above the
width `ecosystem.css` sets it shows the drawing; below it, a list of the same
components with each relationship written out, because lines and their labels do
not stay readable at phone width. A client script adds selection by click, tap or
keyboard, the details panel and the path filter. Without JavaScript the drawing
or the list remains, and `EcosystemText.astro` renders the paths and the
repository and relationship tables outside the figure.

`check-accessibility.mjs` runs axe over the page at rest and with a selection,
and drives the map by keyboard, by touch at 390px, and with JavaScript disabled.

## The Pages root

The site is served from `https://docs.ptah.run/`, and everything a
reader browses lives one directory down, under a version slug. A few files sit
at the root itself and address the site as a whole:

| File | Written by | What it is |
| --- | --- | --- |
| `versions.json` | `scripts/gen-versions.mjs` | The version list the picker reads: each version, each release's date, and the latest release |
| `index.html` | `scripts/gen-versions.mjs` | The redirect from the root to the default version |
| `robots.txt` | `scripts/publish-root-assets.mjs` | Discovery links for the edge and latest sitemap indexes |
| `sitemap-index.xml` | `scripts/publish-root-assets.mjs` | The root index of active documentation sitemaps |
| `install.sh` | `scripts/publish-root-assets.mjs` | The shell installer, from `public/install.sh` |
| `install.ps1` | `scripts/publish-root-assets.mjs` | The PowerShell installer, from `public/install.ps1` |
| `version-picker.js` | `scripts/publish-root-assets.mjs` | The version picker every version loads, from `public/version-picker.js` |
| `version-picker.css` | `scripts/publish-root-assets.mjs` | The picker's stylesheet, from `public/version-picker.css` |

That default is `edge` while Ptah is pre-GA. A release is a snapshot of what
shipped; edge is what master documents, and before v1 the difference between
them is most of the product. Each release keeps its own stable URL and the
picker lists it, so a reader who wants the version they
installed is one selection away. `computeDefault` falls back to the newest tag
where a deployment carries no edge folder at all.

The site publishes documentation for every release tag that carries a docs
site. `scripts/release-doc-tags.mjs` selects all release tags in numeric order
from `scripts/lib/doc-versions.mjs`. A failed historical build fails the
deployment instead of dropping its pages. `scripts/check-deployment-candidate.mjs`
refuses a candidate that removes any served version, so published links and
search-engine results keep working as new releases are added.

The same script refuses a candidate whose history does not hold the deployed
commit. A rewrite of master that changes only commit messages is the exception:
the deployed commit then has another id, and the newest commit of master with
the same files stands for it.

A deploying run builds those tags in parallel shards beside the edge build
(`release-plan` and `release-build` in `.github/workflows/docs.yml`), so a new
release adds work to one shard and does not lengthen any job past a shard's
size. `pages-site` assembles `_site/` from the edge build and every shard, and
fails when a planned tag did not arrive: the version index lists the
directories it finds, so a lost shard would otherwise publish a site without
its releases.

The installers have to answer at the root because the commands published
before the site had its own address carry no version, and the retired host's
redirect lands here: `https://docs.ptah.run/install.sh` and
`https://docs.ptah.run/install.ps1` stay live for them. The commands a reader
is given today name the project site instead, which fetches the same two files
from this repository's master branch on every deploy (`SiteOrigin` and
`InstallURL` in `src/lib/docs-origin.mjs`):

```bash
curl -fsSL https://ptah.run/install.sh | sh
```

```powershell
irm https://ptah.run/install.ps1 | iex
```

`.github/workflows/docs.yml` assembles `_site/` from scratch on every deploying
run and uploads the whole directory, so there is no Pages state for a file to
survive in. A root file exists after a deploy only because that deploy wrote
it. That is why the installers are published by a workflow step rather than
uploaded once, and why the step carries the same `push` condition as the
version index beside it: a tag deploy has to write them too.

`scripts/check-pages-root.mjs` is the gate. It runs the assembly and reads what
came out, rather than asking whether the files are in the tree — the difference
between those two questions is the whole failure it exists to catch, because a
tree that still carries `public/install.sh` and a workflow that no longer
publishes it look identical from the tree's side. It also requires the workflow
to still invoke both producers before the upload, and requires the
documentation and the root to agree in both directions: a published URL nothing
writes is a 404, and a file nothing documents is unreachable.

`--site <dir>` is the second half, and the `pages-site` job runs it on the real
`_site` after assembling it. Everything the gate reads in the tree can be right while
the directory about to be uploaded is missing a file.

### What only a request can see

Both halves above read this repository: one reads the tree, the other reads the
directory a run of this workflow assembled. Neither asks whether
`https://docs.ptah.run/install.sh` answers, nor whether the advertised
`https://ptah.run/install.sh` does, and there are ways for either to stop
answering that leave no trace here at all:

- A Pages settings change, or a repository rename that moves the whole site.
- A deploy triggered by a **tag**. A tag push runs the workflow file as it
  exists *at that tag*, and every tag cut before this mechanism landed has a
  `docs.yml` with no publish step — it still builds, uploads and deploys, and a
  Pages deployment replaces the whole site. Re-cutting or re-running such a tag
  would deploy a root with no installers in it. Tags move forward, so cut them
  from `master` and do not re-push an old one.

`--live` is the third half and the only one that asks the address. It requests
every root file, requires a 200, and requires each installer to be the bytes of
its source under `public/`. It probes the generated files beside them as a
control: a run where everything answers 404 is a site that moved, and a run
where only an installer does is the publish step having stopped running.

```bash
node scripts/check-pages-root.mjs --live
```

It runs on the schedule in `.github/workflows/install-smoke.yml`, not on a push
— a push to `master` starts that workflow and the Pages deploy at the same
moment, so a probe there would race the deploy it is verifying. The site
converges on `master` within a minute of each push, which is why a byte
difference on the schedule is the root serving something the repository does
not, rather than a deploy in flight.

### Adding a root file

Add an entry to `ROOT_ASSETS` in `scripts/publish-root-assets.mjs`, put the file
under `public/`, and give it a documented command. Nothing else needs editing:
the workflow step already copies whatever the declaration names, and the gate
already requires the rest.

`public/` rather than the repository's `scripts/` directory, because
`docs.yml` filters its jobs on `docs/**` and `docs/site/**`. A file under
`scripts/` would change the installer without running the workflow on the pull
request and without deploying on merge.

### The version picker

The picker in the header is shared by every documentation version, so it is
served once, from the root: `https://docs.ptah.run/version-picker.js` and
`https://docs.ptah.run/version-picker.css`. A version carries only
`src/components/VersionPicker.astro`, the mount point. It names the version the
page belongs to, the root, and the version index, and it shows the version as
text until the script replaces that text with the control. The stylesheet gives
the text the same box as the control, so the header does not move when it
loads.

The release UI overlay copies the mount point and `SiteTitle.astro`, which
renders it, into every release it rebuilds, and every deploy rebuilds every
published release. So a change to the two root files reaches edge and each
overlaid release on the next deploy. Releases older than the overlay's
`minimumRelease` keep the picker they were built with; it reads the same
`versions.json`.

The root files load into pages they were not built with, which limits what
they may contain:

- `version-picker.js` is published as written, with no build step, so it is
  plain script with no imports.
- `version-picker.css` reads only Starlight's `--sl-*` custom properties. Every
  version carries those; Ptah's own tokens are the ones the page's release was
  built with, and an older release may not have them.

The mount point is built inside each overlaid release, so whatever it imports
has to exist in the oldest of them. That is why it imports nothing, and why the
picker's markup and styles live in the root files rather than here.

The button opens a panel that lists `edge`, `latest`, then the releases newest
first. It labels edge as development documentation that may describe unreleased
behavior and names the release served by latest. Edge pages link to the source
build instructions.

`latest` serves the newest tagged release at a stable `/latest/` address;
`gen-versions.mjs` copies that release's build and rebases documentation links
and assets. Its source ref and commit remain those of the tag. Each
release shows the day its tag was made, and the newest carries a `latest` badge;
both come from `versions.json`, where `gen-versions.mjs` reads the dates from
the release tags. Each version is a link to the same page in that version, or
to its home page when the page does not exist there, so it can be opened in a
new tab. The panel has a filter; the arrow keys move through the list, Enter
opens a version, and Escape clears the filter and then closes the panel. On a
touch screen the panel opens without focusing the filter, so the keyboard does
not come up.

The panel is appended to the body and fixed to the viewport, because the
header clips what overflows it.

A page from a release older than the one `versions.json` names latest also gets
a banner, because a reader who arrives from a search engine may never look at
the picker. `publish-root-assets.mjs` renders it as the first child of `<main>`
when it assembles the deployment. It names
the page's version and links to the same page in the latest release, or to that
release's home page when the page does not exist there. Both links use the
stable `/latest/` address. Edge, the latest
release and a version newer than it show no archive banner.

Release numbers compare as numbers, so `v0.10.0` is newer than `v0.9.0`. The
banner carries `data-pagefind-ignore` and is hidden in print. It appears in
every historical release, including releases below the UI overlay's
`minimumRelease`, and works without JavaScript. Its link is resolved against
the latest release's built routes. The picker also supplies a banner in local
previews, where no assembled deployment exists, and leaves an existing banner
in place.

`npm run dev` serves `public/` under the version's base rather than at the root,
so in dev the mount point loads the picker from `/edge/` and reads the version
list from the published site. The list is real; the other versions are not
served locally, so choosing one leads to a 404.

`scripts/check-version-picker.mjs` runs the picker in a browser against the
built site: the list, its groups and order, the page's own version, the latest
badge, the dates, the filter, the keyboard, a version the list does not name, a
missing list, where a choice leads, the banner on an older release and its
absence everywhere else, and axe's WCAG rules over the open panel and the
banner in both themes. It also checks archive warnings without a picker or
JavaScript, on desktop and mobile, and refuses duplicate warnings when the
picker runs. `scripts/check-release-page-actions.mjs` requires each overlaid
release to carry the mount point and to load the picker from the root.
`check-pages-root.mjs --site` requires the assembled `versions.json` to date
every release and to name the newest one latest. It verifies the archive
warning, latest-page link, placement, and stylesheet on every built article.

Real edge and latest articles have absolute self-referencing canonicals. The
newest numbered release uses the equivalent latest article, copied from that
release. An older release uses latest only when its rendered title and article
body are byte-identical after the archive warning is removed. This rule deliberately
does not infer equivalence from a matching route or a redirect. When the body
differs, the latest route is absent, or the latest route redirects, the older
article keeps its own canonical. Its archive warning may still link to a
resolved latest article as navigation. Error pages and redirect stubs have no
article canonical.

The final publication step rebuilds each version's sitemap from real articles
whose canonical is that version's own URL. It removes stale sitemap shards,
and publishes both `/edge/sitemap-index.xml` and `/latest/sitemap-index.xml`
through the root index and `robots.txt`. The assembled-site gate checks the
HTML, sitemap entries, and discovery files together.

After deployment, submit or confirm both active indexes in Google Search
Console. Inspect an edge article, a latest article, an equivalent older
article, and an older article with different content. Record the inspection
date, crawl status, user-declared canonical, and Google-selected canonical.
Google may select a different canonical and indexing takes time; the deployed
HTML and sitemap output are the immediate publication checks.

## Brand assets

Two files carry the Ptah mark, and they hold the same artwork:

- `src/assets/logo.svg` — the site header, imported by `src/components/SiteTitle.astro`.
- `public/favicon.svg` — the browser tab.

`logo.svg` additionally carries `role="img"` and a `<title>` for screen readers.
`favicon.svg` does not, because a tab icon is announced by the page title.

### The mark

Three stacked courses on a rounded slate tile, widening downward, with the top
course in amber. Ptah is the builder god, so the mark is something built; the
amber course is the one being set, which is what a schema tool does to a
database. The geometry is six rectangles on a 64×64 grid — no paths, no
gradients, no text — so it stays legible when the browser rasterizes it to 16
CSS pixels.

Palette, matching the docs theme:

| Role | Hex |
| --- | --- |
| Tile | `#0f172a` |
| Courses | `#38bdf8` |
| Top course | `#f59e0b` |

### Editing the mark

Keep the two files identical apart from the accessibility attributes, and keep
course gaps at 3 grid units or wider. Below that the courses merge at 16 px and
the mark becomes a blob — this is the failure mode to check for, not a matter of
taste.

Verify a change the way the mark was chosen: rasterize the SVG at 16 and 32 CSS
pixels at a device pixel ratio of 1, then magnify the resulting bitmap with
`image-rendering: pixelated`. Playwright is already a dependency of this site
for `check-responsive`, so no new tooling is needed. Rendering at a higher
device pixel ratio and scaling down flatters small sizes and hides exactly the
defect worth finding.

Directions that were rendered and rejected, so they are not re-derived:

- **A djed pillar**, Ptah's own emblem: a shaft with crossbars reads as a cross
  or a utility pole, and moving the bars to the top of the shaft reads as a
  capital `I`. Both are the ambiguity this mark exists to avoid.
- **Four courses instead of three**: the courses merge at 16 px and the
  silhouette becomes a cone.
- **A displaced top course**: at 16 px the offset reads as a stray dot rather
  than as movement.
- **A table grid**, header band over a 2×2 body: legible at 32 px and clearer
  about the subject matter, but its rows blur together at 16 px. This is the
  runner-up, and the one to revisit if the mark is ever reconsidered.

## Workflow diagrams

The README and workflow pages share Mermaid sources in `diagrams/`.
On Linux, run `npm run diagrams:write` to render their light and dark SVGs, or
`npm run check:journey-diagrams` to check the committed renders. These commands
use the installed Mermaid version, Playwright Chromium, and the committed font.
Browser text widths differ between operating systems, so Linux is the rendering
environment for the byte comparison in CI.

On macOS, use the Linux renderer through an explicit Docker context:

```bash
PTAH_DOCKER_CONTEXT=remote-dev-container npm run diagrams:docker
PTAH_DOCKER_CONTEXT=remote-dev-container npm run diagrams:docker -- --check
```

The wrapper copies the committed inputs to a temporary container. It removes
that container and any image it pulled when the command finishes. It leaves
images that were already present alone.

SVG labels are text rather than HTML so they remain visible in GitHub image
previews. After building the site, `npm run check:journey-themes` verifies theme
switching and the full-size, download, and source links.

The site selects each SVG through its `data-theme` attribute. The README uses
`picture` sources to follow GitHub's color scheme.
