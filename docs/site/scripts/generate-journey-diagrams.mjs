#!/usr/bin/env node
// Render committed Mermaid sources. SVG text labels work in GitHub's image sandbox.
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

const siteRoot = join(dirname(fileURLToPath(import.meta.url)), '..');
const check = process.argv.includes('--check');
if (process.platform !== 'linux') {
  throw new Error('Journey SVGs use Linux text metrics. Set PTAH_DOCKER_CONTEXT and run npm run diagrams:docker (add -- --check to verify).');
}
// Embed the font so image viewers need no installed fonts. Linux owns layout metrics.
const font = readFileSync(join(siteRoot, 'src/fonts/instrument-sans-var-latin.woff2')).toString('base64');
const fontCSS = `@font-face{font-family:PtahDiagram;src:url(data:font/woff2;base64,${font}) format('woff2');font-weight:100 900;}`;
// Node classes the flowchart sources assign. Mermaid writes no stylesheet, so
// the colors reach the nodes as classDef lines appended to the source for each
// theme, which Mermaid turns into presentation attributes on the node shapes.
const classColors = {
  light: {
    active: { fill: '#dcfce7', stroke: '#15803d' },
    candidate: { fill: '#fef3c7', stroke: '#b45309' },
    destructive: { fill: '#fee2e2', stroke: '#b91c1c' },
  },
  dark: {
    active: { fill: '#14382b', stroke: '#4ade80' },
    candidate: { fill: '#3d2e16', stroke: '#fbbf24' },
    destructive: { fill: '#421c23', stroke: '#f87171' },
  },
};
const browser = await chromium.launch();
try {
  for (const name of ['product-journeys', 'inference-generation-lifecycle', 'provider-lifecycle']) {
    const source = readFileSync(join(siteRoot, 'diagrams', `${name}.mmd`), 'utf8');
    for (const theme of ['light', 'dark']) {
      const page = await browser.newPage();
      await page.setContent(`<style>${fontCSS}</style><main></main>`);
      await page.evaluate(() => document.fonts.load('18px PtahDiagram'));
      await page.addScriptTag({ path: join(siteRoot, 'node_modules/mermaid/dist/mermaid.min.js') });
      const { svg, warnings } = await page.evaluate(async ({ diagram, name, theme, fontCSS }) => {
        const dark = theme === 'dark';
        window.mermaid.initialize({
          startOnLoad: false,
          securityLevel: 'strict',
          theme: 'base',
          markdownAutoWrap: false,
          fontFamily: 'PtahDiagram, Arial, sans-serif',
          // rounded draws right-angled routes whose corners are short arcs;
          // linear would route every edge as one straight diagonal.
          flowchart: { curve: 'rounded', nodeSpacing: 32, rankSpacing: 42, padding: 16, wrappingWidth: 280, useMaxWidth: false },
          sequence: { useMaxWidth: false },
          themeVariables: {
            darkMode: dark,
            primaryColor: dark ? '#172f43' : '#e0f2fe',
            primaryTextColor: dark ? '#f1f5f9' : '#0f172a',
            // Text colors are stated: left out, each is derived from its
            // background with relative color syntax, which older image
            // renderers do not read.
            nodeTextColor: dark ? '#f1f5f9' : '#0f172a',
            primaryBorderColor: dark ? '#38bdf8' : '#0284c7',
            lineColor: dark ? '#7dd3fc' : '#0369a1',
            clusterBkg: dark ? '#111827' : '#f8fafc',
            clusterBorder: dark ? '#64748b' : '#cbd5e1',
            titleColor: dark ? '#f1f5f9' : '#0f172a',
            edgeLabelBackground: dark ? '#111827' : '#f8fafc',
            flowchartEdgeLabelColor: dark ? '#f1f5f9' : '#0f172a',
            // A sequence diagram's notes, which the flowcharts do not use.
            noteBkgColor: dark ? '#3d2e16' : '#fef3c7',
            noteBorderColor: dark ? '#fbbf24' : '#b45309',
            noteTextColor: dark ? '#f1f5f9' : '#0f172a',
            fontSize: '18px',
          },
        });
        const { svg, warnings } = await window.mermaid.render(`ptah-${name}`, diagram);
        document.querySelector('main').innerHTML = svg;
        const root = document.querySelector('main svg');
        // Mermaid output carries no stylesheet, so the font face is added here,
        // after the title and description that the root's aria attributes name.
        // The root's style attribute declares the color variables every shape
        // reads. It moves into the same element as a rule on the root's id,
        // because Astro reads an imported SVG's size only from a root tag that
        // ends within the file's first kilobyte, and the attribute is longer.
        const style = document.createElementNS('http://www.w3.org/2000/svg', 'style');
        style.textContent = `${fontCSS}#${CSS.escape(root.id)}{${root.getAttribute('style')}}`;
        root.removeAttribute('style');
        const metadata = [...root.children].filter((child) => ['title', 'desc'].includes(child.localName));
        if (metadata.length > 0) metadata.at(-1).after(style);
        else root.prepend(style);
        return { svg: root.outerHTML, warnings: warnings.map(({ code, message }) => `${code}: ${message}`) };
      }, { diagram: withClassColors(source, theme), name, theme, fontCSS });
      await page.close();
      // A warning means Mermaid ignored or dropped part of the configuration,
      // and the file would be written without it.
      if (warnings.length > 0) throw new Error(`${name} (${theme}): Mermaid warned:\n${warnings.join('\n')}`);
      emit(`${name}-${theme}.svg`, svg);
    }
  }
} finally {
  await browser.close();
}
function withClassColors(source, theme) {
  if (!/^\s*flowchart\b/.test(source)) return source;
  const lines = Object.entries(classColors[theme])
    .map(([name, { fill, stroke }]) => `  classDef ${name} fill:${fill},stroke:${stroke}`);
  return `${source.trimEnd()}\n${lines.join('\n')}\n`;
}
function emit(name, svg) {
  const path = join(siteRoot, 'src/assets', name);
  const content = `${svg.replace(/-?\d+\.\d{4,}/g, (value) => String(Number(Number(value).toFixed(3))))}\n`;
  if (check) {
    if (readFileSync(path, 'utf8') !== content) throw new Error(`${name} is stale; run npm run diagrams:write`);
  } else writeFileSync(path, content);
}
console.log(`Journey diagrams ${check ? 'match their Mermaid sources' : 'rendered'} (light and dark).`);
