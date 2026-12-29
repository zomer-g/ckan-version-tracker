/** Styles of the crime pages. Denser than the site's 44px controls where there is a mouse; a touch screen keeps 44px. */
import { TABLE_CSS } from "./police";

const LIGHT = "--crime-1:#1f6fd0;--crime-2:#c2501a;--crime-3:#00795f;--crime-4:#96700a;--crime-5:#b83a78";
const DARK = "--crime-1:#338ced;--crime-2:#e76624;--crime-3:#00a888;--crime-4:#d28e05;--crime-5:#e24d8b";

export const CRIME_CSS = `${TABLE_CSS}
  .crime-page{${LIGHT}}
  @media (prefers-color-scheme: dark){:root:not([data-theme="light"]) .crime-page{${DARK}}}
  :root[data-theme="dark"] .crime-page{${DARK}}
  .crime-page :is(select, input) { border-color: var(--tint-neutral-bd) !important }
  .crime-page :is(p, li, details) a, .crime-link { text-decoration: underline }
  .crime-table th[scope="row"] { font-weight: 400 }
  .crime-link { background: none; border: 0; padding: 0; min-height: 24px; font: inherit; color: var(--primary-700); text-align: start; cursor: pointer }
  .crime-head { display: flex; flex-wrap: wrap; align-items: center; gap: 0.4rem 1.5rem; margin-top: 0.5rem }
  .crime-head h1 { margin: 0; font-size: 1.6rem }
  .crime-tabs { display: flex; flex-wrap: wrap; gap: 0.35rem }
  .crime-filters { display: flex; flex-wrap: wrap; gap: 0.5rem 0.6rem; align-items: end }
  .crime-filters > * { flex: 1 1 8.4rem; margin: 0; font-size: 0.8rem }
  .crime-filters > .crime-years { flex-basis: 11rem }
  .crime-filters-open { display: none }
  .crime-answer { padding: 0.8rem 1rem; margin: 0.6rem 0; display: flex; flex-wrap: wrap; gap: 0.5rem 1.5rem; align-items: end }
  .crime-answer-main { flex: 1 1 20rem; min-width: 0; display: grid; gap: 0.5rem; align-self: start }
  .crime-lead { margin: 0; font-size: 1.1rem; line-height: 1.5 }
  .crime-facts { display: flex; flex-wrap: wrap; gap: 0.4rem 2rem; margin: 0 }
  .crime-facts dt { font-size: 0.82rem; color: var(--text-muted) }
  .crime-facts dd { margin: 0; display: flex; flex-wrap: wrap; align-items: baseline; gap: 0 0.5rem; font-size: 0.88rem }
  .crime-facts dd strong { font-size: 1.25rem }
  .crime-mini { direction: ltr; display: flex; align-items: flex-end; gap: 0.4rem; list-style: none; margin: 0; padding: 0; font-size: 0.75rem }
  .crime-mini li { display: flex; flex-direction: column; align-items: center; min-width: 2.7rem; margin: 0 }
  .crime-mini b { font-weight: 600 }
  .crime-mini i { width: 1.8rem; border-radius: 3px 3px 0 0; background: var(--tint-neutral-bd) }
  .crime-mini i.on { background: var(--primary-700) }
  .crime-mini i.part { background: none; border: 2px dashed var(--tint-neutral-bd); border-bottom: 0 }
  .crime-note { flex-basis: 100%; margin: 0.2rem 0; font-size: 0.88rem }
  .crime-links { flex-basis: 100%; display: flex; flex-wrap: wrap; gap: 0.2rem 1.2rem; font-size: 0.9rem }
  .crime-links a { display: inline-flex; align-items: center; min-height: 24px; text-decoration: underline }
  .crime-map { height: min(75vh, 680px) }
  .crime-map .leaflet-tile-pane { filter: grayscale(0.75) brightness(1.06) contrast(0.85) }
  .crime-map .leaflet-tooltip { white-space: normal; width: max-content; max-width: 260px }
  .crime-map-wait { position: absolute; z-index: 1000; inset-block-start: 0.6rem; inset-inline-start: 0.6rem; margin: 0; padding: 0.3rem 0.8rem;
    background: var(--surface); border: 1px solid var(--tint-neutral-bd); border-radius: var(--radius) }
  @media (max-width: 640px) {
    .crime-page :is(.crime-tabs, .crime-time) button { padding-inline: 0.7rem }
    .crime-filters-open { display: flex; width: 100%; justify-content: space-between; gap: 0.8rem; text-align: start; white-space: normal }
    .crime-filters:not(.is-open) { display: none }
    .crime-filters.is-open { margin-top: 0.6rem }
    .crime-map { height: 58vh }
    .crime-links :is(a, button) { min-height: 44px }
    .crime-mini { width: 100%; justify-content: space-between; gap: 0.1rem }
  }
  @media (hover: hover) and (pointer: fine) {
    .crime-page :is(.crime-tabs, .crime-time) button { min-height: 36px; padding-block: 0.25rem }
    .crime-page .crime-filters :is(select, input), .crime-page .crime-time select { min-height: 36px !important; height: 36px }
  }`;
