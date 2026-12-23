const paths = {
  concept: 'M12 2l10 5-10 5L2 7z M2 12l10 5 10-5 M2 17l10 5 10-5',
  tree: 'M9 3h6v5H9z M3 16h6v5H3z M15 16h6v5h-6z M12 8v4 M6 16v-4h12v4',
  branch: 'M6 3v12m3 3a3 3 0 1 1-6 0 3 3 0 1 1 6 0 M21 6a3 3 0 1 1-6 0 3 3 0 1 1 6 0 M18 9q0 9-9 9',
  pr: 'M5 8v8 M7.5 5.5a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0 M7.5 18.5a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0 M21 18.5a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0 M18.5 16V9q0-4-4-4H12m3-3-3 3 3 3',
  search: 'M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 1 1 15 0 M16 16l5 5',
  help: 'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0 M9 9a3 3 0 1 1 5 2.2q-2 1-2 3 M12 17v.2',
  panel: 'M5 3.5h14q2 0 2 2v13q0 2-2 2H5q-2 0-2-2v-13q0-2 2-2 M9 4v16',
  down: 'M6 9l6 6 6-6',
  next: 'M9 6l6 6-6 6',
  back: 'M20 12H4m7-7-7 7 7 7',
  close: 'M6 6l12 12M6 18 18 6',
  arrow: 'M5 12h14m-5-5 5 5-5 5',
  open: 'M6 18 18 6M7 6h11v11',
  expand: 'M14 4h6v6m0-6-6 6M4 14v6h6m-6 0 6-6',
  minus: 'M5 12h14',
  plus: 'M5 12h14M12 5v14',
  fit: 'M3 9V4h5m8 0h5v5m0 6v5h-5m-8 0H3v-5',
  wires:
    'M7 17c9 0 1-10 10-10M7 17a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0M22 7a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0',
  grid: 'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z',
  check: 'M4 12l5 5 11-11',
  folder: 'M3 6q0-2 2-2h5l2 3h7q2 0 2 2v9q0 2-2 2H5q-2 0-2-2z',
  file: 'M5 2h9l5 5v15H5z M14 2v6h5 M9 13h6m-6 4h4',
  class: 'M12 2 3 7v10l9 5 9-5V7z M3 7l9 5 9-5 M12 12v10',
  function: 'M14 4q-4-2-5 3L7 17q-1 5-5 3M4 10h9m2 3 6 7m0-7-6 7',
  mouse: 'M5 10a7 7 0 0 1 14 0v4a7 7 0 0 1-14 0z M12 7v4',
  hand: 'M8 12V5a1.5 1.5 0 0 1 3 0v6-8a1.5 1.5 0 0 1 3 0v8-6a1.5 1.5 0 0 1 3 0v7-4a1.5 1.5 0 0 1 3 0v7a7 7 0 0 1-12 5l-6-8q1-3 3-1l3 3z',
  pointer: 'M4 3l6 18 3-8 8-3z',
  slack:
    'M10 9V4a2 2 0 1 0-2 2H7 M15 10h5a2 2 0 1 0-2-2v-1 M14 15v5a2 2 0 1 0 2-2h1 M9 14H4a2 2 0 1 0 2 2v1 M6 10h3m5-4v3m4 5h-3m-5 4v-3',
  discord:
    'M8 6 7 4 4 6Q1 12 2 17l5 3 2-3m6 0 2 3 5-3q0-7-3-11l-3-2-1 2M6 7q6-3 12 0M6 16q6 3 12 0M9 11v2m6-2v2',
  teams: 'M2 7h12v12H2z M6 11h4m-2 0v5 M9 7a4 4 0 1 1 7 0 M17 10h5v5q-1 5-7 3',
  web: 'M2 4h20v16H2z M2 9h20M5 6.5h.1m3 0h.1',
  cli: 'M4 5l7 7-7 7m9 0h7',
  codingtools: 'M7 7l-5 5 5 5m10-10 5 5-5 5M14 4l-4 16',
  turns: 'M3 9h15l-5-5M21 15H6l5 5',
  sessions: 'M21 4H3v13h4v5l6-5h8z M7 9h10M7 13h6',
  channels: 'M10 3 6 21m12-18-4 18M4 9h17M3 15h17',
  context: 'M12 6Q9 3 2 4v15q7-1 10 2 3-3 10-2V4q-7-1-10 2v15',
  away: 'M20 15A9 9 0 0 1 9 3a9 9 0 1 0 11 12z',
  cards: 'M2 5h20v14H2z M2 10h20M6 15h4',
  agents: 'M4 8h16v12H4z M12 8V4M10 4h4M2 12v4m20-4v4M9 13v2m6-2v2',
  skills: 'M10 3q1 8 8 9-7 1-8 9-1-8-8-9 7-1 8-9z M19 2v6m-3-3h6',
  memory:
    'M12 5c-2-4-7-2-7 2-4 1-3 6-1 7-3 5 5 10 8 5 3 5 11 0 8-5 2-1 3-6-1-7 0-4-5-6-7-2v14M5 7l2 2m12-2-2 2m-5 7-3-3m3 3 3-3',
  helpers: 'M12 8a4 4 0 1 1-8 0 4 4 0 1 1 8 0M2 20q0-5 6-5t6 5M16 4q6 3 0 8m1 3q5 1 5 5',
  mcp: 'M8 3v5m8-5v5M5 8h14v3a7 7 0 0 1-14 0z M12 18v4',
  connections: 'M10 8l4-4a5 5 0 0 1 7 7l-4 4m-3 1-4 4a5 5 0 0 1-7-7l4-4m1 7 8-8',
  data: 'M4 6a8 3 0 1 0 16 0 8 3 0 1 0-16 0v12a8 3 0 0 0 16 0V6m0 6a8 3 0 0 1-16 0',
  github: 'M9 22v-4Q1 16 4 8L3 3l5 2q4-1 8 0l5-2-1 5q3 8-5 10v4M9 20q-5 1-7-3',
  office: 'M4 21V4h11v17M2 21h20m-7-11h5v11M8 8h3m-3 4h3m-3 4h3',
  compute: 'M6 18a5 5 0 0 1-1-10 7 7 0 0 1 13 1 4.5 4.5 0 0 1 0 9z',
  owntools: 'M21 7a6 6 0 0 1-8 7l-7 7a2 2 0 0 1-3-3l7-7a6 6 0 0 1 7-8l-4 4 4 4z',
  routines: 'M3 11A9 9 0 1 1 5 18M3 4v7h7M12 7v6l4 2',
  watches: 'M2 12q10-16 20 0-10 16-20 0z M15 12a3 3 0 1 1-6 0 3 3 0 1 1 6 0',
  longjobs: 'M5 3h14M5 21h14M7 3v5l10 8v5M17 3v5L7 16v5',
  leads: 'M3 4h18v15H3z M3 13h5l2 3h4l2-3h5',
  scheduler: 'M3 6h18v15H3z M3 11h18M8 3v5m8-5v5',
  permissions: 'M12 2q5 4 9 4 0 12-9 16Q3 18 3 6q4 0 9-4z M8 12l3 3 5-6',
  approvals: 'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0 M7 12l4 4 6-8',
  outsiders: 'M17 21a8 7 0 0 0-15 0M13 8a4 4 0 1 1-8 0 4 4 0 1 1 8 0M17 8h5',
  credentials: 'M13 13a6 6 0 1 0-2-2l-9 9h6v-3h3z M17 7h.2',
  privacy: 'M5 10h14v11H5z M8 10V7a4 4 0 0 1 8 0v3m-4 5v2',
  audit: 'M6 5H4v16h16V5h-2M8 3h8v5H8z M8 14l3 3 5-6',
  usage: 'M3 18a10 10 0 1 1 18 0zM12 15l5-6',
  claude: 'M12 2v20M2 12h20M5 5l14 14M5 19 19 5M8 3l8 18M3 16l18-8M3 8l18 8M8 21l8-18',
  openai: 'M12 2l9 5v10l-9 5-9-5V7zM12 8l4 2v4l-4 2-4-2v-4zM12 2v6m9 9-5-3m-8 0-5 3',
  gemini: 'M12 2Q12 12 22 12 12 12 12 22 12 12 2 12 12 12 12 2z',
  selfhosted: 'M3 3h18v7H3z M3 14h18v7H3z M7 6h.1M7 17h.1',
  features: 'M5 22V4q4-3 8 0t7 0v11q-4 3-8 0t-7 0',
  monitoring: 'M2 12h5L10 3l4 18 3-9h5',
  support: 'M3 17v-6a9 9 0 0 1 18 0v6q0 5-9 5M3 12h4v6H3zM21 12h-4v6h4z',
  evals: 'M9 3v7l-6 10h18l-6-10V3M7 3h10M7 14h10',
}
for (const [k, v] of Object.entries({
  artifacts: 'folder',
  models: 'class',
  defaults: 'concept',
  workflows: 'tree',
  identity: 'helpers',
  workspaces: 'grid',
  dms: 'sessions',
  billing: 'cards',
  contract: 'file',
  wizard: 'owntools',
  foundations: 'concept',
}))
  paths[k] = paths[v]
function icon(k, size = 17) {
  return `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${paths[k] || paths.class}"/></svg>`
}
// Small isometric objects, lit from the upper left.
function artwork(k) {
  const shape = (d, c = 2) => `<path d="${d}" fill="var(--l${c})"/>`
  const group = (x, y, s) => `<g transform="translate(${x} ${y})">${s}</g>`
  const box = (x, y, r, h) =>
    group(
      x,
      y,
      shape(`M${-r} 0l${r} ${-r * 0.54} ${r} ${r * 0.54}v${h}L0 ${r * 0.54 + h} ${-r} ${h}Z`, 3) +
        shape(`M${-r} 0L0 ${r * 0.54}v${h}l${-r} ${-r * 0.54}Z`) +
        shape(`M${-r} 0L0 ${-r * 0.54} ${r} 0 0 ${r * 0.54}Z`, 1),
    )
  const chat =
    shape('M0 0l6-3 29 15v21l-6 3L0 21Z', 3) +
    shape('M0 0l29 15v21l-15-8-7 3v-7l-7-4Z') +
    shape('M0 0l6-3 29 15-6 3Z', 1) +
    '<path stroke="white" stroke-width="2.3" stroke-linecap="round" d="M7 10l15 8M7 16l9 5"/>'
  const coin = (x, y) =>
    group(
      x,
      y,
      shape('M-15 0v6a15 7 0 0 0 30 0V0', 3) +
        shape('M-15 0a15 7 0 1 0 30 0 15 7 0 1 0-30 0', 1) +
        shape('M-10 0a10 4.5 0 1 0 20 0 10 4.5 0 1 0-20 0'),
    )
  const art = {
    platforms:
      box(30, 39, 24, 6) +
      group(
        13,
        10,
        shape('M0 0l6-3 33 17v23l-6 3L0 22Z', 3) +
          shape('M0 0l33 17v23L0 23Z') +
          shape('M0 0l6-3 33 17-6 3Z', 1) +
          '<path fill="white" d="M4 6l25 13v14L4 20Z"/>' +
          shape('M7 11l18 9v3L7 14Zm0 5 11 6v2L7 18Z', 1),
      ),
    conversation:
      group(50, 8, '<g transform="scale(-.91 .91)">' + chat + '</g>') + group(6, 19, chat),
    providers:
      box(30, 39, 25, 6) +
      box(30, 30, 22, 5) +
      box(30, 19, 20, 8) +
      '<path fill="white" d="M30 11q0 7 13 8-13 1-13 8-1-7-13-8 12-1 13-8"/>',
    agents:
      box(30, 39, 22, 6) +
      box(30, 23, 21, 14) +
      box(30, 16, 14, 6) +
      '<path fill="white" d="M14 29l4 2v6l-4-2zm8 4 4 2v6l-4-2z"/>' +
      shape('M36 34l10-5v3l-10 5Z', 1),
    tools: box(17, 34, 12, 13) + box(43, 34, 12, 13) + box(30, 16, 12, 14),
    unattended:
      box(30, 40, 23, 5) +
      shape('M14 29C14 5 35 1 40 7L50 13 32 50 23 45Q14 41 14 29Z', 1) +
      shape('M21 29C25 6 56 6 54 30 52 56 18 61 21 29', 3) +
      shape('M25 30C28 11 52 10 50 30 47 51 22 55 25 30', 2) +
      '<path fill="none" stroke="white" stroke-width="3" stroke-linecap="round" d="M38 20v12l6 3"/>',
    money: coin(36, 31) + coin(36, 22) + coin(36, 13) + coin(21, 43) + coin(21, 34),
    rules:
      shape('M6 9Q16 12 24 5L33 10Q42 14 53 12L45 39 30 55 20 49Q6 37 6 9', 1) +
      shape('M15 14Q26 16 33 10 41 16 53 12 53 44 30 55 16 44 15 14', 3) +
      shape('M15 14Q26 16 33 10L30 55Q16 44 15 14') +
      '<path fill="none" stroke="white" stroke-width="4" d="M23 30l7 7 14-15"/>',
    running:
      box(30, 37, 22, 8) +
      box(30, 25, 22, 8) +
      box(30, 13, 22, 8) +
      [0, 12, 24]
        .map((y) => group(0, y, '<path stroke="white" stroke-width="2.5" d="M12 19l9 5"/>'))
        .join(''),
  }
  return `<svg class="art" width="56" height="56" viewBox="0 0 60 60" aria-hidden="true">${art[k] || box(30, 36, 24, 10) + box(30, 21, 19, 9)}</svg>`
}
