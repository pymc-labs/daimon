const $ = (s) => document.querySelector(s),
  $$ = (s) => Array.from(document.querySelectorAll(s))
// Everything shown comes from build.py: the base graph, and one comparison if there is any.
const { repo, base, prs, ids } = await new Response(
  new Blob([Uint8Array.from(atob($('#data').textContent), (c) => c.charCodeAt(0))])
    .stream()
    .pipeThrough(new DecompressionStream('gzip')),
).json()
$('#data').remove()
const num = (n) => n.toLocaleString('en-US'),
  cap = (s) => s[0].toUpperCase() + s.slice(1)
const esc = (s) =>
  String(s ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
const plural = (n, t) => num(n) + ' ' + t + (n === 1 ? '' : t === 'class' ? 'es' : 's')
const div = (s, c = 'muted') => `<div class="${c}">${s}</div>`

const canvas = $('#canvas'),
  world = $('#world'),
  cards = $('#cards'),
  lines = $('#lines'),
  left = $('#left'),
  right = $('#right'),
  pop = $('#pop'),
  tip = $('#tip'),
  dialog = $('#dialog')
const root = '@',
  A = (k) => '@a/' + k,
  C = (k) => '@c/' + k
let mode = 'concept',
  ref = '',
  pr,
  only = false,
  wiring = 1,
  scope = root,
  chosen = '',
  tab = '',
  leftMode = '',
  trail = []
let model, edges, entries, affected, tops
let rects = new Map(),
  pairs = new Map(),
  bounds,
  hover = '',
  z = 1,
  zy = 1,
  x = 0,
  y = 0,
  drag,
  focused = '',
  lastDive = 0
const get = (id) => model.get(id)
const shortDir = (s) =>
  s
    .replace(/^packages\/(?:adapters\/)?[^/]+\/daimon\/(?:adapters\/)?/, '')
    .replace(/^apps\/[^/]+\/src\//, '')
const glyph = (n) =>
  n.kind === 'range'
    ? 'grid'
    : n.kind === 'group'
      ? 'folder'
      : n.kind === 'concept'
        ? n.key
        : n.kind === 'area'
          ? 'concept'
          : n.kind === 'root'
            ? 'grid'
            : n.kind
const name = (n) => (n.kind === 'file' ? n.id.split('/').pop() : n.name)
const file = (n) => get(n.id.split('::')[0])
const byName = (a, b) => name(a).localeCompare(name(b))
const path = (n) => (n.kind === 'concept' ? get(A(n.area)).name : n.kind === 'area' ? n.desc : n.id)
const chain = (n) => {
  let list = []
  for (; n; n = get(n.up)) list.unshift(n)
  return list
}
const inside = (p, n) => n.start >= p.start && n.start < p.end
let pin = '',
  split = ''
function matches(n) {
  if (!pin) return true
  if (n.inScope !== undefined) return n.inScope
  if (mode === 'concept') return n.id.startsWith(pin + '/')
  const c = get(C(n.concept))
  return !!c && (c.id === pin || c.up === pin)
}

const shown = (n) =>
  matches(n) &&
  (!only || n.status) &&
  (!['area', 'concept'].includes(n.kind) || n.files || n.status === 'removed')
const kids = (n) => n.children.filter(shown)
const count = (n, label) => (n ? plural(n, label) : '')
const summary = (n) =>
  [
    count(n.kind === 'area' ? kids(n).length : 0, 'concept'),
    count(only ? n.touched : n.files, 'file') || count(n.children.length, 'member'),
  ]
    .filter(Boolean)
    .join(' · ')
const locText = (n) => num(n.loc) + ' LOC'
const shortLoc = (n) => (n.loc < 1000 ? num(n.loc) : +(n.loc / 1000).toFixed(1) + 'k') + ' LOC'
const badge = (s, t = cap(s)) => `<span class="badge ${s}">${t}</span>`
const status = (n) => nodeBadge(n)
const dot = (n) => (n.status ? `<i class="mark ${n.status}"></i>` : '')
const tag = (n) => (n.status ? 'touched ' + n.status : '')
function load() {
  pr = prs[ref]
  model = new Map()
  function add(n) {
    model.set(n.id, { ...n, children: [] })
  }
  add({ id: root, kind: 'root', name: 'Overview' })
  const view = pr || base
  const describe = (list, id) => list.find((entry) => entry.id === id)?.desc
  for (const a of view.areas)
    add({
      ...a,
      key: a.id,
      id: A(a.id),
      kind: 'area',
      up: root,
      previous: describe(base.areas, a.id),
    })
  for (const c of view.concepts)
    add({
      ...c,
      key: c.id,
      id: C(c.id),
      kind: 'concept',
      up: A(c.area),
      previous: describe(base.concepts, c.id),
    })
  for (const n of base.nodes) add(n)
  if (pr) {
    for (const [id, line] of Object.entries(pr.lines)) get(id).line = line
    for (const [id, loc] of Object.entries(pr.sizes)) get(id).loc = loc
    for (const n of pr.nodes) add({ ...n, previous: get(n.id)?.desc })
  }
  if (pin && !(mode === 'folder' ? ['area', 'concept'] : ['folder']).includes(get(pin)?.kind))
    pin = ''
  const lookup = ids.map((id) => get(id))
  const states = new Map(),
    key = (a, b) => a * ids.length + b
  for (const [a, b] of base.links) states.set(key(a, b), '')
  for (const [a, b] of pr?.linksAdded || []) states.set(key(a, b), 'added')
  for (const [a, b] of pr?.linksRemoved || []) states.set(key(a, b), 'removed')
  edges = []
  for (const [k, state] of states)
    edges.push([lookup[Math.floor(k / ids.length)], lookup[k % ids.length], state])
  for (const [a, b] of edges) {
    ;(a.uses ??= []).push(b)
    ;(b.users ??= []).push(a)
  }
  entries = Array.from(model.values()).slice(1)
  for (const n of entries) {
    if (n.up) continue
    const f = file(n)
    n.concept = f?.concept
    n.planned = !!f?.planned
    n.up = get(n.parent)?.id || root
    if (mode === 'concept' && n.kind === 'file' && get(C(n.concept))) {
      n.up = C(n.concept)
      const c = get(n.up)
      c.total = (c.total || 0) + 1
    }
  }
  for (const n of entries) {
    if (
      (mode === 'concept' && n.kind === 'folder') ||
      (mode === 'folder' && ['area', 'concept'].includes(n.kind))
    )
      continue
    if (mode === 'concept' && n.kind === 'file' && get(n.up).total > 8) {
      const id = n.up + '/' + n.parent
      if (!get(id)) {
        add({
          id,
          kind: 'group',
          name: shortDir(n.parent),
          folder: n.parent,
          desc: get(n.parent)?.desc,
          concept: n.concept,
          up: n.up,
        })
        get(n.up).children.push(get(id))
      }
      n.up = id
    }
    get(n.up).children.push(n)
  }
  tops = {}
  for (const kind of ['area', 'folder'])
    tops[kind] = entries.filter((n) => n.kind === kind && n.up === root).map((n) => n.id)
  // Partition large sibling sets only. Each child retains its true path.
  function subdivide(n) {
    const folders = n.children.filter((c) => c.kind === 'folder')
    const list = n.children.filter((c) => c.kind !== 'folder')
    if (
      list.length > 24 &&
      (!pin || list.filter(matches).length > 24) &&
      n.kind !== 'root' &&
      n.kind !== 'area'
    ) {
      list.sort(
        (a, b) => (a.kind === 'folder' ? 0 : 1) - (b.kind === 'folder' ? 0 : 1) || byName(a, b),
      )
      const step = Math.ceil(list.length / Math.ceil(list.length / 22))
      n.children = [...folders]
      for (let i = 0; i < list.length; i += step) {
        const group = list.slice(i, i + step),
          first = group[0],
          last = group.at(-1)
        const prefix = (c) => name(c).replace(/^_+/, '').split(/[_.]/)[0] || '_'
        const title =
          prefix(first) === prefix(last)
            ? prefix(first) + '_*'
            : prefix(first) + ' – ' + prefix(last)
        const id = n.id + '/@' + i
        const r = {
          id,
          kind: 'range',
          name: title,
          concept: n.concept,
          children: group,
          up: n.id,
          desc: name(first) + ' – ' + name(last),
        }
        model.set(id, r)
        n.children.push(r)
        for (const c of group) c.up = id
      }
    }
    for (const child of n.children) subdivide(child)
  }
  subdivide(get(root))
  let seq = 0
  function walk(n) {
    n.start = seq++
    n.files = +(n.kind === 'file')
    n.symbols = +['class', 'function'].includes(n.kind)
    n.touched = 0
    for (const c of n.children) {
      walk(c)
      if (!matches(c)) continue
      n.files += c.files
      n.symbols += c.symbols
      n.touched += c.touched
    }
    // Group the entire subtree before the changes-only filter hides unchanged siblings.
    const contents = pin ? n.children.filter(matches) : n.children
    if (pin && !['file', 'function', 'class'].includes(n.kind)) n.inScope = !!contents.length
    if (!n.status && contents.some((c) => c.status)) {
      n.status = 'changed'
      if (['area', 'concept', 'group', 'range'].includes(n.kind)) {
        const parts = n.kind === 'area' ? contents.filter((c) => c.files) : contents
        const s = parts[0]?.status
        if ((s === 'added' || s === 'removed') && parts.every((c) => c.status === s)) n.status = s
      }
    }
    n.fresh = n.status === 'added' && ['area', 'concept', 'folder'].includes(n.kind)
    // Source spans already include nested definitions. Count each file once.
    n.loc ??= contents.reduce(
      (size, c) => size + (c.status === 'removed' && n.status !== 'removed' ? 0 : c.loc),
      0,
    )
    if (n.files && n.children.length && n.children.every((c) => c.planned)) n.planned = true
    if (n.kind === 'file' && n.status) n.touched = 1
    if (n.kind === 'concept' || n.kind === 'folder')
      n.children.sort(
        (a, b) => (a.kind === 'folder' ? 0 : 1) - (b.kind === 'folder' ? 0 : 1) || byName(a, b),
      )

    n.end = seq
  }
  walk(get(root))

  affected = entries.filter((n) => n.kind === 'file' && n.status)
  if (pin && (!get(root).inScope || (only && !affected.some(matches)))) {
    pin = ''
    load()
    return
  }
  for (const n of entries) n.query = (name(n) + ' ' + path(n)).toLowerCase()
}
function info(n) {
  if (n.kind === 'area' || n.kind === 'range') return summary(n)
  if (n.kind === 'concept') return n.files ? summary(n) : 'No files'
  if (['folder', 'group'].includes(n.kind)) return summary(n)
  if (n.kind === 'file') return mode === 'concept' ? shortDir(n.parent) : get(C(n.concept))?.name
  return cap(n.kind) + (n.line ? ' · L' + n.line : '')
}
// By position, so a new area or top folder has a colour without an edit here.
const tones = {
  area: '#4f83cd #8970c9 #6375c7 #319d88 #d78a53 #c96c7e #cf9636 #3499ad #637fa3'.split(' '),
  folder: ['#4f83cd', '#8673c1', '#319d88'],
}
function tone(n) {
  const kind = mode === 'folder' ? 'folder' : 'area'
  const id = kind === 'folder' ? n.id.split('/')[0] : A(n.area || get(C(n.concept))?.area || n.key)
  return tones[kind][tops[kind].indexOf(id) % tones[kind].length] || '#7086a6'
}
const goAttr = (n) => `data-go="${esc(n.id)}"`
function row(n, subtitle = '', suffix = '', attr = '') {
  return `<button class="row" style="--group:${tone(n)}" ${goAttr(n)} ${attr}>${icon(glyph(n), 16)}<div><div class="ell">${esc(name(n))}</div>${subtitle ? `<small class="ell">${esc(subtitle)}</small>` : ''}</div>${suffix}</button>`
}
