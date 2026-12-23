function clearHover() {
  hover = ''
  hideTip()
}
function hideTip() {
  tip.hidden = true
  clearTimeout(tip.timer)
}
function tooltip(html, e) {
  hideTip()
  tip.timer = setTimeout(() => {
    tip.innerHTML = html
    tip.hidden = false
    tip.style.left = Math.max(5, Math.min(e.clientX + 16, innerWidth - tip.offsetWidth - 10)) + 'px'
    tip.style.top =
      (e.clientY + tip.offsetHeight + 24 < innerHeight
        ? e.clientY + 18
        : e.clientY - tip.offsetHeight - 12) + 'px'
  }, 330)
}
canvas.onpointerover = (e) => {
  if (drag || e.pointerType === 'touch' || performance.now() - lastDive < 240) return
  const obj = e.target.closest('[data-go]'),
    l = pairs.get(e.target.closest('.edge')?.dataset.pair)
  const id = obj?.dataset.go || ''
  if (id !== hover && !l) {
    hover = id
    wires()
  }
  if (obj) {
    const n = get(id)
    tooltip(
      '<b>' +
        esc(name(n)) +
        '</b>' +
        div(esc(n.desc || path(n))) +
        div(esc(summary(n) || info(n)) + ' · ' + locText(n)),
      e,
    )
  } else if (l) tooltip(linkCounts(l) + div('Click to trace uses'), e)
  else hideTip()
}
canvas.onpointerleave = () => {
  clearHover()
  wires()
}
canvas.onwheel = (e) => {
  e.preventDefault()
  const b = canvas.getBoundingClientRect()
  if (!e.ctrlKey && (e.shiftKey || Math.abs(e.deltaX) > Math.abs(e.deltaY) * 0.45)) {
    stop()
    clearHover()
    x -= e.deltaX || e.deltaY
    y -= e.deltaX ? e.deltaY : 0
    frame()
  } else
    zoom(
      Math.exp(
        -clamp(-0.38, 0.38, e.deltaY * (e.deltaMode ? 16 : 1) * (e.ctrlKey ? 0.01 : 0.00245)),
      ),
      e.clientX - b.x,
      e.clientY - b.y,
    )
}
const pointers = new Map()
const pinch = () => {
  const [a, b] = pointers.values()
  return Math.hypot(a.clientX - b.clientX, a.clientY - b.clientY)
}
canvas.onpointerdown = (e) => {
  if (e.button > 1) return
  stop()
  pointers.set(e.pointerId, e)
  drag = { px: e.clientX, py: e.clientY, x, y, el: e.target }
  if (pointers.size === 2) {
    drag.distance = pinch()
    drag.moved = true
  }
  canvas.setPointerCapture(e.pointerId)
}
canvas.onpointermove = (e) => {
  if (!drag || !pointers.has(e.pointerId)) return
  pointers.set(e.pointerId, e)
  if (pointers.size === 2) {
    const [a, b] = pointers.values(),
      r = canvas.getBoundingClientRect()
    zoom(
      pinch() / Math.max(1, drag.distance),
      (a.clientX + b.clientX) / 2 - r.x,
      (a.clientY + b.clientY) / 2 - r.y,
    )
    drag.distance = pinch()
    return
  }
  const dx = e.clientX - drag.px,
    dy = e.clientY - drag.py
  if (!drag.moved && Math.hypot(dx, dy) < 4) return
  if (!drag.moved) {
    clearHover()
    wires()
    drag.moved = true
    canvas.classList.add('dragging')
  }
  x = drag.x + dx
  y = drag.y + dy
  frame()
}
canvas.onpointercancel = canvas.onpointerup = (e) => {
  pointers.delete(e.pointerId)
  const d = drag
  drag = null
  canvas.classList.remove('dragging')
  if (!d || d.moved || e.type === 'pointercancel') {
    wires()
    return
  }
  const id = d.el.closest('[data-go]')?.dataset.go,
    l = pairs.get(d.el.closest('.edge')?.dataset.pair)
  if (id) go(id)
  else if (l) trace(l)
  else if (!right.hidden) closeRight()
}

const bar = (title, id) =>
  div(`${title}<button class="square" id="${id}" title="Close">${icon('close')}</button>`, 'bar')
const ext = (url, s) =>
  `<a href="${esc(url)}" target="_blank" rel="noopener">${s} ${icon('open', 14)}</a>`
const label = (s) => div(s, 'label')
const nodeBadge = (n) =>
  n.planned ? badge('planned') : n.status ? badge(n.status, n.fresh ? 'New' : cap(n.status)) : ''
function diffSummary(files, symbols) {
  const cols = ['added', 'changed', 'removed']
  const cells = (title, items) =>
    `<tr><th>${title}</th>${cols
      .map((k) => {
        const count = items.filter((n) => n.status === k).length
        const id = title + '-' + k
        return `<td>${count ? `<button class="${k}" aria-pressed="${split === id}" data-split="${id}" title="Show ${k} ${title.toLowerCase()}">${num(count)}${icon('next', 11)}</button>` : '–'}</td>`
      })
      .join('')}</tr>`
  return `<table class="diff"><thead><tr><th></th>${cols.map((k) => `<th class="${k}"><i class="mark"></i>${cap(k)}</th>`).join('')}</tr></thead><tbody>${cells('Files', files)}${cells('Symbols', symbols)}</tbody></table>`
}
function reviewPanel() {
  const list = affected.filter(matches)
  const groups = new Map()
  for (const f of list) {
    const id = mode === 'concept' ? C(f.concept) : f.parent
    if (!groups.has(id)) groups.set(id, [])
    groups.get(id).push(f)
  }
  const symbols = pr.nodes
    .filter((n) => ['class', 'function'].includes(n.kind))
    .map((n) => get(n.id))
    .filter(matches)
  const kind = mode === 'concept' ? 'concept' : 'folder'
  const summary = div(
    `<div class="revision">${icon('pr', 15)}<b>${pr.label}</b>${pr.url ? ext(pr.url + '/files', 'GitHub diff') : ''}</div>
  <h2>${esc(pr.title)}</h2>
  <p>${plural(list.length, 'file')} in ${plural(groups.size, kind)}</p>
  ${diffSummary(list, symbols)}`,
    'detail comparison',
  )
  if (split) {
    const [type, k] = split.split('-')
    const subset = (type === 'Files' ? list : symbols).filter((n) => n.status === k)
    if (subset.length)
      return (
        summary +
        `<button class="returnList" data-split="">${icon('back', 15)}All ${kind}s</button>` +
        div(
          label(cap(k) + ' ' + type.toLowerCase() + ' (' + num(subset.length) + ')') +
            '<div id="subset"></div>',
          'scroll',
        )
      )
    split = ''
  }
  const sorted = [...groups].sort(
    ([a, l], [b, r]) =>
      Number(!!get(b).fresh) - Number(!!get(a).fresh) ||
      r.length - l.length ||
      byName(get(a), get(b)),
  )
  const rows = sorted
    .map(([id, files]) => {
      const n = get(id),
        sub = kind === 'folder' ? shortDir(n.parent || '') : ''
      return row(
        n,
        sub,
        (n.fresh || n.planned || n.status === 'removed' ? nodeBadge(n) : '') +
          `<small class="fileQty">${files.length}</small>` +
          icon('next', 13),
      )
    })
    .join('')
  return (
    summary +
    div(`<div class="label">Affected ${kind}s<span>Files</span></div>` + rows, 'scroll reviewList')
  )
}
function renderLeft() {
  left.hidden = !leftMode
  $('#explore').classList.toggle('on', !!leftMode)
  if (!leftMode) return
  let markup = pr
    ? div(
        ['pr', 'tree']
          .map(
            (k, i) =>
              `<button data-left="${k}" class="${leftMode === k ? 'active' : ''}">${i ? 'Explorer' : 'Changes'}</button>`,
          )
          .join('') +
          `<button class="square" id="closeLeft" title="Close">${icon('close')}</button>`,
        'tabs leftTabs',
      )
    : bar('Explorer', 'closeLeft')
  if (leftMode === 'pr') markup += reviewPanel()
  else {
    const n = get(scope)
    markup += div(
      `${scope !== root ? row(get(n.up), '', icon('back', 15)) : ''}${label(esc(name(n)))}${kids(n)
        .map((c) =>
          row(
            c,
            mode === 'concept' && c.kind === 'file'
              ? shortDir(c.parent)
              : c.files
                ? plural(c.files, 'file')
                : '',
            dot(c) + icon('next', 14),
          ),
        )
        .join('')}`,
      'scroll',
    )
    markup += div(
      `${pr ? pr.label : 'main'} · ${(pr || base).sha.slice(0, 7)}<br>${plural(get(root).files, 'file')} · ${locText(get(root))}`,
      'empty',
    )
  }
  left.innerHTML = markup
  $('#closeLeft').onclick = () => toggleLeft('')
  if ($('#subset')) {
    const [type, k] = split.split('-')
    const items =
      type === 'Files'
        ? affected
        : pr.nodes.filter((n) => ['class', 'function'].includes(n.kind)).map((n) => get(n.id))
    batch(
      $('#subset'),
      items.filter((n) => n.status === k && matches(n)),
      (n) =>
        row(n, n.kind === 'file' ? shortDir(n.parent) : shortDir(file(n).id), icon('next', 13)),
    )
  }
}

function toggleLeft(value) {
  leftMode = value
  if (value && innerWidth <= 1060) {
    right.hidden = true
    chosen = ''
    if (focused) {
      focused = ''
      cards.replaceChildren()
      graph()
    }
  }
  renderLeft()
  syncURL()
  resizeMap()
}
function shell() {
  syncURL()
  $('#branch').innerHTML =
    icon(pr ? 'pr' : 'branch', 16) +
    (pr
      ? pr.label
      : 'main' + (Object.keys(prs).length ? '<span class="compare">Compare PR</span>' : '')) +
    icon('down', 14)
  $('#branch').classList.toggle('active', !!pr)
  $('#branch').title = 'Choose main or a pull request'
  for (const b of $$('nav button')) b.classList.toggle('active', b.dataset.mode === mode)
  $('#back').hidden = !trail.length && !focused
  $('#crumbs').innerHTML = chain(get(scope))
    .filter((n) => n.kind !== 'range' || n.id === scope)
    .map(
      (n) =>
        `<button ${goAttr(n)} title="${esc(name(n))}">${n.kind === 'root' ? icon('grid', 15) : ''}<span>${esc(name(n))}</span></button>`,
    )
    .join(icon('next', 13))
  $('#crumbs').scrollLeft = 10000
  $('#wires').innerHTML =
    icon('wires', 18) +
    `<span>${['Links hidden', 'Key links', 'All links'][wiring]}</span>` +
    icon('down', 14)
  $('#hint').innerHTML =
    icon('mouse', 15) + 'Scroll to zoom<i></i>' + icon('hand', 15) + 'Drag to pan'
  $('#explore').innerHTML = icon('panel', 16) + '<span>' + (pr ? 'Changes' : 'Explorer') + '</span>'
  $('#explore').title = leftMode ? 'Close sidebar' : 'Show ' + (pr ? 'changes' : 'explorer')
  $('#explore').setAttribute('aria-expanded', !!leftMode)
  $('#lens').hidden = !pin
  if (pin) $('#lens').innerHTML = esc(name(get(pin))) + icon('close', 13)
  $('#filter').hidden = !pr
  $('#filter').setAttribute('aria-pressed', only)
  $('#filter').setAttribute('aria-label', 'Changes only')
  $('#filter').title = only ? 'Include unchanged items' : 'Show only changed items'
  $('#filter').innerHTML = icon(only ? 'check' : 'pr', 15) + '<span>Changes only</span>'
}
function syncURL() {
  // A signed download link would break if its query changed.
  if (location.protocol === 'file:' || new URLSearchParams(location.search).has('sig')) return
  const url = new URL(location.href)
  for (const [key, value] of [
    ['pr', ref || (Object.keys(prs).length ? 'main' : '')],
    ['view', mode === 'folder' ? 'structure' : ''],
    ['only', only ? '1' : ''],
    ['focus', chosen],
    ['in', pin],
    ['list', split],
    ['panel', chosen && ['References', 'Used by', 'Uses', 'Inside'].includes(tab) ? tab : ''],
  ]) {
    if (value) url.searchParams.set(key, value)
    else url.searchParams.delete(key)
  }
  if (url.href !== location.href) history.replaceState(null, '', url)
}
function render() {
  right.classList.remove('tracing')
  document.body.classList.toggle('comparing', !!pr)
  document.title = (pr ? pr.label + ' · ' : '') + 'Daimon Blueprint'
  if (focused) {
    cards.replaceChildren()
    cache.clear()
  }
  focused = ''
  pop.hidden = true
  if (dialog.open) dialog.close()
  renderLeft()
  if (chosen) inspect(get(chosen))
  else right.hidden = true
  shell()
  graph()
}
function go(id, save = true) {
  let n = get(id)
  if (!n) return
  if (save && id !== (chosen || scope)) record()
  if (pin && id !== root && (!matches(n) || n.start == null)) {
    pin = ''
    split = ''
    load()
    n = get(id)
  }
  if (
    (n.kind === 'folder' && mode === 'concept') ||
    (['area', 'concept'].includes(n.kind) && mode === 'folder')
  ) {
    mode = mode === 'concept' ? 'folder' : 'concept'
    load()
    n = get(id)
  }
  if (!shown(n) && id !== root) only = false
  chosen = id === root ? '' : id
  tab = ''
  scope = n.children.length || id === root ? id : n.up
  if (innerWidth <= 870 || (id !== root && innerWidth < 1650)) leftMode = ''
  render()
  if (chosen) centerOn(chosen)
  else fit()
}
function back() {
  if (focused && !right.classList.contains('tracing')) {
    go(focused, false)
    return
  }
  const prev = trail.pop()
  if (!prev) {
    right.classList.remove('tracing')
    if (!right.hidden) closeRight()
    else if (scope !== root) go(get(scope).up, false)
    else fit()
    return
  }
  if (mode !== prev.mode || pin !== prev.pin) {
    mode = prev.mode
    pin = prev.pin
    only = prev.only
    load()
  }
  ;({ scope, chosen, only, leftMode, split, tab } = prev)
  render()
  if ($('#left .scroll')) $('#left .scroll').scrollTop = prev.offset
  if ($('#right .scroll')) $('#right .scroll').scrollTop = prev.rightY
  if (prev.focused) {
    $('.mapBtn')?.click()
    return
  }
  glide(prev)
}
function closeRight() {
  if (focused) {
    go(focused, false)
    return
  }
  if (right.classList.contains('tracing')) {
    back()
    return
  }
  const old = canvas.clientWidth
  right.hidden = true
  chosen = ''
  x += (canvas.clientWidth - old) / 2
  shell()
  if (z < 1.2) resizeMap()
  else frame()
}
function describe(n) {
  const f = file(n),
    sha = n.status === 'removed' ? pr.baseSha : pr ? pr.sha : base.sha
  let links = ''
  if (repo && n.kind === 'folder') links = ext(`${repo}/tree/${sha}/${n.id}`, 'GitHub')
  if (n.kind === 'group')
    links = `<button class="textbtn" ${goAttr(get(n.folder))}>${icon('folder', 14)}Full folder</button>`
  if (f?.kind === 'file') {
    if (repo)
      links += ext(
        `${repo}/blob/${sha}/${f.id}#L${n.line || 1}`,
        n.status === 'removed' ? 'Base source' : 'Source',
      )
    links += `<button class="textbtn" ${goAttr(get(f.parent))}>${icon('folder', 14)}Folder</button>`
    if (get(C(n.concept)))
      links += `<button class="textbtn" ${goAttr(get(C(n.concept)))}>${icon('concept', 14)}${esc(get(C(n.concept)).name)}</button>`
  }
  return div(
    `<div class="stats">${status(n)}${n.shared ? 'Shared' : ''}${n.line ? 'Line ' + n.line : ''}</div><h2>${esc(name(n))}</h2>
 ${f?.kind === 'file' || n.kind === 'folder' ? div(esc(n.id)) : ''}
 ${n.previous && n.previous !== n.desc ? `<p class="muted">Before <s>${esc(n.previous)}</s></p>` : ''}
 ${n.desc ? `<p>${esc(n.desc)}</p>` : ''}
 ${n.was ? `<p class="muted">Moved from <s>${esc(get(C(n.was)).name)}</s></p>` : ''}
 ${n.kind === 'concept' && !n.children.length ? '<p>No files on this branch.</p>' : ''}
 ${div([locText(n), n.touched && n.kind !== 'file' ? plural(n.touched, 'affected file') : ''].filter(Boolean).join(' · '))}
 ${links}`,
    'detail',
  )
}
function endpoint(n) {
  return n.kind === 'file' ? n.id : shortDir(n.id).replace('::', ' → ')
}
function batch(el, list, fn, limit = 70) {
  let i = 0
  function more() {
    const end = Math.min(i + limit, list.length)
    let html = ''
    for (; i < end; i++) html += fn(list[i], i)
    el.insertAdjacentHTML('beforeend', html)
    if (i < list.length) {
      const b = document.createElement('button')
      b.className = 'row'
      b.textContent = 'Show more (' + num(list.length - i) + ')'
      b.onclick = () => {
        b.remove()
        more()
      }
      el.append(b)
    }
  }
  more()
}
// Summarize cross-boundary references by destination or source.
function partition(links, focus, reverse) {
  const buckets = new Map()
  for (const link of links) {
    const item = link[reverse ? 0 : 1]
    let n = item
    if (focus.children.length) {
      n =
        mode === 'concept' && ['area', 'concept'].includes(focus.kind)
          ? get(C(item.concept)) || item
          : file(item)
      if (focus.kind === 'folder') while (n.up !== root && !inside(get(n.up), focus)) n = get(n.up)
    }
    const bucket = buckets.get(n) || { n, links: [], delta: 0 }
    bucket.links.push(link)
    if (link[2]) bucket.delta++
    buckets.set(n, bucket)
  }
  return [...buckets.values()].sort((a, b) => b.delta - a.delta || b.links.length - a.links.length)
}
function linkChanges(list) {
  const added = list.filter((e) => e[2] === 'added').length,
    removed = list.filter((e) => e[2] === 'removed').length
  return (
    (added ? badge('added', '+' + num(added)) : '') +
    (removed ? badge('removed', '−' + num(removed)) : '')
  )
}
function dependencies(el, links, focus, reverse, sorted = partition(links, focus, reverse)) {
  batch(el, sorted, ({ n, links, delta }, i) => {
    if (!focus.children.length) return row(n, endpoint(n), linkChanges(links))
    const sub =
      n.kind === 'file' ? shortDir(n.parent) : n.kind === 'concept' ? get(n.up).name : n.id
    return `<details data-bucket="${i}"><summary>${icon('next', 13)}${icon(glyph(n), 16)}<div class="ell">${esc(name(n))}<small class="ell">${esc(sub)}</small></div>${delta ? linkChanges(links) : ''}${delta === links.length ? '' : `<span class="muted">${num(links.length)}</span>`}</summary></details>`
  })
  el.onclick = (e) => {
    const details = e.target.closest('[data-bucket]')
    if (!details || details.childElementCount > 1) return
    const bucket = sorted[+details.dataset.bucket]
    details.insertAdjacentHTML(
      'beforeend',
      `<button class="row textbtn" ${goAttr(bucket.n)}>Open ${bucket.n.kind} ${icon('arrow', 14)}</button>`,
    )
    edgeList(details, bucket.links)
  }
}
function edgeList(el, links) {
  links.sort((a, b) => Number(!!b[2]) - Number(!!a[2]))
  batch(
    el,
    links,
    ([a, b, s]) =>
      `<div class="connection">${s ? badge(s) : ''}${row(a, endpoint(a), icon('arrow', 14))}${row(b, endpoint(b))}</div>`,
    35,
  )
}

function inspect(n) {
  right.hidden = false
  const outgoing = [],
    incoming = [],
    internal = []
  for (const edge of edges) {
    const a = inside(n, edge[0]),
      b = inside(n, edge[1])
    if (a && b) internal.push(edge)
    else if (a) outgoing.push(edge)
    else if (b) incoming.push(edge)
  }
  const changes =
    pr && n.status
      ? (n.files && n.kind !== 'file'
          ? affected
          : pr.nodes.filter((v) => ['class', 'function'].includes(v.kind)).map((v) => get(v.id))
        ).filter((c) => n !== c && inside(n, c) && matches(c))
      : []
  const groups = {
    Changes: changes,
    Contents: kids(n),
    'Used by': incoming,
    Uses: outgoing,
    Inside: internal,
  }
  const partitions = {
    'Used by': partition(incoming, n, true),
    Uses: partition(outgoing, n, false),
  }
  const groupTitle = (groups, links) => {
    const kinds = new Set(groups.map((g) => g.n.kind))
    const unit = kinds.size === 1 ? [...kinds][0] : 'item'
    return plural(groups.length, unit) + ' / ' + plural(links.length, 'reference')
  }
  const delta = (arr) => (pr ? arr.filter((e) => e[2]) : [])
  const addedTo = delta(incoming),
    addedFrom = delta(outgoing),
    within = delta(internal)
  const all = [...addedTo, ...addedFrom, ...within]
  if ((tab !== 'References' || !all.length) && !groups[tab]?.length)
    tab = Object.keys(groups).find((k) => groups[k].length) || 'Contents'
  const map = outgoing.length || incoming.length
  const title = n.kind === 'group' ? 'Folder in ' + esc(get(C(n.concept)).name) : cap(n.kind)
  right.innerHTML =
    bar(icon(glyph(n)) + title, 'closeRight') +
    describe(n) +
    (map ? `<button class="mapBtn">${icon('wires', 16)} Map dependencies</button>` : '') +
    (all.length ? `<button class="pairFilter"></button>` : '') +
    '<div class="tabs"></div><div class="scroll"></div>'
  $('#closeRight').onclick = closeRight
  if (map)
    $('.mapBtn').onclick = (e) => {
      if (focused) {
        go(n.id, false)
        return
      }
      neighborhood(n, incoming, outgoing)
      e.currentTarget.innerHTML = icon('back', 15) + 'Return to diagram'
    }
  const el = $('#right .scroll')
  const tabs = $('#right .tabs')
  function show() {
    el.onclick = null
    el.replaceChildren()
    el.scrollTop = 0
    syncURL()
    const refs = tab === 'References' && !!all.length
    tabs.hidden = refs
    if (all.length)
      $('.pairFilter').innerHTML = refs
        ? icon('back', 15) + 'Back to details'
        : icon('wires', 14) + 'Reference changes ' + linkChanges(all) + icon('next', 14)
    if (refs) {
      for (const [title, links, reverse] of [
        ['Used by', addedTo, true],
        ['Uses', addedFrom, false],
        ['Internal', within, false],
      ]) {
        if (!links.length) continue
        if (links === within) {
          const d = document.createElement('details')
          d.innerHTML = `<summary>${icon('next', 14)}Internal references ${linkChanges(links)}</summary>`
          d.ontoggle = () => {
            if (d.open && d.childElementCount === 1) edgeList(d, links)
          }
          el.append(d)
          continue
        }
        const buckets = partition(links, n, reverse)
        const part = document.createElement('details')
        part.className = 'refSection'
        part.open = reverse || !addedTo.length
        part.innerHTML = `<summary>${icon('next', 14)}<div>${title}<small>${groupTitle(buckets, links)}</small></div>${linkChanges(links)}</summary><div></div>`
        el.append(part)
        dependencies(part.lastElementChild, links, n, reverse, buckets)
      }
      return
    }
    tabs.innerHTML = Object.entries(groups)
      .filter(([k, v]) => v.length || k === tab)
      .map(([k, rows]) => {
        const v = partitions[k] || rows
        return `<button class="${tab === k ? 'active' : ''}" data-tab="${k}" title="${num(v.length)}">${k}<span>${v.length < 1000 ? v.length : Math.round(v.length / 100) / 10 + 'k'}</span></button>`
      })
      .join('')
    const arr = groups[tab]
    if (!arr?.length) el.innerHTML = div('No static references found.', 'empty')
    else if (tab === 'Changes') {
      el.innerHTML = label(
        (n.files && n.kind !== 'file' ? 'Files' : 'Symbols') +
          ' in this ' +
          (pr.url ? 'PR' : 'branch'),
      )
      batch(el, arr, (c) => row(c, c.kind === 'file' ? shortDir(c.parent) : info(c), nodeBadge(c)))
    } else if (tab === 'Contents')
      batch(el, arr, (c) => row(c, locText(c) + ' · ' + info(c), nodeBadge(c) || icon('next', 14)))
    else if (tab === 'Inside') edgeList(el, arr)
    else {
      el.innerHTML = label(groupTitle(partitions[tab], arr))
      dependencies(el, arr, n, tab === 'Used by', partitions[tab])
    }
  }
  let prior = Object.keys(groups).find((k) => groups[k].length) || 'Contents'
  if (all.length)
    $('.pairFilter').onclick = () => {
      if (tab === 'References') tab = prior
      else {
        prior = tab
        tab = 'References'
      }
      show()
    }
  tabs.onclick = (e) => {
    const t = e.target.closest('[data-tab]')
    if (t) {
      tab = t.dataset.tab
      show()
    }
  }
  show()
}

function trace(l) {
  if (!right.classList.contains('tracing')) record()
  right.classList.add('tracing')
  chosen = ''
  clearHover()
  if (innerWidth <= 870) {
    leftMode = ''
    renderLeft()
  }
  right.hidden = false
  right.innerHTML =
    bar('Connections', 'closeRight') +
    div(
      `<b>${esc(name(l.p.n))} → ${esc(name(l.q.n))}</b> · ${num(l.f)}<br><b>${esc(name(l.q.n))} → ${esc(name(l.p.n))}</b> · ${num(l.b)}`,
      'detail',
    ) +
    '<div class="scroll"></div>'
  edgeList($('#right .scroll'), l.edges)
  $('#closeRight').onclick = closeRight
  shell()
  resizeMap()
}
function menu(el, html) {
  if (!pop.hidden && pop.anchor === el) {
    pop.hidden = true
    return
  }
  pop.anchor = el
  pop.hidden = false
  pop.className = el.id === 'wires' ? 'narrow' : ''
  pop.innerHTML = html
  const r = el.getBoundingClientRect()
  pop.style.left = Math.max(5, Math.min(innerWidth - pop.offsetWidth - 12, r.left)) + 'px'
  pop.style.top = r.bottom + 8 + 'px'
}
function snapshot(key, changedOnly = false, focus = '', list = '') {
  pin = focus
  split = list
  tab = ''
  ref = key
  only = !!key && changedOnly
  scope = root
  chosen = ''
  trail = []
  leftMode = key ? 'pr' : ''
  load()
  render()
  fit()
}
function record() {
  trail.push({
    scope,
    chosen: focused || chosen,
    x,
    y,
    z,
    zy,
    mode,
    only,
    leftMode,
    focused,
    pin,
    split,
    tab,
    offset: $('#left .scroll')?.scrollTop || 0,
    rightY: $('#right .scroll')?.scrollTop || 0,
  })
}
function clearPin() {
  record()
  const keep =
    chosen && ['file', 'class', 'function', 'folder', 'concept'].includes(get(chosen).kind)
  pin = ''
  split = ''
  load()
  go(keep ? chosen : root, false)
}
function setMode(m) {
  if (m === mode) return
  const id = focused || chosen || scope,
    n = get(id)
  record()
  const keep = ['file', 'class', 'function'].includes(n.kind)
  const destination = keep ? id : n.kind === 'group' ? n.folder : pin || root
  pin = !pin && ['area', 'concept', 'folder'].includes(n.kind) ? id : ''
  split = ''
  mode = m
  load()
  if (pin) {
    scope = root
    chosen = ''
    tab = ''
    leftMode = innerWidth > 1000 ? (pr ? 'pr' : 'tree') : ''
    render()
    fit()
  } else go(destination, false)
}
function toggleOnly() {
  record()
  only = !only
  if (only && pin && !affected.some(matches)) {
    pin = ''
    load()
  }
  if (!chosen || (only && !get(chosen)?.status)) {
    chosen = ''
    tab = ''
    scope = root
  }
  render()
  if (chosen) centerOn(chosen)
  else fit()
}

function search() {
  dialog.innerHTML =
    div(
      `${icon('search', 20)}<input id="query" aria-label="Search" placeholder="Concept, filename, path or symbol" autocomplete="off"><kbd>Esc</kbd>`,
      'bar',
    ) + '<div id="results" class="scroll"></div>'
  dialog.showModal()
  const q = $('#query'),
    el = $('#results')
  q.focus()
  let results = [],
    index = 0
  const norm = (s) => s.toLowerCase().replace(/[-_]+/g, ' ')
  const used = new Set(entries.filter((n) => n.kind === 'file').map((n) => n.concept))
  const source = entries.filter((n) =>
    n.start != null
      ? shown(n)
      : !pin && !only && (n.kind === 'folder' || (n.kind === 'concept' && used.has(n.key))),
  )
  const rank = (n) =>
    ['area', 'concept'].includes(n.kind) ? 0 : n.kind === 'file' ? 1 : n.kind === 'folder' ? 2 : 3
  function run() {
    const s = norm(q.value.trim()),
      words = s.split(/\s+/)
    index = 0
    results = []
    function group(title, items, total = items.length) {
      if (!items.length) return
      results.push(...items)
      const block = document.createElement('div')
      block.innerHTML = label(
        title +
          ' (' +
          (total === items.length ? num(total) : items.length + ' of ' + num(total)) +
          ')',
      )
      el.append(block)
      for (const n of items)
        block.insertAdjacentHTML(
          'beforeend',
          row(
            n,
            n.kind === 'file' ? shortDir(n.parent) : path(n),
            nodeBadge(n) || `<small>${cap(n.kind)}</small>`,
          ),
        )
    }
    el.replaceChildren()
    if (only || pin)
      el.insertAdjacentHTML(
        'beforeend',
        div(
          (only ? 'Changes only' : '') +
            (only && pin ? ' • ' : '') +
            (pin ? esc(name(get(pin))) : ''),
          'queryScope',
        ),
      )
    if (!s) group(mode === 'concept' ? 'Areas' : 'Folders', kids(get(root)))
    else {
      const hits = [[], [], [], []]
      for (const n of source) {
        const r = rank(n),
          title = norm(name(n)),
          key = norm(n.query)
        let score =
          title === s
            ? 0
            : title.startsWith(s)
              ? 1
              : title.includes(s)
                ? 2
                : words.every((w) => key.includes(w))
                  ? 3
                  : n.desc && words.every((w) => norm(n.desc).includes(w))
                    ? 4
                    : -1
        if (score >= 0) hits[r].push({ n, score: score + (n.status ? 0 : 0.15) })
      }
      const names = ['Concepts and areas', 'Files', 'Folders', 'Symbols']
      if (
        !hits[0].length &&
        !only &&
        mode === 'concept' &&
        words.length > 1 &&
        hits.every((list) => list.every((x) => x.score >= 4))
      )
        group(
          'Related concepts',
          source
            .filter(
              (n) =>
                !rank(n) &&
                words.some(
                  (w) =>
                    w.length > 3 && w !== 'self' && norm(name(n)).includes(w.replace(/s$/, '')),
                ),
            )
            .slice(0, 6),
        )
      hits.forEach((h, i) => {
        h.sort((a, b) => a.score - b.score || a.n.id.length - b.n.id.length)
        if (h.length)
          group(
            names[i],
            h.slice(0, limit).map((x) => x.n),
            h.length,
          )
      })
      if (!results.length) {
        el.insertAdjacentHTML(
          'beforeend',
          div(only ? 'No changes match this search.' : 'No results.', 'empty'),
        )
      }
      if (hits.some((h) => h.length > limit)) {
        const b = document.createElement('button')
        b.className = 'row more'
        b.textContent = 'Show more matches'
        b.onclick = () => {
          limit += 40
          run()
        }
        el.append(b)
      }
    }
    el.scrollTop = 0
    el.querySelector('[data-go]')?.classList.add('active')
  }
  let limit = 12
  q.oninput = () => {
    limit = 12
    run()
  }
  q.onkeydown = (e) => {
    if (e.key === 'Enter') {
      e.preventDefault()
      e.stopPropagation()
      if (results[index]) go(results[index].id)
      return
    }
    if (!['ArrowDown', 'ArrowUp'].includes(e.key) || !results.length) return
    e.preventDefault()
    const items = el.querySelectorAll('[data-go]')
    items[index]?.classList.remove('active')
    index = clamp(0, items.length - 1, index + (e.key === 'ArrowDown' ? 1 : -1))
    items[index].classList.add('active')
    items[index].scrollIntoView({ block: 'nearest' })
  }
  run()
}

for (const b of $$('[data-icon]')) b.insertAdjacentHTML('afterbegin', icon(b.dataset.icon))
$('#branch').onclick = (e) => {
  const files = (p) =>
    new Set(p.nodes.filter((n) => n.kind !== 'folder').map((n) => n.id.split('::')[0])).size
  const compared = Object.entries(prs).map(
    ([k, p]) =>
      `<button class="row" data-ref="${k}">${icon('pr')}<div>${esc(p.title)}<small>${p.label} · ${plural(files(p), 'file')}</small></div>${ref === k ? icon('check') : ''}</button>`,
  )
  menu(
    e.currentTarget,
    `<button class="row" data-ref="">${icon('branch')}<div>main<small>${base.sha.slice(0, 7)}</small></div>${!ref ? icon('check') : ''}</button><hr>${label('Compare')}` +
      (compared.join('') ||
        div('Each pull request links its own map in its Blueprint comment.', 'empty')),
  )
}
$('#wires').onclick = (e) =>
  menu(
    e.currentTarget,
    label('Connections') +
      ['Hide links', 'Key links', 'All links']
        .map(
          (s, i) =>
            `<button data-wire="${i}" class="row">${s}${wiring === i ? icon('check') : ''}</button>`,
        )
        .join('') +
      div(
        'Arrows point to the part used most often by the other. Click a line to see both directions.',
        'empty',
      ),
  )
$('#back').onclick = back
$('#filter').onclick = toggleOnly
$('#lens').onclick = clearPin
$('#explore').onclick = () => toggleLeft(leftMode ? '' : pr ? 'pr' : 'tree')
$('#searchBtn').onclick = search
$('#fit').onclick = () => (focused ? fitPeers() : go(root))

$('#in').onclick = () => zoom(1.25)
$('#out').onclick = () => zoom(0.8)
$('#help').onclick = () => {
  dialog.innerHTML =
    bar('Exploring Daimon', 'done') +
    div(
      `<p>Click a card or a nested item to explore it. Zoom over a card to enter it. Use the path above the map to go back.</p>
 <p>Card size reflects nonblank lines of code (LOC) relative to siblings. The scale compresses large differences to keep labels readable. Hover for exact counts. Removed items use the base revision.</p>
 <p>Switch views with a concept or folder selected to isolate its files. Clear the filter above the diagram to see everything. Choose <b>main</b> in the header to see the code without the change.</p>
 <p>Arrows show the stronger direction of use between groups. Hover to isolate up to three of its strongest connections. Click a line for individual references in both directions. Map dependencies shows up to five groups on each side, with changed links first. The Uses and Used by tabs list all groups.</p>
 <p>A file belongs to the concept its docstring names, else the one its path matches in blueprint.toml. Links are static references in Python and TypeScript. Calls through objects and between services are missing.</p>
 <div class="stats">${badge('added')}${badge('changed')}${badge('removed')}${badge('planned')}</div>
 <p>Dashed cards are planned. In a comparison, green lines include added links and red dashes show removals.</p>
 ${[
   ['Search', '/'],
   ['Back', 'Esc'],
   ['Explorer', 'E'],
   ['Fit diagram', 'F'],
   ['Zoom', '+ / −'],
   ['Pan', 'Drag'],
 ]
   .map(([k, v]) => div(k + '<kbd>' + v + '</kbd>', 'row'))
   .join('')}
 ${div('main · ' + base.sha.slice(0, 7) + ' · ' + plural(base.nodes.length, 'node') + ' · ' + plural(base.links.length, 'link'), 'empty')}`,
      'guide',
    )
  dialog.showModal()
  $('#done').onclick = () => dialog.close()
}
dialog.onclick = (e) => {
  if (e.target === dialog) dialog.close()
}
document.addEventListener('pointerdown', (e) => {
  if (!pop.contains(e.target) && !pop.anchor?.contains(e.target)) pop.hidden = true
})
document.addEventListener('click', (e) => {
  const el = e.target.closest('button')
  if (!el) return
  if (canvas.contains(el)) {
    if (!e.detail && el.dataset.go) go(el.dataset.go)
    return
  }
  const d = el.dataset
  if (d.mode) setMode(d.mode)
  if (d.ref !== undefined) snapshot(d.ref)
  if (d.wire) {
    wiring = +d.wire
    pop.hidden = true
    shell()
    wires()
  }
  if (d.left) toggleLeft(d.left)
  if (d.split !== undefined) {
    split = d.split === split ? '' : d.split
    renderLeft()
    syncURL()
  }
  if (d.go) go(d.go)
})
document.onkeydown = (e) => {
  if (dialog.open) return
  if (e.key === 'Escape') {
    if (!pop.hidden) pop.hidden = true
    else if (leftMode && innerWidth <= 870) toggleLeft('')
    else back()
    return
  }
  if (e.key === '/' || ((e.metaKey || e.ctrlKey) && e.key === 'k')) {
    e.preventDefault()
    search()
    return
  }
  if (e.metaKey || e.ctrlKey || e.altKey) return
  const shortcuts = { e: 'explore', f: 'fit', '+': 'in', '=': 'in', '-': 'out', '?': 'help' }
  if (shortcuts[e.key]) $('#' + shortcuts[e.key]).click()
}
window.onresize = () => {
  shell()
  resizeMap()
}
const params = new URLSearchParams(location.search)
mode = params.get('view') === 'structure' ? 'folder' : 'concept'
const requested = params.get('pr') ?? Object.keys(prs)[0]
snapshot(
  Object.hasOwn(prs, requested) ? requested : '',
  params.get('only') === '1',
  params.get('in') || '',
  params.get('list') || '',
)

const initial = params.get('focus')
if (get(initial)?.v && initial !== root) {
  go(initial)
  const panel = params.get('panel')
  if (['References', 'Used by', 'Uses', 'Inside'].includes(panel)) {
    tab = panel
    inspect(get(chosen))
  }
}
