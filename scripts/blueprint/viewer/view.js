let viewportW, viewportH
const mini = $('#mini')
const cache = new Map()
function subline(v) {
  const n = v.n
  if (n.kind === 'area') return summary(n)
  if (n.kind === 'file' && mode === 'concept' && ['concept', 'range'].includes(get(n.up).kind))
    return shortDir(n.parent)
  if (n.kind === 'file') return n.symbols ? plural(n.symbols, 'symbol') : shortDir(n.parent)
  if (n.kind === 'folder' || n.kind === 'group' || n.kind === 'range')
    return n.files ? summary(n) : plural(n.symbols, 'symbol')
  return info(n)
}
function contents(v, r, open) {
  const n = v.n,
    title = v.title,
    area = isArea(v),
    big = area || v.depth === 1
  const header = open ? chrome(v, r).head : r.h
  const roomy = r.w > 242 && header >= 53
  const large = big && r.w >= 300 && header >= 48
  const tight = header < 45 || r.w < 148
  const art = area && r.w > 169 && header >= 41
  const artSize = Math.floor(
    clamp(23, 46, Math.min(header - 10, r.w * 0.13, r.w - 38 - widthOf(title, 12, 650))),
  )
  const symbol = art
    ? artwork(n.key).replace(
        'class="art"',
        'class="art" style="width:' + artSize + 'px;height:' + artSize + 'px"',
      )
    : icon(glyph(n), large ? 23 : tight ? 15 : 18)
  const flag = n.fresh || n.planned
  const inset = large ? 15 : area && r.w < 270 ? 8 : roomy ? 12 : tight ? (flag ? 4 : 6) : 10
  const width = r.w - 2 * inset - 4
  const inheritedPlan = n.planned && v.parent?.n.planned
  let caption = n.status && !inheritedPlan ? cap(n.status) : ''
  if (caption && flag) caption = n.planned ? 'Planned' : 'New'
  else if (caption === 'Changed' && n.touched && n.kind !== 'file')
    caption = plural(n.touched, 'file') + ' affected'
  const mark = caption && flag && r.w > widthOf(title, 12) + 26 + widthOf(caption, 10.5, 650)
  const space =
    width -
    (art ? artSize + 8 : large ? 38 : tight ? 21 : 26) -
    (mark ? widthOf(caption, 11, 650) + 17 : caption && !area ? 12 : 0)
  let fs = large ? 18 : roomy ? 15 : tight ? 13 : 14
  while (fs > 12 && widthOf(title, fs, fs > 14 ? 650 : 500) > space - 1) fs--
  const multi = widthOf(title, fs, open || area ? 630 : 500) > space - 2
  const hideIcon = (multi && (header < 65 || r.w < 165)) || r.w < 60
  const full =
    (!multi || (area && hideIcon && widthOf(title, fs, 650) < width - 2)) &&
    header >= (big ? 40 : 51) &&
    space > 78
  const arrow = (roomy || area) && v.kids.length && widthOf(title, fs, 650) + 25 < space
  const meta = area && caption ? '' : subline(v)
  if (area && n.status === 'changed' && space - (arrow ? 20 : 0) < 185)
    caption = n.touched + ' affected'
  let sub = shortLoc(n) + (meta ? ' · ' + meta : '')
  const statusText = caption ? badge(n.planned ? 'planned' : n.status, caption) : ''
  const after = inheritedPlan ? '' : caption && mark ? statusText : dot(n)
  const subRoom = space - (arrow ? 15 : 0) - (caption && !mark ? widthOf(caption, 11, 650) + 25 : 0)
  const changes = !open && area && pr && n.status ? v.kids.filter((c) => c.n.status) : []
  const desc = changes.length || n.kind === 'range' ? '' : n.desc || ''
  const roomInside = !open && r.w > 150 && r.h > 80 && !multi
  const descLines = Math.ceil(widthOf(desc, 13) / (width * 0.84))
  const fitsDesc = roomInside && desc && descLines <= 3 && r.h >= 61 + descLines * 19
  // Without room for a paragraph, the description or its first clause joins the title's line.
  const clause = desc.match(/^(?=\S+ \S).{14,}?(?=[:;(—]| – )/)?.[0].trim()
  const explained = [desc, clause].flatMap((s) => (s ? [shortLoc(n) + ' · ' + s, s] : []))
  if (desc && !fitsDesc)
    sub = [sub + ' · ' + desc, ...explained].find((s) => widthOf(s, 12) < subRoom) || sub
  if (widthOf(sub, 12) > subRoom) sub = shortLoc(n)
  const showSub = full && widthOf(sub, 12) < subRoom
  const detail =
    full && (showSub || (caption && !mark))
      ? div((!mark ? statusText : '') + (showSub ? esc(sub) : ''), 'sub')
      : ''
  // A closed group can still preview real child names before the entire level fits.
  let extra = ''
  if (roomInside) {
    if (fitsDesc) extra = div(esc(desc), 'excerpt')
    if (changes.length || (v.kids.length && !area)) {
      const chips = []
      let room = width
      let rows = Math.min(4, Math.floor((r.h - 55 - (fitsDesc ? descLines * 19 + 6 : 0)) / 27))
      const items = changes.length
        ? changes.sort((a, b) => b.n.touched - a.n.touched)
        : [...v.kids].sort(
            (a, b) =>
              Number(!!b.n.status) - Number(!!a.n.status) ||
              b.n.files - a.n.files ||
              b.n.symbols - a.n.symbols,
          )
      for (const c of items) {
        const size = widthOf(c.title, 12) + (area ? 52 : 37)
        if (size > width) continue
        if (size > room) {
          rows--
          room = width
        }
        if (rows <= 0) break
        chips.push(
          '<span ' +
            goAttr(c.n) +
            '>' +
            icon(glyph(c.n), 13) +
            esc(c.title) +
            (area ? dot(c.n) : '') +
            '</span>',
        )
        room -= size
      }
      if (chips.length) extra += div(chips.join(''), 'preview')
    }
  }
  if (!open && !v.kids.length && r.w >= 330 && r.h > 148) {
    const columns = [
      ['Used by', n.users],
      ['Uses', n.uses],
    ].filter(([, list]) => list?.length)
    const cell = (width - 18) / columns.length
    const rows = Math.min(5, Math.floor((r.h - (extra ? 142 : 94)) / 29))
    if (rows > 0 && columns.length && cell > 124) {
      extra += div(
        columns
          .map(([heading, list]) => {
            const items = list.filter((c) => widthOf(name(c), 12) < cell - 43).slice(0, rows)
            return items.length
              ? div(
                  '<strong>' +
                    heading +
                    '<span>' +
                    num(list.length) +
                    '</span></strong>' +
                    items
                      .map(
                        (c) =>
                          '<span ' +
                          goAttr(c) +
                          '>' +
                          icon(glyph(c), 14) +
                          esc(name(c)) +
                          '</span>',
                      )
                      .join(''),
                  'uses',
                )
              : ''
          })
          .join(''),
        'references',
      )
    }
  }
  const spare = space - widthOf(title, fs, 650) - 48
  const beside =
    !detail && !multi && r.w >= 240
      ? [...explained, v.depth > 2 && shortLoc(n)].find((text) => text && widthOf(text, 12) < spare)
      : ''
  const tail =
    (beside ? '<span class="inlineLoc">' + esc(beside) + '</span>' : '') +
    (detail && !mark ? '' : after)
  const html = `<div class="head" style="padding:0 ${inset}px;${open ? 'height:' + header + 'px' : ''}">${hideIcon ? '' : symbol}<div class="titles"><div class="title" style="font-size:${fs}px">${esc(title)}</div>${detail}</div>${tail}${arrow ? icon('expand', 15) : ''}</div>${extra}`
  return html
}
function drawNode(v, r) {
  if (!visible(r)) return
  const n = v.n,
    k = n.id
  const kidsHere = children(v, r),
    open = !!kidsHere.length
  let o = cache.get(k)
  if (!o) {
    const box = document.createElement('button')
    box.style.setProperty('--group', tone(n))
    box.dataset.go = k
    box.setAttribute('aria-label', v.title + ', ' + locText(n))
    o = { box, n, v }
    cache.set(k, o)
    cards.append(box)
  }
  rects.set(k, o)
  const { box } = o
  Object.assign(o, r, { open })
  const classes = [
    'node',
    v.depth === 1 ? 'card' : 'inner',
    'level' + v.depth,
    open ? 'expanded' : 'closed',
    tag(n),
    n.planned ? 'planned' : '',
    pr && !n.status ? 'dim' : '',
    chosen === k ? 'selected' : '',
  ].join(' ')
  if (classes !== o.classes) {
    box.className = o.classes = classes
  }
  // Slide labels inside oversized boxes so panning never leaves a blank strip.
  const left = clamp(0, Math.max(0, r.w - 280), 14 - r.x)
  const top = clamp(0, Math.max(0, r.h - 140), 65 - r.y)
  const paintW = Math.min(r.w - left, viewportW - 28)
  const paintH = open ? r.h : Math.min(r.h - top, viewportH - 110)
  const size = Math.round(paintW * 10) + '/' + Math.round(paintH * 10) + '/' + open
  if (o.size !== size) {
    o.size = size
    const markup = contents(v, { ...r, w: paintW, h: paintH }, open)
    if (o.markup !== markup) {
      box.innerHTML = markup
      o.markup = markup
    }
  }
  box.style.width = r.w + 'px'
  box.style.height = r.h + 'px'
  box.style.paddingLeft = left + 'px'
  box.style.paddingRight = Math.max(0, r.w - left - paintW) + 'px'
  if (!open) {
    box.style.paddingTop = top + 'px'
    box.style.paddingBottom = Math.max(0, r.h - top - paintH) + 'px'
  } else {
    box.style.paddingTop = box.style.paddingBottom = '0px'
  }
  box.style.transform = `translate(${Math.round(r.x * 2) / 2}px,${Math.round(r.y * 2) / 2}px)`
  if (open) {
    groups.push([v, r, kidsHere])
    for (const [c, box] of kidsHere) drawNode(c, box)
  }
}
function frame() {
  viewportW = canvas.clientWidth
  viewportH = canvas.clientHeight
  if (focused) {
    peerFrame()
    return
  }
  world.style.transform = ''
  if (!animation && board.length) {
    const w = Math.max(
      ...board.map((v) => {
        const a = upperRect(v, z, 0, 0, zy)
        return a.x + a.w
      }),
    )
    const h = Math.max(
      ...board.map((v) => {
        const a = upperRect(v, z, 0, 0, zy)
        return a.y + a.h
      }),
    )
    x = clamp(viewportW * 0.45 - w, viewportW * 0.55, x)
    y = clamp(viewportH * 0.45 - h, viewportH * 0.55, y)
  }
  canvas.style.backgroundPosition = `${x % 20}px ${y % 20}px`
  const mag = Math.sqrt(z * zy)
  $('#percent').textContent = mag >= 10 ? num(Math.round(mag)) + '×' : Math.round(mag * 100) + '%'
  const rootRects = board.map((v) => [v, upperRect(v, z, x, y, zy)])
  groups = [[tree, { x, y, w: bounds.w * z, h: bounds.h * z }, rootRects]]
  rects = new Map()
  for (const [v, r] of rootRects) drawNode(v, r)
  for (const [k, o] of cache)
    if (!rects.has(k)) {
      o.box.remove()
      cache.delete(k)
    }
  wires()
  locator()
  if (!animation) {
    let current = root
    const cx = viewportW / 2,
      cy = viewportH / 2
    if (z > 1.12 || zy > 1.12)
      for (const o of rects.values())
        if (
          o.x < cx &&
          o.x + o.w > cx &&
          o.y < cy &&
          o.y + o.h > cy &&
          ((o.w > viewportW * 0.6 && o.h > viewportH * 0.5) || o.n.id === chosen)
        ) {
          current = o.n.id
          if (o.n.id === chosen && o.w < viewportW * 1.15 && o.h < viewportH * 1.15) break
        }
    const focus = rects.get(chosen)
    canvas.classList.toggle(
      'fitted',
      !!focus &&
        focus.w > viewportW * 0.86 &&
        focus.w < viewportW &&
        focus.h > viewportH * 0.54 &&
        focus.y >= 50,
    )
    if (current !== scope) {
      scope = current
      shell()
      if (leftMode === 'tree') renderLeft()
    }
  }
}
function choose(v, active) {
  if (!v.sorted)
    v.sorted = [...v.totals.values()].sort((a, b) =>
      pr
        ? b.added + b.removed - a.added - a.removed || b.edges.length - a.edges.length
        : b.edges.length - a.edges.length,
    )
  const all = v.sorted
  if (wiring === 2) return all
  if (active && active.parent === v) return all.filter((l) => l.p === active || l.q === active)
  if (pr) return all.filter((l) => l.added || l.removed).slice(0, v.kids.length + 3)
  if (v !== tree) return all.slice(0, Math.min(8, Math.ceil(v.kids.length * 0.72)))
  const seen = new Set()
  return all.filter((l, i) => {
    if (i >= v.kids.length - 1 && seen.has(l.p) && seen.has(l.q)) return false
    seen.add(l.p)
    seen.add(l.q)
    return true
  })
}
function rounded(points) {
  const p = [points[0]]
  for (let i = 1; i < points.length; i++)
    if (Math.hypot(points[i][0] - p.at(-1)[0], points[i][1] - p.at(-1)[1]) > 0.2) p.push(points[i])
  let path = 'M' + p[0].join(' ')
  for (let i = 1; i < p.length - 1; i++) {
    const a = p[i - 1],
      b = p[i],
      c = p[i + 1]
    const dist = (t) => Math.hypot(t[0] - b[0], t[1] - b[1])
    const d = Math.min(11, dist(a) * 0.48, dist(c) * 0.48)
    const inset = (t) => b.map((n, j) => n + ((t[j] - n) * d) / dist(t)).join(' ')
    path += ' L' + inset(a) + ' Q' + b.join(' ') + ' ' + inset(c)
  }
  return path + ' L' + p.at(-1).join(' ')
}
const midX = (r) => r.x + r.w / 2,
  midY = (r) => r.y + r.h / 2
function route(v, a, b, rows, dx, dy, offset, r, places) {
  const u = a.v,
    t = b.v,
    sx = Math.sign(midX(b) - midX(a)) || 1,
    sy = Math.sign(midY(b) - midY(a)) || 1
  const dist = Math.abs(midX(a) - midX(b)),
    dir = dist > Math.min(a.w, b.w) * 0.6 ? sx : 0
  const from = midX(a) + offset + dir * a.w * 0.26,
    to = midX(b) + offset - dir * b.w * 0.26
  if (u.row === t.row) {
    const ay = midY(a) + offset,
      by = midY(b) + offset
    if (Math.abs(u.col - t.col) === 1)
      return `M${midX(a) + (sx * a.w) / 2} ${ay} L${midX(b) - sx * (b.w / 2 + 2)} ${by}`
    const dir = u.row === rows.length - 1 ? -1 : 1
    const lane =
      midY(a) + dir * (a.h / 2 + Math.min(dy / 2, v === tree ? dy / 2 : 9)) + offset * 0.35
    return rounded([
      [from, midY(a) + (dir * a.h) / 2],
      [from, lane],
      [to, lane],
      [to, midY(b) - -dir * (b.h / 2 + 2)],
    ])
  }
  const ay = midY(a) + (sy * a.h) / 2,
    by = midY(b) - sy * (b.h / 2 + 2)
  if (Math.abs(u.row - t.row) === 1) {
    if (Math.abs(from - to) < 2) return `M${from} ${ay}V${by}`
    const lane = (ay + by) / 2 + offset
    return rounded([
      [from, ay],
      [from, lane],
      [to, lane],
      [to, by],
    ])
  }
  // Each intervening row has its own column boundaries.
  const points = [[from, ay]]
  for (let i = u.row + sy; i !== t.row; i += sy) {
    const row = rows[i]
    const tile = row[0] && places.get(row[0])
    const y = tile ? midY(tile) - sy * (tile.h / 2 + dy / 2) + offset * 0.35 : ay + (sy * dy) / 2
    const target = from + ((to - from) * (i - u.row)) / (t.row - u.row)
    const gutters = []
    for (const c of row.slice(1)) {
      const cell = places.get(c)
      if (cell) gutters.push(cell.x - dx / 2)
    }
    const corridor = gutters.length
      ? gutters.reduce((p, q) => (Math.abs(p - target) < Math.abs(q - target) ? p : q))
      : target < midX(r)
        ? r.x + (v === tree ? -9 : 8)
        : r.x + r.w + (v === tree ? 9 : -8)
    points.push([points.at(-1)[0], y], [corridor + offset * 0.35, y])
  }
  const y = by - (sy * dy) / 2 + offset * 0.35
  points.push([points.at(-1)[0], y], [to, y], [to, by])
  return rounded(points)
}
function linkCounts(l) {
  return `<b>${esc(name(l.p.n))} → ${esc(name(l.q.n))}</b> &nbsp;${num(l.f)}<br><b>${esc(name(l.q.n))} → ${esc(name(l.p.n))}</b> &nbsp;${num(l.b)}`
}
function wireMarkup(l, d, i, emph, fade, thin = false) {
  pairs.set(l.key, l)
  const stroke = emph ? 1.85 : thin ? 1.3 : 1.65
  return `<g class="edge line${i}" data-pair="${l.key}" opacity="${fade ? 0.18 : 1}"><path class="wire" d="${d}" stroke="currentColor" stroke-width="${stroke}" fill="none" ${i === 3 ? 'stroke-dasharray="5 4"' : ''} marker-start="url(#port${i})" marker-end="url(#arr${i})"/><path class="hit" d="${d}" fill="none" stroke="transparent" stroke-width="12"/></g>`
}
const defs =
  '<defs>' +
  [0, 1, 2, 3]
    .map(
      (i) =>
        `<marker class="line${i}" id="arr${i}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" orient="auto" markerUnits="userSpaceOnUse"><path fill="currentColor" d="M0 0L10 5 0 10Z"/></marker><marker class="line${i}" id="port${i}" viewBox="0 0 10 10" refX="5" refY="5" markerWidth="9" markerHeight="9" markerUnits="userSpaceOnUse"><circle cx="5" cy="5" r="3.25" fill="var(--surface)" stroke="currentColor" stroke-width="1.6"/></marker>`,
    )
    .join('') +
  '</defs>'
function wires() {
  if (focused) {
    peerWires()
    return
  }
  pairs = new Map()
  let regular = '',
    emphasis = ''
  const active = get(hover)?.v
  for (const o of rects.values()) o.box.classList.remove('linked', 'source')
  if (wiring)
    for (const [v, r, childrenHere] of groups) {
      if (!v.totals.size) continue
      const top = v === tree,
        rows = top ? topRows : v.rows
      const gap = top ? 0 : chrome(v, r).gap
      if (!top && (gap < 16 || r.w < 320 || r.h < 142)) continue
      let picked = active
      while (picked && picked.parent !== v) picked = picked.parent
      const dx = top ? Math.min(98, rows[0][0].bounds.gx * z) : gap
      const dy = top ? Math.min(72, rows[0][0].bounds.gy * zy) : gap
      const places = new Map(childrenHere.map(([c, b]) => [c, { v: c, ...b }]))
      const seen = new Map()
      const relevant = []
      for (let l of choose(v, picked)) {
        if (picked && active !== picked && wiring !== 2) {
          const subset = l.edges.filter(([a, b]) => inside(active.n, a) || inside(active.n, b))
          if (!subset.length) continue
          const f = subset.filter(([a]) => inside(l.p.n, a)).length
          l = {
            ...l,
            f,
            b: subset.length - f,
            edges: subset,
            added: subset.filter((e) => e[2] === 'added').length,
            removed: subset.filter((e) => e[2] === 'removed').length,
          }
        }
        relevant.push(l)
      }
      if (picked && wiring === 1)
        relevant.sort(
          (a, b) => b.added + b.removed - a.added - a.removed || b.edges.length - a.edges.length,
        )
      let count = 0
      for (const l of relevant) {
        let a = places.get(l.p),
          b = places.get(l.q)
        if (!a || !b || !visible(a) || !visible(b)) continue
        if (
          (a.y + a.h < 60 || b.y + b.h < 60 || a.y > viewportH - 60 || b.y > viewportH - 60) &&
          !hover
        )
          continue
        if (picked && wiring === 1 && ++count > 3) break
        if (l.b > l.f) [a, b] = [b, a]
        const highlight = picked && (l.p === picked || l.q === picked)
        const i = l.added ? 2 : l.removed ? 3 : highlight ? 1 : 0
        const lane = Math.max(seen.get(a) || 0, seen.get(b) || 0)
        seen.set(a, lane + 1)
        seen.set(b, lane + 1)
        const maxOffset = Math.min(14, Math.max(0, Math.min(dx || dy, dy || dx) / 2 - 6))
        const offset = [0, 1, -1, 2, -2, 3, -3][lane % 7] * maxOffset * 0.32
        const path = route(v, a, b, rows, dx, dy, offset, r, places)
        const html = wireMarkup(l, path, i, highlight, !!picked && !highlight, !top)
        if (highlight) {
          emphasis += html
          for (const c of [l.p, l.q])
            rects.get(c.n.id)?.box.classList.add(c === picked ? 'source' : 'linked')
        } else regular += html
      }
    }
  lines.innerHTML = defs + regular + emphasis
}
let scale = 1
function locator() {
  mini.hidden = viewportW < 810 || viewportH < 530 || z < 1.35 || focused || !right.hidden
  $('#hint').hidden = viewportW < 750 || z > 1.08 || !mini.hidden
  if (mini.hidden) return
  scale = Math.min(140 / bounds.w, 89 / bounds.h)
  const ctx = mini.getContext('2d')
  ctx.setTransform(2, 0, 0, 2, 0, 0)
  ctx.clearRect(0, 0, 160, 110)
  ctx.translate(80 - (bounds.w * scale) / 2, 55 - (bounds.h * scale) / 2)
  for (const v of board) {
    const o = v.bounds
    ctx.fillStyle = '#8995a364'
    ctx.fillRect(o.x * scale, o.y * scale, o.w * scale, o.h * scale)
  }
  ctx.fillStyle = '#4877d927'
  ctx.strokeStyle = '#4877d9'
  ctx.lineWidth = 1.5
  const view = [
    (-x / z) * scale,
    (-y / zy) * scale,
    Math.max(3, (viewportW / z) * scale),
    Math.max(3, (viewportH / zy) * scale),
  ]
  ctx.fillRect(...view)
  ctx.strokeRect(...view)
}
function moveMini(e) {
  const r = mini.getBoundingClientRect()
  x = viewportW / 2 - ((e.clientX - r.left - r.width / 2) / scale + bounds.w / 2) * z
  y = viewportH / 2 - ((e.clientY - r.top - r.height / 2) / scale + bounds.h / 2) * zy
  frame()
}
mini.onpointerdown = (e) => {
  stop()
  mini.setPointerCapture(e.pointerId)
  moveMini(e)
}
mini.onpointermove = (e) => {
  if (mini.hasPointerCapture(e.pointerId)) moveMini(e)
}
// Separate neighborhood diagram, with both incoming and outgoing uses.
function neighborhood(n, incoming, outgoing) {
  stop()
  clearHover()
  canvas.classList.remove('fitted')
  focused = n.id
  wiring = wiring || 1
  cache.clear()
  cards.replaceChildren()
  shell()
  const buckets = [partition(incoming, n, true), partition(outgoing, n, false)]
  const sets = buckets.map((items) => items.slice(0, 5))
  const cw = 316,
    gap = 88
  const items = []
  function item(node, col, count, side) {
    const box = document.createElement('button')
    box.className =
      'peer node ' + (node === n ? 'selected ' : '') + tag(node) + (node.planned ? ' planned' : '')
    box.dataset.go = node.id
    const sub =
      node.kind === 'file'
        ? shortDir(node.parent)
        : ['class', 'function'].includes(node.kind)
          ? name(file(node))
          : info(node)
    box.innerHTML =
      div(
        icon(glyph(node), 19) + div(div(esc(name(node)), 'title') + div(esc(sub), 'sub'), 'titles'),
        'head',
      ) + div(status(node) + (count ? plural(count, 'link') : ''), 'stats')
    const x = col * (cw + gap)
    box.style.width = cw + 'px'
    box.style.left = x + 'px'
    cards.append(box)
    const o = { n: node, x, w: cw, h: box.offsetHeight, box, side }
    items.push(o)
    return o
  }
  const mid = item(n, +!!sets[0].length, 0, -1)
  const columns = sets.map((set, i) =>
    set.map((g) => item(g.n, i ? 1 + !!sets[0].length : 0, g.links.length, i)),
  )
  const heights = columns.map((col) => sum(col.map((o) => o.h + 16)) - 16)
  const height = Math.max(mid.h, ...heights)
  const links = []
  mid.y = 36 + (height - mid.h) / 2
  columns.forEach((col, i) => {
    if (!col.length) return
    let y = 36 + (height - heights[i]) / 2
    const label = document.createElement('div')
    label.className = 'sideTitle'
    label.style.left = col[0].x + 'px'
    label.style.top = y - 28 + 'px'
    label.textContent =
      (i ? 'Uses' : 'Used by') +
      (buckets[i].length > col.length ? ' (' + col.length + ' of ' + buckets[i].length + ')' : '')
    cards.append(label)
    col.forEach((o, j) => {
      o.y = y
      y += o.h + 16
      const edges = sets[i][j].links
      const link = {
        p: i ? mid : o,
        q: i ? o : mid,
        f: edges.length,
        b: 0,
        edges,
        key: 't' + i + j,
      }
      for (const key of ['added', 'removed']) link[key] = edges.filter((e) => e[2] === key).length
      links.push(link)
    })
  })
  for (const o of items) o.box.style.top = o.y + 'px'
  neighbours = { links, w: Math.max(...items.map((o) => o.x + o.w)), h: height + 36 }
  fitPeers()
}
function fitPeers() {
  const w = canvas.clientWidth,
    h = canvas.clientHeight
  z = clamp(0.55, 1.28, Math.min((w - 60) / neighbours.w, (h - 146) / neighbours.h))
  x = (w - neighbours.w * z) / 2
  y = (h - neighbours.h * z) / 2
  peerFrame()
}
function peerFrame() {
  world.style.transform = `translate(${x}px,${y}px) scale(${z})`
  $('#percent').textContent = Math.round(z * 100) + '%'
  mini.hidden = true
  $('#hint').hidden = true
  peerWires()
}
function peerWires() {
  pairs = new Map()
  let path = defs
  if (wiring)
    for (const l of neighbours.links) {
      const a = l.p,
        b = l.q,
        m = (a.x + a.w + b.x) / 2
      const d = `M${a.x + a.w} ${midY(a)}C${m} ${midY(a)} ${m} ${midY(b)} ${b.x - 2} ${midY(b)}`
      path += wireMarkup(
        l,
        d,
        l.added ? 2 : l.removed ? 3 : 0,
        hover && [a, b].some((o) => o.n.id === hover),
        false,
      )
    }
  lines.innerHTML = path
}
