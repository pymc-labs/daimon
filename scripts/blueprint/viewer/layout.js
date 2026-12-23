const clamp = (lo, hi, v) => Math.max(lo, Math.min(hi, v))
const sum = (a) => a.reduce((p, q) => p + q, 0)
const measure = document.createElement('canvas').getContext('2d')
const textWidths = new Map()
function widthOf(text, size = 13, weight = 500) {
  const k = weight + '/' + size + '/' + text
  if (!textWidths.has(k)) {
    measure.font =
      weight + ' ' + size + 'px -apple-system,BlinkMacSystemFont,"Segoe UI",Arial,sans-serif'
    textWidths.set(k, Math.ceil(measure.measureText(text).width))
  }
  return textWidths.get(k)
}
function rowsOf(list, count) {
  const rows = []
  for (let i = 0; i < count; i++)
    rows.push(
      list.slice(
        Math.round((list.length * i) / count),
        Math.round((list.length * (i + 1)) / count),
      ),
    )
  return rows
}
// Keep chip positions stable as their contents appear. Balance long labels across rows.
function chipRows(list) {
  if (list.length <= 2) return list.map((c) => [c])
  const count = Math.ceil(list.length / Math.max(2, Math.round(Math.sqrt(list.length * 0.85))))
  const rows = Array.from({ length: count }, () => [])
  const sorted = [...list].sort((a, b) => b.weight - a.weight)
  const single = count * 2 === list.length + 1,
    limit = Math.ceil(list.length / count)
  // If one card gets its own row, give the space to the largest.
  if (single) rows[0].push(sorted.shift())
  for (const v of sorted.sort((a, b) => b.min - a.min)) {
    const weights = rows.map((row, i) =>
      (!i && single) || row.length >= limit ? Infinity : sum(row.map((c) => c.min + 6)),
    )
    rows[weights.indexOf(Math.min(...weights))].push(v)
  }
  return rows
    .map((row) => row.sort((a, b) => list.indexOf(a) - list.indexOf(b)))
    .sort((a, b) => list.indexOf(a[0]) - list.indexOf(b[0]))
}
const positions = new Map()
let tree, lookupTree, planKey, topRows, board, homePos, animation, groups, neighbours
function buildTree() {
  cache.clear()
  cards.replaceChildren()
  for (const n of model.values()) n.v = null
  lookupTree = model
  function create(node, parent) {
    const v = {
      n: node,
      parent,
      depth: parent ? parent.depth + 1 : 0,
      totals: new Map(),
      title: name(node),
    }
    node.v = v
    // Collapse pass-through folders on the canvas only. Paths remain searchable.
    let list = kids(node)
    while (node.kind === 'folder' && list.length === 1 && list[0].kind === 'folder') {
      node = list[0]
      v.n = node
      node.v = v
      v.title += '/' + name(node)
      list = kids(node)
    }
    v.min = widthOf(v.title, 13) + 40 + (node.status ? 16 : 0)
    v.kids = list.map((c) => create(c, v))
    return v
  }
  tree = create(get(root), null)
  // Every use is counted once at the nearest enclosing group with two different children.
  for (const e of edges) {
    let a = e[0].v,
      b = e[1].v
    if (!a || !b || a === b) continue
    while (a.depth > b.depth) a = a.parent
    while (b.depth > a.depth) b = b.parent
    if (a === b) continue
    while (a.parent !== b.parent) {
      a = a.parent
      b = b.parent
    }
    const [p, q] = a.n.start < b.n.start ? [a, b] : [b, a],
      key = p.n.start + '-' + q.n.start
    let l = p.parent.totals.get(key)
    if (!l)
      p.parent.totals.set(key, (l = { key, p, q, f: 0, b: 0, edges: [], added: 0, removed: 0 }))
    l.edges.push(e)
    l[p === a ? 'f' : 'b']++
    if (e[2]) l[e[2]]++
  }
}
// Optimize adjacency by summed dependencies, never by a list of known area names.
function arrangeTop(list, cols) {
  const order = [...list]
  if (order.length < 4 || order.length > 20 || only || mode !== 'concept') return order
  const key = cols + ':' + order.map((v) => v.n.id).join('|')
  if (positions.has(key)) return positions.get(key).map((id) => get(id).v)
  const pos = (i) => [i % cols, Math.floor(i / cols)]
  const links = [...tree.totals.values()]
  function cost() {
    let s = 0
    for (const l of links) {
      const [a, b] = pos(order.indexOf(l.p)),
        [c, d] = pos(order.indexOf(l.q))
      const steps = Math.abs(a - c) + Math.abs(b - d)
      s += (steps + Number(steps > 1) * 0.4) * l.edges.length ** 1.7
    }
    return s
  }
  const swap = (i, j) => {
    ;[order[i], order[j]] = [order[j], order[i]]
  }
  for (let round = 0; round < 12; round++) {
    let best = cost(),
      change
    for (let i = 1; i < list.length; i++)
      for (let j = 0; j < i; j++) {
        swap(i, j)
        const t = cost()
        swap(i, j)
        if (t < best - 0.1) {
          change = [i, j]
          best = t
        }
      }
    if (!change) break
    swap(...change)
  }
  positions.set(
    key,
    order.map((c) => c.n.id),
  )
  return order
}
// Compress extremes across siblings. Small cards still have to fit a label.
function weigh(items) {
  const mean = sum(items.map((v) => v.n.loc)) / items.length || 1
  const base = items[0].depth > 1 ? 0.55 : mode === 'folder' ? 0.71 : 0.32
  for (const v of items) v.weight = base + (v.n.loc / mean) ** 0.72
}
function divide(space, weights, minimums) {
  const floor = sum(minimums)
  if (floor >= space) return minimums.map((m) => (m * space) / floor)
  const sizes = [],
    n = weights.length
  let free = space,
    total = sum(weights)
  for (let i = 0; i < n; i++) {
    if (sizes[i] !== undefined || free * weights[i] >= minimums[i] * total) continue
    sizes[i] = minimums[i]
    free -= sizes[i]
    total -= weights[i]
    i = -1
  }
  return weights.map((w, i) => sizes[i] ?? (free * w) / total)
}
function slots(v) {
  if (v.rows) return v.rows
  const m = v.kids.length
  if (!m) return []
  weigh(v.kids)
  const cols =
    mode === 'folder' && v.depth === 1 && m < 10 ? 1 : clamp(1, m, Math.round(Math.sqrt(m * 0.69)))
  const rows = v.n.kind === 'area' ? chipRows(v.kids) : rowsOf(v.kids, Math.ceil(m / cols))
  rows.forEach((row, i) => {
    row.weight = sum(row.map((c) => c.weight))
    row.forEach((c, j) => {
      c.row = i
      c.col = j
    })
  })
  return (v.rows = rows)
}
function graph() {
  stop()
  clearHover()
  const w = canvas.clientWidth,
    h = canvas.clientHeight
  const key = [mode, ref, only, w, h].join('/')
  if (lookupTree !== model || tree.filter !== only) {
    buildTree()
    tree.filter = only
    planKey = ''
  }
  if (key === planKey && board) return
  planKey = key
  const n = tree.kids.length
  const portrait = w < 690
  const cols = Math.min(
    n,
    portrait ? 1 : n === 3 ? 3 : w < 810 && n > 4 ? 2 : Math.max(1, Math.ceil(Math.sqrt(n * 0.97))),
  )
  weigh(tree.kids)
  const list = arrangeTop(tree.kids, cols)
  topRows = rowsOf(list, Math.ceil(n / cols))
  const maxW = w - 2 * clamp(21, 54, w * 0.03),
    maxH = h - (h < 680 ? 122 : 142)
  const compact = portrait || w < 950 || maxH / topRows.length < 132
  const gx = clamp(34, 94, w * 0.05),
    gy = clamp(12, 64, maxH / (topRows.length * (h < 680 ? 5.6 : 4.55)))
  const minHeights = topRows.map((row) =>
    Math.max(
      ...row.map((v) => {
        const m = slots(v).length
        if (v.n.kind !== 'area' || compact) return 40
        return 52 + 27 * m
      }),
    ),
  )
  const avail = maxH - gy * (topRows.length - 1)
  const heights = divide(
    avail,
    topRows.map((row) => sum(row.map((v) => v.weight))),
    minHeights,
  )
  bounds = { w: maxW, h: maxH }
  const padTop = h < 680 ? 61 : 71
  homePos = { x: (w - maxW) / 2, y: padTop, z: 1, zy: 1 }
  board = []
  let yy = 0
  topRows.forEach((row, i) => {
    const rh = heights[i]
    const span = maxW - (row.length - 1) * gx
    const widths = divide(
      span,
      row.map((v) => v.weight),
      row.map((v) => Math.min(v.n.kind === 'area' ? 215 : 204, (span / row.length) * 0.83)),
    )
    let xx = 0
    row.forEach((v, j) => {
      v.row = i
      v.col = j
      v.bounds = { x: xx, y: yy, w: widths[j], h: rh, gx, gy }
      xx += widths[j] + gx
      board.push(v)
    })
    yy += rh + gy
  })
}
const isArea = (v) => v.n.kind === 'area'
function chrome(v, r) {
  const primary = isArea(v) || v.depth === 1,
    small = r.h < 180 || r.w < 340
  const pad = clamp(8, primary ? 19 : 15, Math.min(r.w * 0.04, r.h * 0.077))
  const rows = slots(v)
  const head = primary
    ? clamp(
        r.h >= 140 ? 48 : 41,
        70,
        Math.min(r.h * 0.35, r.w * 0.26, r.h - pad - 26 * rows.length + 5),
      )
    : clamp(34, 60, r.h * 0.3)
  const height = (r.h - head - pad) / rows.length
  const gap = clamp(5, 38, (height - 26) * 0.34)
  return { pad, head, gap, rows, small }
}
function children(v, r, measureOnly = false) {
  if (!v.kids.length || (!measureOnly && (r.w < 116 || r.h < 68))) return []
  const { pad, head, gap, rows } = chrome(v, r)
  const height = r.h - head - pad - gap * (rows.length - 1)
  const area = isArea(v)
  if (!measureOnly && height < (area ? 20 : 23) * rows.length) return []
  const rects = [],
    floors = []
  for (const row of rows) {
    const width = r.w - pad * 2 - gap * (row.length - 1)
    const widths = divide(
      width,
      row.map((c) => c.weight),
      row.map((c) => {
        const label = c.min - 40 - (c.n.status ? 16 : 0)
        return area
          ? Math.max(65, Math.min(label, 102) + (c.n.status ? 31 : 19))
          : clamp(96, 180, c.min)
      }),
    )
    let need = area ? 20 : 23
    for (let j = 0; j < row.length; j++) {
      const c = row[j],
        w = widths[j],
        label = c.min - 40 - (c.n.status ? 16 : 0)
      const available = w - (c.n.status ? 28 : 14)
      const lines = Math.max(1, Math.ceil((label * 0.95) / Math.max(1, available)))
      if (!measureOnly && (w < (area ? 56 : 96) || (!area && lines > 2))) return []
      need = Math.max(need, 15 * lines + 5, !area && label > available - 2 ? 37 : 0)
    }
    floors.push(need)
    rects.push(widths)
  }
  if (!measureOnly && sum(floors) > height) return []
  const heights = divide(
    height,
    rows.map((row) => row.weight),
    floors,
  )
  const arr = []
  let yy = r.y + head
  rows.forEach((row, i) => {
    let xx = r.x + pad
    row.forEach((c, j) => {
      const w = rects[i][j]
      arr.push([c, { x: xx, y: yy, w, h: heights[i] }])
      xx += w + gap
    })
    yy += heights[i] + gap
  })
  return arr
}
function upperRect(v, s, dx = 0, dy = 0, sy = s) {
  const a = v.bounds
  return {
    x: dx + a.x * s - v.col * Math.max(0, a.gx * s - 98),
    y: dy + a.y * sy - v.row * Math.max(0, a.gy * sy - 72),
    w: a.w * s,
    h: a.h * sy,
  }
}
function projected(v, s, sy = s, measureOnly = false) {
  if (v.depth === 1) return upperRect(v, s, 0, 0, sy)
  const r = projected(v.parent, s, sy, measureOnly)
  return r && children(v.parent, r, measureOnly).find(([c]) => c === v)?.[1]
}
function visible(r) {
  return r.x + r.w > -3 && r.y + r.h > -3 && r.x < viewportW + 3 && r.y < viewportH + 3
}
// Click-to-fit stretches the surrounding map with the selection. No page swap.
function target(v) {
  const w = canvas.clientWidth,
    h = canvas.clientHeight
  if (v === tree) return homePos
  let mw = w - 66,
    mh = h - 158
  if (!v.kids.length) {
    mw = Math.min(585, w * 0.72)
    mh = Math.min(230, h * 0.42)
  }
  let s = 1,
    sy = 1
  // Ancestors all have bounded header and padding. Solve child width and height
  // independently, iterating to account for the screen-sized gutters.
  for (let pass = 0; pass < 4; pass++) {
    for (const axis of ['h', 'w']) {
      const vertical = axis === 'h'
      let lo = 0.25,
        hi = 1
      const smaller = (k) =>
        projected(v, vertical ? s : k, vertical ? k : sy, true)[axis] < (vertical ? mh : mw)
      while (hi < 1e8 && smaller(hi)) hi *= 2
      for (let i = 0; i < 22; i++) {
        const mid = (lo + hi) / 2
        if (smaller(mid)) lo = mid
        else hi = mid
      }
      if (vertical) sy = hi
      else s = hi
    }
  }
  for (let i = 0; i < 10 && !projected(v, s, sy); i++) {
    s *= 1.25
    sy *= 1.25
  }
  const r = projected(v, s, sy, true)
  return { x: w / 2 - r.x - r.w / 2, y: h / 2 - r.y - r.h / 2, z: s, zy: sy }
}
function stop() {
  cancelAnimationFrame(animation)
  animation = 0
}
function glide(dest) {
  stop()
  clearHover()
  lastDive = performance.now()
  const start = { x, y, z, zy },
    t = performance.now(),
    duration = matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 330
  function step(now) {
    const u = duration ? Math.min(1, Math.max(0, (now - t) / duration)) : 1
    const f = u * u * (3 - 2 * u)
    z = start.z * (dest.z / start.z) ** f
    const k = Math.abs(dest.z - start.z) < 0.00001 ? f : (z - start.z) / (dest.z - start.z)
    zy = start.zy * (dest.zy / start.zy) ** f
    const ky = Math.abs(dest.zy - start.zy) < 0.00001 ? f : (zy - start.zy) / (dest.zy - start.zy)
    x = start.x + (dest.x - start.x) * k
    y = start.y + (dest.y - start.y) * ky
    if (u < 1) animation = requestAnimationFrame(step)
    else {
      animation = 0
      lastDive = now
    }
    frame()
  }
  step(t)
}
function centerOn(id) {
  const v = get(id)?.v
  glide(v ? target(v) : homePos)
}
function fit(animate = false) {
  if (focused) {
    fitPeers()
    return
  }
  if (animate) {
    glide(homePos)
    return
  }
  stop()
  ;({ x, y, z, zy } = homePos)
  frame()
}
function resizeMap() {
  if (focused) {
    fitPeers()
    return
  }
  const prior = chosen || scope
  graph()
  if (prior && prior !== root && get(prior)?.v) centerOn(prior)
  else fit()
}
function zoom(f, px = canvas.clientWidth / 2, py = canvas.clientHeight / 2) {
  stop()
  clearHover()
  lastDive = performance.now()
  let next = clamp(0.1, 1e7, z * f)
  if (focused) {
    const a = clamp(0.1, 2.25, next)
    x = px - ((px - x) * a) / z
    y = py - ((py - y) * a) / z
    z = a
    frame()
    return
  }
  const list = [...rects.values()].reverse()
  let current = list.find((o) => px >= o.x && px < o.x + o.w && py >= o.y && py < o.y + o.h)
  if (f > 1 && (!current || current.open)) {
    let near = Infinity
    for (const o of list) {
      if (o.open) continue
      const dist = Math.hypot(clamp(o.x, o.x + o.w, px) - px, clamp(o.y, o.y + o.h, py) - py)
      if (dist < near) {
        current = o
        near = dist
      }
    }
    if (current) {
      px = clamp(current.x + current.w * 0.22, current.x + current.w * 0.78, px)
      py = clamp(current.y + current.h * 0.22, current.y + current.h * 0.78, py)
    }
  }
  let newY = zy * f
  if (f > 1 && current) {
    const shape = clamp(-0.82, 0.82, Math.log2(current.w / current.h / 2.6) * 0.53)
    next = z * f ** (1 - shape)
    newY = zy * f ** (1 + shape)
    if (!current.v.kids.length) {
      if (current.w > viewportW * 0.61) next = z
      if (current.h > viewportH * 0.38) newY = zy
      if (next === z && newY === zy) return
    }
  } else if (f < 1) {
    const size = Math.sqrt(z * zy)
    if (size * f <= 1) {
      fit()
      return
    }
    const t = Math.log(size * f) / Math.log(size)
    next = z ** t
    newY = zy ** t
  }
  const pos = current && projected(current.v, next, newY, true)
  if (pos) {
    x = px - pos.x - ((px - current.x) * pos.w) / current.w
    y = py - pos.y - ((py - current.y) * pos.h) / current.h
    if (f > 1) {
      const dx = clamp(0, 0.35, Math.log(f) * 0.65)
      x += (viewportW / 2 - pos.x - pos.w / 2 - x) * dx * clamp(0, 1, 1.6 - pos.w / viewportW)
      y += (viewportH / 2 - pos.y - pos.h / 2 - y) * dx * clamp(0, 1, 1.6 - pos.h / viewportH)
    }
  } else {
    x = px - ((px - x) * next) / z
    y = py - ((py - y) * newY) / zy
  }
  z = next
  zy = newY
  const k = clamp(0, 1, 1 - (Math.sqrt(z * zy) - 1) * 2.5)
  if (f < 1) {
    x += (homePos.x - x) * k
    y += (homePos.y - y) * k
  }
  frame()
}
