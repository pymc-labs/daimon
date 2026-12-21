import {
  useCallback,
  useId,
  useLayoutEffect,
  useRef,
  useState,
} from "react"
import { flushSync } from "react-dom"
import { useLocation, useNavigate } from "react-router"

import { Button } from "@/components/ui/button"
import { absolute } from "@/lib/format"

type KeyRow = {
  id: string
  created_at: string
  expires_at: string
}

type IssuedKey = KeyRow & { token: string }

type Props = {
  personId: string
  workspaceId: string
  canCreate: boolean
}

type Phase =
  | "loading"
  | "ready"
  | "failed"
  | "signedOut"
  | "denied"
  | "creating"
  | "confirm"
  | "revoking"
  | "reveal"
  | "hidden"

type Notes = {
  refusal?: string
  uncertain?: string
  denied?: string
  receipt?: string
  risks: string[]
}

type Model = {
  phase: Phase
  rows: KeyRow[]
  notes: Notes
  selected?: string
  shown?: KeyRow
  focus?: string
}

const ROOT = "/api/profile/personal-keys"
const UNCERTAIN = "Check your keys before creating another one."
const REVOKE_UNKNOWN = "Your key may still be active. Check your keys."
const OPERATIONAL =
  "Daimon can’t check your access right now. Try again later."
const CONFIG =
  "The company-data connection isn’t ready. Try again later."
const SIGN_IN = "Sign in to continue."
const LIMIT = 30_000
const MAX_TIMER = 2_147_000_000

const UUID =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/

const UTC =
  /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)$/

function object(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

function timestamp(value: unknown): value is string {
  if (
    typeof value !== "string" ||
    !UTC.test(value) ||
    !Number.isFinite(Date.parse(value))
  ) return false
  return new Date(value).toISOString().slice(0, 19) === value.slice(0, 19)
}

function row(value: unknown, issued = false): KeyRow | null {
  if (!object(value)) return null
  const fields = issued
    ? ["created_at", "expires_at", "id", "token"]
    : ["created_at", "expires_at", "id"]

  if (
    Object.keys(value).sort().join(",") !== fields.join(",") ||
    typeof value.id !== "string" ||
    !UUID.test(value.id) ||
    !timestamp(value.created_at) ||
    !timestamp(value.expires_at) ||
    Date.parse(value.expires_at) <= Date.parse(value.created_at)
  ) return null

  return {
    id: value.id,
    created_at: value.created_at,
    expires_at: value.expires_at,
  }
}

function inventory(value: unknown): KeyRow[] | null {
  if (!Array.isArray(value)) return null
  const result: KeyRow[] = []
  const seen = new Set<string>()

  for (const item of value as unknown[]) {
    const key = row(item)
    if (!key || seen.has(key.id)) return null
    seen.add(key.id)
    if (Date.parse(key.expires_at) > Date.now()) result.push(key)
  }
  return result
}

function validIssue(value: unknown): value is IssuedKey {
  const key = row(value, true)
  return (
    key !== null &&
    object(value) &&
    typeof value.token === "string" &&
    value.token.length > 0 &&
    !/\s/.test(value.token) &&
    Date.parse(key.expires_at) > Date.now() &&
    Date.parse(key.expires_at) - Date.parse(key.created_at) === 30 * 86_400_000
  )
}

function detail(value: unknown) {
  return object(value) && typeof value.detail === "string" ? value.detail : ""
}

const SUSPENDED = "This account is suspended."
const LEFT = "You're no longer in this workspace."
const ACCESS = "You don’t have access to company data in this workspace."
const LINK = "Sign in with your workspace account."
const GONE = "This key is no longer active."
const REVOKED = "Company-data key revoked."

type Method = "GET" | "POST" | "DELETE"

function denial(method: Method, status: number, value: unknown) {
  if (status !== 403) return undefined
  const text = detail(value)
  if (text === SUSPENDED) return SUSPENDED
  if (text === LEFT) return LEFT
  return method === "POST" && text.trim() !== "" ? undefined : ACCESS
}

function refusal(status: number, value: unknown) {
  const text = detail(value)
  if (status === 403) {
    if (
      text ===
      "Daimon can’t match this key to your workspace account. Sign in with your workspace account."
    ) return LINK
    return ACCESS
  }
  if (status === 503 && text === CONFIG) return CONFIG
  if (status >= 400 && status < 500 && status !== 408) {
    return "Your key couldn’t be created. Try again later."
  }
  return undefined
}

function needsBody(method: Method, status: number): boolean {
  if (status === 403) return true
  switch (method) {
    case "GET":
      return status === 200
    case "POST":
      return status === 201 || status === 503
    case "DELETE":
      return status === 200 || status === 404
  }
}

function discardToken(value: unknown) {
  if (object(value)) delete value.token
}

async function request(
  method: Method,
  signal: AbortSignal,
  id: string | undefined,
  receive: (status: number, value: unknown) => void,
  receivedHeaders: (status: number) => void,
) {
  const path = id === undefined ? ROOT : `${ROOT}/${id}`
  let response: Response
  try {
    response = await fetch(path, {
      method,
      signal,
      credentials: "include",
      cache: "no-store",
      redirect: "error",
      headers: { "X-Daimon-Web": "1" },
    })
  } catch {
    receive(0, null)
    return
  }

  receivedHeaders(response.status)
  if (!needsBody(method, response.status)) {
    receive(response.status, null)
    void response.body?.cancel().catch(() => {})
    return
  }

  let value: unknown
  try {
    value = await response.json()
  } catch {
    value = null
  }

  try {
    receive(response.status, value)
  } finally {
    if (Array.isArray(value)) {
      for (const item of value as unknown[]) discardToken(item)
    } else {
      discardToken(value)
    }
  }
}

function initial(): Model {
  return { phase: "loading", rows: [], notes: { risks: [] } }
}

function interrupted(model: Model): Notes {
  const notes = model.notes
  if (model.phase === "creating") {
    return { ...notes, uncertain: UNCERTAIN }
  }
  if (model.phase === "revoking" && model.selected) {
    return {
      ...notes,
      risks: [...new Set([...notes.risks, model.selected])],
    }
  }
  return notes
}

function clearField(node: HTMLTextAreaElement | null) {
  if (!node) return
  node.value = ""
  node.defaultValue = ""
  node.removeAttribute("value")
}

function createSession(render: (next: Model) => void) {
  let current = initial()
  let field: HTMLTextAreaElement | null = null
  let active: AbortController | null = null
  let deadline: number | undefined
  let expiry: number | undefined
  let live = false
  let eligible = false
  let pageHidden = false

  function attach(node: HTMLTextAreaElement | null) {
    if (field !== node) clearField(field)
    field = node
  }

  function clearExpiry() {
    if (expiry !== undefined) window.clearTimeout(expiry)
    expiry = undefined
  }

  function invalidate() {
    clearField(field)
    clearExpiry()
    if (deadline !== undefined) window.clearTimeout(deadline)
    deadline = undefined
    const old = active
    active = null
    old?.abort()
  }

  function withActiveRows(next: Model): Model {
    if (next.phase !== "ready" && next.phase !== "confirm") return next

    const now = Date.now()
    const rows = next.rows.filter((key) => Date.parse(key.expires_at) > now)
    if (rows.length === next.rows.length) return next

    const selectedExpired = next.selected !== undefined &&
      !rows.some((key) => key.id === next.selected)

    if (selectedExpired) {
      return {
        phase: "ready",
        rows,
        notes: { ...next.notes, receipt: GONE },
        focus: "heading",
      }
    }

    return { ...next, rows }
  }

  function publish(update: Model) {
    const next = withActiveRows(update)
    clearExpiry()
    if (current.phase === "reveal" || next.phase !== "reveal") {
      clearField(field)
    }
    current = next
    render(next)
    if (
      live &&
      (next.phase === "ready" ||
        next.phase === "confirm" ||
        next.phase === "reveal")
    ) schedule(next)
  }

  function schedule(owner: Model) {
    const keys = owner.shown ? [owner.shown] : owner.rows
    if (!keys.length) return
    const next = keys.reduce(
      (minimum, key) => Math.min(minimum, Date.parse(key.expires_at)),
      Infinity,
    )

    function expire() {
      if (!live || current !== owner) return
      const now = Date.now()
      if (next > now) {
        expiry = window.setTimeout(expire, Math.min(MAX_TIMER, next - now))
        return
      }

      if (owner.phase === "reveal") {
        clearField(field)
        read({ ...owner.notes, receipt: GONE }, false, "heading")
        return
      }

      publish({ ...owner, focus: undefined })
    }

    expire()
  }

  function read(notes: Notes, explicit = false, focus?: string) {
    if (!live || active) return
    start("GET", { phase: "loading", rows: [], notes, focus }, explicit)
  }

  function recover(before: Model) {
    const notes = interrupted(before)
    read(notes, false, "heading")
  }

  function expose(value: IssuedKey, key: KeyRow, notes: Notes) {
    const next: Model = {
      phase: "reveal",
      rows: [],
      notes,
      shown: key,
    }

    // Commit the empty uncontrolled field, including Strict Mode replay,
    // before putting the bearer into its sole display holder.
    flushSync(() => publish(next))

    if (!live || current !== next) return
    if (!field?.isConnected || Date.parse(key.expires_at) <= Date.now()) {
      clearField(field)
      read({ ...notes, uncertain: UNCERTAIN }, false, "heading")
      return
    }
    field.value = value.token
  }

  function finish(
    method: Method,
    before: Model,
    status: number,
    value: unknown,
    explicit: boolean,
  ) {
    const notes = before.notes
    if (status === 401) {
      publish({ ...initial(), phase: "signedOut", focus: "heading" })
      return
    }

    const denied = denial(method, status, value)
    if (denied) {
      publish({
        phase: "denied",
        rows: [],
        notes: { ...notes, denied },
        focus: "heading",
      })
      return
    }

    if (method === "GET") {
      const rows = status === 200 ? inventory(value) : null
      if (!rows) {
        publish({
          phase: "failed",
          rows: [],
          notes,
          focus: "heading",
        })
        return
      }

      const risks = explicit
        ? []
        : notes.risks.filter((id) => rows.some((key) => key.id === id))

      publish({
        phase: "ready",
        rows,
        notes: {
          ...notes,
          denied: undefined,
          refusal: explicit ? undefined : notes.refusal,
          risks,
        },
        focus: before.focus,
      })
      return
    }

    if (method === "POST") {
      if (status === 201 && validIssue(value)) {
        const key = row(value, true)
        if (key && !before.rows.some((item) => item.id === key.id)) {
          expose(value, key, notes)
          return
        }
      }

      const reason = refusal(status, value)
      if (reason) {
        publish({
          phase: "ready",
          rows: before.rows,
          notes: { ...notes, refusal: reason },
          focus: "heading",
        })
        return
      }

      const uncertain = status === 503 && detail(value) === OPERATIONAL
        ? `${OPERATIONAL} ${UNCERTAIN}`
        : UNCERTAIN
      read({ ...notes, uncertain }, false, "heading")
      return
    }

    const ok =
      status === 200 &&
      object(value) &&
      Object.keys(value).length === 1 &&
      value.ok === true
    const gone = status === 404 && detail(value) === "That isn't here any more."

    if (ok || gone) {
      read({
        ...notes,
        risks: notes.risks.filter((id) => id !== before.selected),
        receipt: ok ? REVOKED : GONE,
      }, false, "heading")
    } else {
      recover(before)
    }
  }

  function start(method: Method, before: Model, explicit = false) {
    if (!live || active) return
    const controller = new AbortController()
    active = controller
    publish(before)

    function owns() {
      return live && active === controller
    }

    let receivedStatus = 0

    deadline = window.setTimeout(() => {
      if (!owns()) return
      invalidate()
      finish(method, before, receivedStatus, null, explicit)
    }, LIMIT)

    function receive(status: number, value: unknown) {
      if (!owns()) return
      if (deadline !== undefined) window.clearTimeout(deadline)
      deadline = undefined
      active = null
      finish(method, before, status, value, explicit)
    }

    void request(method, controller.signal, before.selected, receive, (status) => {
      if (owns()) receivedStatus = status
    })
  }

  function create(owner: Model) {
    if (
      !live ||
      active ||
      current !== owner ||
      !eligible ||
      owner.phase !== "ready" ||
      owner.notes.refusal ||
      owner.notes.denied
    ) return

    start("POST", {
      phase: "creating",
      rows: owner.rows,
      notes: { risks: owner.notes.risks },
    })
  }

  function retry(owner: Model) {
    if (
      !live ||
      active ||
      current !== owner ||
      !["ready", "failed", "denied"].includes(owner.phase)
    ) return
    read(owner.notes, true, "heading")
  }

  function ask(owner: Model, id: string) {
    if (
      !live ||
      active ||
      current !== owner ||
      owner.phase !== "ready" ||
      !owner.rows.some(
        (key) => key.id === id && Date.parse(key.expires_at) > Date.now(),
      )
    ) return

    publish({ ...owner, phase: "confirm", selected: id, focus: "cancel" })
  }

  function cancel(owner: Model) {
    if (
      !live ||
      current !== owner ||
      owner.phase !== "confirm" ||
      !owner.selected
    ) return

    publish({
      phase: "ready",
      rows: owner.rows,
      notes: owner.notes,
      focus: owner.selected,
    })
  }

  function revoke(owner: Model, id: string) {
    if (
      !live ||
      active ||
      current !== owner ||
      owner.phase !== "confirm" ||
      owner.selected !== id ||
      !owner.rows.some(
        (key) => key.id === id && Date.parse(key.expires_at) > Date.now(),
      )
    ) return

    start("DELETE", {
      phase: "revoking",
      rows: owner.rows,
      selected: id,
      notes: { ...owner.notes, receipt: undefined },
    })
  }

  function dismiss(owner: Model) {
    if (!live || current !== owner || owner.phase !== "reveal") return
    clearField(field)
    read(owner.notes, false, "create")
  }

  function showing(owner: Model) {
    return (
      live &&
      current === owner &&
      owner.phase === "reveal" &&
      owner.shown !== undefined &&
      Date.parse(owner.shown.expires_at) > Date.now() &&
      field !== null &&
      field.isConnected
    )
  }

  function copy(owner: Model) {
    if (!showing(owner) || !field || !field.value) return undefined
    return navigator.clipboard.writeText(field.value)
  }

  function select(owner: Model) {
    if (!showing(owner)) return
    field?.focus()
    field?.select()
  }

  function suspend() {
    if (!live) return
    live = false
    const notes = interrupted(current)
    invalidate()
    const hidden: Model = { phase: "hidden", rows: [], notes }
    current = hidden
    flushSync(() => render(hidden))
  }

  function resume() {
    if (live || pageHidden || document.visibilityState === "hidden") return
    live = true
    read(current.notes)
  }

  function hide() {
    pageHidden = true
    suspend()
  }

  function show() {
    pageHidden = false
    resume()
  }

  function visibility() {
    if (document.visibilityState === "hidden") suspend()
    else resume()
  }

  function mount(canCreate: boolean) {
    eligible = canCreate
    window.addEventListener("pagehide", hide)
    window.addEventListener("pageshow", show)
    document.addEventListener("visibilitychange", visibility)
    resume()

    return () => {
      window.removeEventListener("pagehide", hide)
      window.removeEventListener("pageshow", show)
      document.removeEventListener("visibilitychange", visibility)
      live = false
      const notes = interrupted(current)
      invalidate()
      current = { ...initial(), notes }
    }
  }

  return {
    attach,
    mount,
    create,
    retry,
    ask,
    cancel,
    revoke,
    dismiss,
    showing,
    copy,
    select,
  }
}

type Session = ReturnType<typeof createSession>

function Reveal({
  model,
  session,
}: {
  model: Model
  session: Session
}) {
  const heading = useRef<HTMLHeadingElement>(null)
  const done = useRef<HTMLButtonElement>(null)
  const copying = useRef(false)
  const id = useId()
  const attachField = useCallback((node: HTMLTextAreaElement | null) => {
    session.attach(node)
  }, [session])
  const [feedback, setFeedback] = useState<
    "idle" | "copying" | "copied" | "manual"
  >("idle")

  useLayoutEffect(() => {
    heading.current?.focus()
  }, [])

  useLayoutEffect(() => {
    if (feedback === "copying" || feedback === "copied") done.current?.focus()
    if (feedback === "manual") session.select(model)
  }, [feedback, model, session])

  function copy() {
    if (
      copying.current ||
      feedback !== "idle" ||
      !session.showing(model)
    ) return

    copying.current = true
    setFeedback("copying")

    function complete(result: "copied" | "manual") {
      copying.current = false
      if (session.showing(model)) setFeedback(result)
    }

    try {
      const pending = session.copy(model)
      if (!pending) {
        complete("manual")
        return
      }
      void pending.then(
        () => complete("copied"),
        () => complete("manual"),
      )
    } catch {
      complete("manual")
    }
  }

  if (!model.shown) return null
  const showCopy = feedback === "idle" || feedback === "copying"

  return (
    <div
      className="min-w-0 space-y-3 p-4 text-sm"
      onKeyDown={(event) => {
        if (event.key === "Escape") {
          event.preventDefault()
          session.dismiss(model)
        }
      }}
    >
      <h3 ref={heading} tabIndex={-1} className="font-semibold">
        Copy your key now
      </h3>
      <p>You won’t be able to see it again.</p>
      <label htmlFor={id} className="block font-medium">
        Company-data key
      </label>
      <p id={`${id}-help`} className="text-xs text-muted-foreground">
        Scroll if needed.{showCopy && " “Copy key” copies the full key."}
      </p>
      <div className="rounded-md border bg-muted p-3">
        <textarea
          ref={attachField}
          id={id}
          aria-describedby={`${id}-help`}
          readOnly
          autoComplete="off"
          spellCheck={false}
          rows={5}
          wrap="soft"
          className="block w-full min-w-0 max-w-full resize-none bg-transparent p-0 font-mono text-xs break-all"
        />
      </div>
      <p>Expires {absolute(model.shown.expires_at)}</p>
      <p role="status" aria-live="polite">
        {feedback === "copied" && "Key copied."}
        {feedback === "manual" && "Select the key and copy it manually."}
        {feedback === "copying" && "Copying…"}
      </p>
      <div className="flex flex-wrap gap-2">
        {showCopy && (
          <Button
            type="button"
            disabled={feedback === "copying"}
            onClick={copy}
          >
            Copy key
          </Button>
        )}
        <Button
          ref={done}
          type="button"
          variant={feedback === "copied" ? "default" : "outline"}
          onClick={() => session.dismiss(model)}
        >
          Done
        </Button>
      </div>
    </div>
  )
}

function KeySection({ canCreate }: { canCreate: boolean }) {
  const [model, setModel] = useState<Model>(initial)
  const [session] = useState(() => createSession(setModel))
  const heading = useRef<HTMLHeadingElement>(null)
  const create = useRef<HTMLButtonElement>(null)
  const cancel = useRef<HTMLButtonElement>(null)
  const rowButtons = useRef(new Map<string, HTMLButtonElement>())
  const navigate = useNavigate()

  useLayoutEffect(() => session.mount(canCreate), [session, canCreate])

  useLayoutEffect(() => {
    const target = model.focus
    if (!target || model.phase === "loading" || model.phase === "hidden") return
    if (target === "cancel") cancel.current?.focus()
    else if (target === "create" && create.current) create.current.focus()
    else if (target === "heading") heading.current?.focus()
    else (rowButtons.current.get(target) ?? heading.current)?.focus()
  }, [model])

  function signIn() {
    void navigate("/signin?next=%2Fprofile", { replace: true })
  }

  if (model.phase === "hidden") return null

  const ready = model.phase === "ready"
  const notes = model.notes
  const selectedIndex = model.rows.findIndex((key) => key.id === model.selected)
  const selected = model.rows[selectedIndex]
  const hasNotices = Boolean(
    notes.refusal || notes.uncertain || notes.denied ||
    notes.receipt || notes.risks.length,
  )
  const canRetry =
    model.phase === "failed" ||
    model.phase === "denied" ||
    (ready && Boolean(notes.refusal || notes.risks.length))

  const created = ready ? model.rows.map((key) => absolute(key.created_at)) : []
  const counts = new Map<string, number>()
  for (const date of created) counts.set(date, (counts.get(date) ?? 0) + 1)

  return (
    <section aria-label="Company-data keys" className="min-w-0 max-sm:[&_button]:min-h-11">
      <h2
        ref={heading}
        tabIndex={-1}
        className="mb-3 text-sm font-semibold"
      >
        Company-data keys
      </h2>
      <div className="min-w-0 divide-y rounded-lg border">
        {model.phase === "signedOut" && (
          <div className="p-4">
            <Button type="button" onClick={signIn}>{SIGN_IN}</Button>
          </div>
        )}

        {hasNotices && (
          <div role="status" aria-live="polite" className="space-y-2 p-4 text-sm">
            {notes.denied && <p>{notes.denied}</p>}
            {notes.refusal && notes.refusal !== notes.denied && (
              notes.refusal === LINK && ready ? (
                <Button
                  type="button"
                  variant="link"
                  className="h-auto min-h-8 max-w-full px-0 text-left whitespace-normal underline"
                  onClick={signIn}
                >
                  {LINK}
                </Button>
              ) : (
                <p>{notes.refusal}</p>
              )
            )}
            {notes.uncertain && <p>{notes.uncertain}</p>}
            {notes.risks.length > 0 && <p>{REVOKE_UNKNOWN}</p>}
            {notes.receipt && <p>{notes.receipt}</p>}
          </div>
        )}

        {model.phase === "loading" && (
          <p role="status" className="p-4 text-sm">
            {hasNotices ? "Checking your keys…" : "Loading your keys…"}
          </p>
        )}

        {model.phase === "failed" && (
          <p role="alert" className="p-4 text-sm">
            Your keys couldn’t be loaded.
          </p>
        )}

        {model.phase === "creating" && (
          <p role="status" className="p-4 text-sm">Creating your key…</p>
        )}

        {model.phase === "revoking" && (
          <p role="status" className="p-4 text-sm">Revoking your key…</p>
        )}

        {model.phase === "reveal" && (
          <Reveal model={model} session={session} />
        )}

        {model.phase === "confirm" && selected && (
          <div
            className="space-y-3 p-4 text-sm"
            onKeyDown={(event) => {
              if (event.key === "Escape") {
                event.preventDefault()
                session.cancel(model)
              }
            }}
          >
            <h3 className="font-semibold">Revoke this company-data key?</h3>
            <p>Anything using it will stop working.</p>
            <p>Key {selectedIndex + 1}</p>
            <p>Created {absolute(selected.created_at)}</p>
            <p>Expires {absolute(selected.expires_at)}</p>
            <div className="flex flex-wrap gap-2">
              <Button
                ref={cancel}
                type="button"
                variant="outline"
                onClick={() => session.cancel(model)}
              >
                Cancel
              </Button>
              <Button
                type="button"
                variant="destructive"
                onClick={() => session.revoke(model, selected.id)}
              >
                Revoke
              </Button>
            </div>
          </div>
        )}

        {ready && canCreate && (
          <div className="space-y-1 p-4 text-sm text-muted-foreground">
            <p>Read only. Rooms with outside guests are excluded.</p>
            <p>Each key expires after 30 days. You can revoke it at any time.</p>
          </div>
        )}

        {ready && !model.rows.length && (
          <p className="px-4 py-6 text-center text-sm text-muted-foreground">
            You have no company-data keys.
          </p>
        )}

        {ready && model.rows.map((key, index) => {
          const label = `Key ${index + 1}`
          const tied = (counts.get(created[index]) ?? 0) > 1

          return (
            <div
              key={key.id}
              role="group"
              aria-label={label}
              className="flex min-w-0 flex-wrap items-center gap-3 px-4 py-3 text-sm"
            >
              <div className="min-w-0 flex-1">
                {tied && <div className="font-medium">{label}</div>}
                <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-xs">
                  <dt className="text-muted-foreground">Created</dt>
                  <dd>{created[index]}</dd>
                  <dt className="text-muted-foreground">Expires</dt>
                  <dd>{absolute(key.expires_at)}</dd>
                </dl>
              </div>
              <Button
                ref={(node) => {
                  if (node) rowButtons.current.set(key.id, node)
                  else rowButtons.current.delete(key.id)
                }}
                type="button"
                variant="outline"
                className="text-destructive"
                aria-label={`Revoke key ${index + 1}`}
                onClick={() => session.ask(model, key.id)}
              >
                Revoke
              </Button>
            </div>
          )
        })}

        {ready && !canCreate && (
          <p className="p-4 text-sm text-muted-foreground">
            You can’t create a key right now.
          </p>
        )}

        {canRetry && (
          <div className="flex flex-wrap gap-2 p-4">
            <Button
              type="button"
              variant={ready && notes.refusal === LINK ? "outline" : "default"}
              onClick={() => session.retry(model)}
            >
              Try again
            </Button>
            {model.phase === "denied" && (
              <Button type="button" variant="outline" onClick={signIn}>
                {SIGN_IN}
              </Button>
            )}
          </div>
        )}

        {ready && canCreate && !notes.refusal && !notes.denied && (
          <div className="p-4">
            <Button
              ref={create}
              type="button"
              variant={notes.uncertain || canRetry ? "outline" : "default"}
              className="h-auto min-h-8 max-w-full whitespace-normal"
              onClick={() => session.create(model)}
            >
              Create a company-data key
            </Button>
          </div>
        )}
      </div>
    </section>
  )
}

export function CompanyDataKeys({
  personId,
  workspaceId,
  canCreate,
}: Props) {
  const location = useLocation()
  if (!personId || !workspaceId) return null

  return (
    <KeySection
      key={JSON.stringify([personId, workspaceId, location.key])}
      canCreate={canCreate}
    />
  )
}
