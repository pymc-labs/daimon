import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { act, cleanup, configure, fireEvent, getConfig, render, screen, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { StrictMode, useLayoutEffect } from "react"
import {
  BrowserRouter,
  MemoryRouter,
  Route,
  Routes,
  useLocation,
  useNavigate,
  useNavigationType,
} from "react-router"
import { toast } from "sonner"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import { absolute } from "@/lib/format"
import { json } from "@/test/render"

import { CompanyDataKeys } from "./CompanyDataKeys"

const ROOT = "/api/profile/personal-keys"

const A = {
  id: "00000000-0000-4000-8000-000000000001",
  created_at: "2026-01-01T00:00:00+00:00",
  expires_at: "2026-01-31T00:00:00+00:00",
}

const B = {
  id: "00000000-0000-4000-8000-000000000002",
  created_at: "2026-01-02T00:00:00+00:00",
  expires_at: "2026-02-01T00:00:00+00:00",
}

const SECRET = "test.unique-payload.signature"
const issued = { ...B, token: SECRET }

const identity = {
  personId: "person-1",
  workspaceId: "workspace-1",
  canCreate: true,
}

const C = { ...B, id: "00000000-0000-4000-8000-000000000003" }
const secondIssue = { ...C, token: "test.second-payload.signature" }
const createLabel = "Create a company-data key"
const unavailable = "You can’t create a key right now."
const loadFailed = "Your keys couldn’t be loaded."
const uncertain = "Check your keys before creating another one."
const revokeUnknown = "Your key may still be active. Check your keys."
const revoked = "Company-data key revoked."
const gone = "This key is no longer active."
const access = "You don’t have access to company data in this workspace."
const signIn = "Sign in to continue."
const operational = "Daimon can’t check your access right now. Try again later."
const refusals = [
  {
    name: "workspace account",
    status: 403,
    detail: "Daimon can’t match this key to your workspace account. Sign in with your workspace account.",
    text: "Sign in with your workspace account.",
  },
  { name: "workspace access", status: 403, detail: SECRET, text: access },
  {
    name: "connection unavailable",
    status: 503,
    detail: "The company-data connection isn’t ready. Try again later.",
    text: "The company-data connection isn’t ready. Try again later.",
  },
  {
    name: "other client refusal",
    status: 422,
    detail: SECRET,
    text: "Your key couldn’t be created. Try again later.",
  },
]
const fixed404 = () => json({ detail: "That isn't here any more." }, 404)

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((yes, no) => {
    resolve = yes
    reject = no
  })
  return { promise, resolve, reject }
}

const captured = vi.hoisted(() => ({
  copy: undefined as (() => void) | undefined,
}))

vi.mock("@/components/ui/button", async (importOriginal) => {
  const { Button } =
    await importOriginal<typeof import("@/components/ui/button")>()

  function rememberCopy(copy: () => void) {
    captured.copy = copy
  }

  function ObservedButton(props: React.ComponentProps<typeof Button>) {
    const { children, onClick } = props
    useLayoutEffect(() => {
      if (children === "Copy key" && onClick) {
        rememberCopy(onClick as () => void)
      }
    }, [children, onClick])
    return <Button {...props} />
  }

  return { Button: ObservedButton }
})

function savedCopy() {
  const copy = captured.copy
  if (!copy) throw new Error("Missing mounted Copy callback")
  return copy
}

function visibleField() {
  const node = screen.getByRole("textbox", { name: "Company-data key" })
  if (!(node instanceof HTMLTextAreaElement)) {
    throw new Error("Missing company-data text area")
  }
  expect(node).toBeVisible()
  expect(node.readOnly).toBe(true)
  expect(node.value).toBe(SECRET)
  expect(node.defaultValue).toBe("")
  expect(node.textContent).toBe("")
  return node
}

function clearedField(node: HTMLTextAreaElement) {
  expect(node.value).toBe("")
  expect(node.defaultValue).toBe("")
  expect(node.textContent).toBe("")
  expect(node.getAttribute("value")).toBeNull()
  expect(node.outerHTML).not.toContain("unique-payload")
}

function keyboard() {
  return userEvent.setup({
    advanceTimers: (milliseconds) => vi.advanceTimersByTime(milliseconds),
  })
}

type Identity = typeof identity
type Answer = (init?: RequestInit) => Response | Promise<Response>
type InFlight = ReturnType<typeof deferred<Response>>

function testClient() {
  return new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  })
}

function harness() {
  const client = testClient()
  const queue: Answer[] = []
  const fetch = vi.fn((_path: string, init?: RequestInit) => {
    const next = queue.shift()
    if (!next) return Promise.reject(new Error("Unexpected request"))
    return Promise.resolve(next(init))
  })
  vi.stubGlobal("fetch", fetch)

  const locations: unknown[] = []
  const queries: unknown[] = []
  const mutations: unknown[] = []
  client.getQueryCache().subscribe(({ query }) => {
    queries.push({ key: query.queryKey, state: query.state })
  })
  client.getMutationCache().subscribe(({ mutation }) => {
    if (mutation) mutations.push({ key: mutation.options.mutationKey, state: mutation.state })
  })

  const storage = vi.spyOn(Storage.prototype, "setItem")
  const push = vi.spyOn(history, "pushState")
  const replace = vi.spyOn(history, "replaceState")
  const consoles = (["log", "info", "warn", "error", "debug"] as const)
    .map((method) => vi.spyOn(console, method).mockImplementation(() => {}))
  const noticeError = vi.spyOn(toast, "error")
  const toastCalls = vi.mocked(toast)

  function Location() {
    const location = useLocation()
    const navigate = useNavigate()
    const action = useNavigationType()
    locations.push(location)
    return (
      <>
        <div data-testid="location">{location.pathname}{location.search}</div>
        <div data-testid="navigation">{action}</div>
        <button onClick={() => void navigate("/profile")}>Go to Profile</button>
        <button onClick={() => void navigate("/other")}>Go elsewhere</button>
        <button onClick={() => void navigate("/signed-out")}>Go to signed out</button>
      </>
    )
  }

  function routes(props: Identity) {
    return (
      <>
        <Location />
        <Routes>
          <Route path="/profile" element={<CompanyDataKeys {...props} />} />
          <Route path="/other" element={<h1>Another page</h1>} />
          <Route path="/signed-out" element={<h1>Signed out</h1>} />
          <Route path="/signin" element={<h1>Sign in</h1>} />
        </Routes>
      </>
    )
  }

  function wrapper(props: Identity) {
    return (
      <QueryClientProvider client={client}>
        <MemoryRouter initialEntries={["/profile"]}>{routes(props)}</MemoryRouter>
      </QueryClientProvider>
    )
  }

  async function mount(props = identity) {
    const ui = render(wrapper(props))
    await act(async () => {})
    return { ...ui, update: (next: Identity) => ui.rerender(wrapper(next)) }
  }

  function answer(body: unknown, status = 200) {
    queue.push(() => json(body, status))
  }

  function fail() {
    queue.push(() => Promise.reject(new TypeError("Connection ended")))
  }

  function hold(honorAbort = false): InFlight {
    const pending = deferred<Response>()
    queue.push((init) => {
      if (honorAbort) {
        init?.signal?.addEventListener("abort", () => {
          pending.reject(new DOMException("Aborted", "AbortError"))
        }, { once: true })
      }
      return pending.promise
    })
    return pending
  }

  function methods() {
    return fetch.mock.calls.map(([, init]) => init?.method)
  }

  function noLeak() {
    const observed = JSON.stringify({
      storage: [storage.mock.calls, { ...localStorage }, { ...sessionStorage }],
      history: [push.mock.calls, replace.mock.calls, history.state, locations],
      caches: [
        queries,
        mutations,
        client.getQueryCache().getAll().map((entry) => entry.state),
        client.getMutationCache().getAll().map((entry) => entry.state),
      ],
      console: consoles.map((spy) => spy.mock.calls),
      toast: [toastCalls.mock.calls, noticeError.mock.calls],
      requests: fetch.mock.calls,
      markup: document.body.innerHTML,
    })
    expect(/unique-payload|second-payload/.test(observed)).toBe(false)
  }

  return { client, fetch, queue, routes, mount, answer, fail, hold, methods, noLeak }
}

vi.mock("sonner", async (importOriginal) => {
  const actual = await importOriginal<typeof import("sonner")>()
  return { ...actual, toast: Object.assign(vi.fn(), { error: vi.fn() }) }
})

function restoreProperty(target: object, key: PropertyKey) {
  const original = Object.getOwnPropertyDescriptor(target, key)
  return () => {
    if (original) Object.defineProperty(target, key, original)
    else Reflect.deleteProperty(target, key)
  }
}

function clipboard(writeText?: (value: string) => Promise<void>) {
  const write = vi.fn(writeText ?? (() => Promise.resolve()))
  Object.defineProperty(navigator, "clipboard", {
    configurable: true,
    value: writeText ? { writeText: write } : undefined,
  })
  return write
}

function button(name: string) {
  return screen.getByRole("button", { name })
}

function noButton(name: string) {
  expect(screen.queryByRole("button", { name })).not.toBeInTheDocument()
}

function rowButton(ordinal: number) {
  return within(screen.getByRole("group", { name: `Key ${ordinal}` }))
    .getByRole("button", { name: `Revoke key ${ordinal}` })
}

function heading() {
  return screen.getByRole("heading", { name: "Company-data keys" })
}

function noReveal() {
  expect(screen.queryByRole("textbox", { name: "Company-data key" })).not.toBeInTheDocument()
  noButton("Copy key")
  noButton("Done")
}

function noWrites() {
  noButton(createLabel)
  expect(screen.queryAllByRole("button", { name: /^Revoke/ })).toHaveLength(0)
}

async function press(name: string) {
  await act(async () => { fireEvent.click(button(name)) })
}

async function pressRow(ordinal: number) {
  await act(async () => { fireEvent.click(rowButton(ordinal)) })
}

async function settle(pending: InFlight, response: Response) {
  await act(async () => { pending.resolve(response) })
}

async function tick(ms: number) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms) })
}

function retainedAnswer(value: object, status = 201) {
  const response = json(null, status)
  vi.spyOn(response, "json").mockResolvedValue(value)
  return response
}

function expectSignIn() {
  expect(screen.getByTestId("location")).toHaveTextContent(/^\/signin\?next=%2Fprofile$/)
  expect(screen.getByTestId("navigation")).toHaveTextContent(/^REPLACE$/)
}

const restoreBrowser = {
  clipboard: () => {},
  visibility: () => {},
  history: () => {},
}
const { asyncWrapper } = getConfig()

describe("Company-data keys interactions", () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date("2026-01-02T01:00:00Z"))
    captured.copy = undefined
    // Keep keyboard actions inside act without an extra timer after delivery.
    configure({
      asyncWrapper: async (callback: () => Promise<unknown>) => {
        let result: unknown
        await act(async () => { result = await callback() })
        return result
      },
    })
    vi.mocked(toast).mockClear()
    vi.mocked(toast.error).mockClear()
    restoreBrowser.clipboard = restoreProperty(navigator, "clipboard")
    restoreBrowser.visibility = restoreProperty(document, "visibilityState")
    const url = window.location.href
    const state: unknown = history.state
    restoreBrowser.history = () => history.replaceState(state, "", url)
    localStorage.clear()
    sessionStorage.clear()
  })

  afterEach(() => {
    cleanup()
    captured.copy = undefined
    vi.clearAllTimers()
    vi.useRealTimers()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    configure({ asyncWrapper })
    restoreBrowser.clipboard()
    restoreBrowser.visibility()
    restoreBrowser.history()
    localStorage.clear()
    sessionStorage.clear()
  })

  it("loads only the current personal inventory", async () => {
    const h = harness()
    const get = h.hold()
    await h.mount()
    expect(screen.getByText("Loading your keys…")).toBeVisible()
    await settle(get, json([A]))
    expect(screen.getByText(absolute(A.created_at))).toBeVisible()
    expect(screen.getByText(absolute(A.expires_at))).toBeVisible()
    expect(h.fetch).toHaveBeenCalledExactlyOnceWith(ROOT, {
      method: "GET",
      signal: expect.any(AbortSignal),
      credentials: "include",
      cache: "no-store",
      redirect: "error",
      headers: { "X-Daimon-Web": "1" },
    })
  })

  it("shows one explicit creation action for an empty list", async () => {
    const h = harness()
    h.answer([])
    await h.mount()
    expect(screen.getByText("You have no company-data keys.")).toBeVisible()
    expect(screen.getByText("Read only. Rooms with outside guests are excluded.")).toBeVisible()
    expect(screen.getByText("Each key expires after 30 days. You can revoke it at any time.")).toBeVisible()
    expect(screen.getAllByRole("button", { name: createLabel })).toHaveLength(1)
    expect(button(createLabel)).toHaveAttribute("data-variant", "default")
    expect(
      screen.getByRole("region", { name: "Company-data keys" }),
      "phone buttons have a 44 px minimum",
    ).toHaveClass("max-sm:[&_button]:min-h-11")
    expect(h.methods()).toEqual(["GET"])
  })

  it.each([
    { name: "empty", rows: [] },
    { name: "active", rows: [A] },
  ])("keeps management available without creation ($name)", async ({ rows }) => {
    const h = harness()
    h.answer(rows)
    await h.mount({ ...identity, canCreate: false })
    expect(screen.getByText(unavailable)).toBeVisible()
    expect(screen.queryByText("Read only. Rooms with outside guests are excluded.")).not.toBeInTheDocument()
    noButton(createLabel)
    if (rows.length === 0) {
      expect(screen.getByText("You have no company-data keys.")).toBeVisible()
    } else {
      const revoke = rowButton(1)
      expect.soft(revoke, "row Revoke has a visible border").toHaveAttribute("data-variant", "outline")
      expect.soft(revoke, "row Revoke uses destructive text").toHaveClass("text-destructive")
      expect.soft(revoke, "row Revoke uses normal button size").toHaveAttribute("data-size", "default")
      await pressRow(1)
      expect(screen.getByRole("heading", { name: "Revoke this company-data key?" })).toBeVisible()
      h.answer({ ok: true })
      h.answer([])
      await press("Revoke")
      expect(screen.getByText(revoked)).toBeVisible()
      expect(h.methods()).toEqual(["GET", "DELETE", "GET"])
    }
  })

  it.each([
    { name: "network failure", response: null },
    { name: "malformed array", response: () => json([null]) },
    {
      name: "extra token",
      response: (item: typeof issued) => retainedAnswer([item], 200),
    },
    { name: "duplicate ID", response: () => json([A, A]) },
    { name: "503", response: () => json({}, 503) },
  ])("retries a failed inventory without issuing ($name)", async ({ name, response }) => {
    const h = harness()
    const item = { ...issued }
    if (response) h.queue.push(() => response(item))
    else h.fail()
    await h.mount()
    expect(screen.getByRole("alert")).toHaveTextContent(loadFailed)
    noWrites()
    noReveal()
    h.noLeak()
    if (name === "extra token") expect(item).not.toHaveProperty("token")
    h.answer([A])
    await press("Try again")
    expect(rowButton(1)).toBeVisible()
    expect(h.methods()).toEqual(["GET", "GET"])
    h.noLeak()
  })

  it("sends one bodyless create despite two presses", async () => {
    const h = harness()
    h.answer([A])
    const post = h.hold()
    await h.mount()
    const create = button(createLabel)
    act(() => {
      create.click()
      create.click()
    })
    expect(screen.getByText("Creating your key…")).toBeVisible()
    noWrites()
    expect(h.methods()).toEqual(["GET", "POST"])
    expect(h.fetch).toHaveBeenNthCalledWith(2, ROOT, {
      method: "POST",
      signal: expect.any(AbortSignal),
      credentials: "include",
      cache: "no-store",
      redirect: "error",
      headers: { "X-Daimon-Web": "1" },
    })
    await settle(post, json(issued, 201))
    visibleField()
    h.noLeak()
  })

  it("reveals a secret once and keeps it out of other surfaces", async () => {
    const h = harness()
    h.answer([A])
    const ui = await h.mount()
    noReveal()
    h.noLeak()
    h.answer(issued, 201)
    await press(createLabel)
    const field = visibleField()
    noWrites()
    expect(screen.queryAllByRole("group")).toHaveLength(0)
    noButton("Try again")
    expect(field.rows).toBe(5)
    expect(field.wrap).toBe("soft")
    expect.soft(field, "five complete scrolling lines").toHaveClass("block", "p-0", "break-all")
    expect.soft(field.parentElement, "padding outside the scrolling field")
      .toHaveClass("rounded-md", "border", "bg-muted", "p-3")
    expect(screen.getAllByRole("textbox")).toHaveLength(1)
    h.noLeak()
    h.answer([B, A])
    await press("Done")
    clearedField(field)
    h.noLeak()
    ui.unmount()
    h.answer([B, A])
    await h.mount()
    expect(rowButton(2)).toBeVisible()
    noReveal()
    h.noLeak()
  })

  it("focuses the reveal and announces a successful copy", async () => {
    const h = harness()
    const keys = keyboard()
    const pending = deferred<void>()
    const write = clipboard(() => pending.promise)
    h.answer([])
    const key = SECRET.padEnd(2_048, "x")
    const guidance = "Scroll if needed. “Copy key” copies the full key."
    h.answer({ ...issued, token: key }, 201)
    await h.mount()
    button(createLabel).focus()
    await keys.keyboard("{Enter}")
    const field = screen.getByRole<HTMLTextAreaElement>("textbox", { name: "Company-data key" })
    expect(field).toBeVisible()
    expect(field.readOnly).toBe(true)
    expect(field).toHaveValue(key)
    expect(field.defaultValue).toBe("")
    expect(field.textContent).toBe("")
    expect(screen.getByRole("heading", { name: "Copy your key now" })).toHaveFocus()
    expect.soft(field, "full-copy guidance describes the key").toHaveAccessibleDescription(guidance)
    expect.soft(screen.queryByText(guidance), "full-copy guidance is visible").toBeVisible()
    expect.soft(screen.queryByText(`Expires ${absolute(B.expires_at)}`), "local reveal expiry").toBeVisible()
    const copy = button("Copy key")
    act(() => {
      copy.click()
      copy.click()
    })
    expect(write, "copies all 2,048 characters").toHaveBeenCalledExactlyOnceWith(key)
    expect(button("Copy key")).toBeDisabled()
    expect(screen.getByText("Copying…")).toBeVisible()
    expect.soft(field, "guidance remains while copying").toHaveAccessibleDescription(guidance)
    await act(async () => { pending.resolve(undefined) })
    expect(screen.getByRole("status")).toHaveTextContent("Key copied.")
    expect(button("Done")).toHaveFocus()
    expect(field, "copied key retains the scrolling cue").toHaveAccessibleDescription("Scroll if needed.")
    expect(screen.queryByText(guidance)).not.toBeInTheDocument()
    expect(field).toHaveValue(key)
    h.noLeak()
  })

  it.each(["missing", "throwing", "rejecting"] as const)(
    "selects the key for manual copying when clipboard access fails (%s)",
    async (mode) => {
      const h = harness()
      const keys = keyboard()
      const write = clipboard(mode === "missing" ? undefined : () => {
        if (mode === "throwing") throw new Error(SECRET)
        return Promise.reject(new Error(SECRET))
      })
      h.answer([])
      h.answer(issued, 201)
      await h.mount()
      await press(createLabel)
      const field = visibleField()
      await press("Copy key")
      expect(screen.getByRole("status")).toHaveTextContent("Select the key and copy it manually.")
      expect(field).toHaveFocus()
      expect(field, "manual selection retains the scrolling cue")
        .toHaveAccessibleDescription("Scroll if needed.")
      expect(screen.getByText("Scroll if needed.")).toBeVisible()
      noButton("Copy key")
      expect(field.selectionStart).toBe(0)
      expect(field.selectionEnd).toBe(SECRET.length)
      expect(write).toHaveBeenCalledTimes(mode === "missing" ? 0 : 1)
      expect(toast).not.toHaveBeenCalled()
      expect(toast.error).not.toHaveBeenCalled()
      h.noLeak()
      h.answer([B])
      await keys.keyboard("{Escape}")
      clearedField(field)
      noReveal()
    },
  )

  it.each([
    { exit: "Done", state: "idle" },
    { exit: "Escape", state: "idle" },
    { exit: "Done", state: "copied" },
    { exit: "Escape", state: "copied" },
    { exit: "Done", state: "resolve late" },
    { exit: "Escape", state: "reject late" },
  ])("dismisses the reveal with Done or Escape and restores focus ($exit, $state)", async ({ exit, state }) => {
    const h = harness()
    const keys = keyboard()
    const pending = deferred<void>()
    const write = clipboard(() => pending.promise)
    h.answer([])
    h.answer(issued, 201)
    await h.mount()
    await press(createLabel)
    const field = visibleField()
    const saved = savedCopy()
    if (state !== "idle") {
      const copy = button("Copy key")
      copy.focus()
      expect(copy).toHaveFocus()
      await keys.keyboard("{Enter}")
      expect(write).toHaveBeenCalledExactlyOnceWith(SECRET)
      expect(copy).toBeDisabled()
      expect(screen.getByText("Copying…")).toBeVisible()
    }
    if (state === "copied") await act(async () => { pending.resolve(undefined) })
    if (state === "reject late") {
      expect.soft(button("Done"), "pending copy hands focus to Done").toHaveFocus()
    }
    const refresh = h.hold()
    if (exit === "Done") {
      act(() => {
        button("Done").click()
        clearedField(field)
      })
    } else {
      if (state === "reject late") {
        act(() => {
          const target = document.activeElement ?? document.body
          target.dispatchEvent(new KeyboardEvent("keydown", {
            key: "Escape",
            bubbles: true,
            cancelable: true,
          }))
          clearedField(field)
        })
      } else {
        await keys.keyboard("{Escape}")
        clearedField(field)
      }
    }
    act(saved)
    expect(write).toHaveBeenCalledTimes(state === "idle" ? 0 : 1)
    noReveal()
    expect(h.methods()).toEqual(["GET", "POST", "GET"])
    await settle(refresh, json([B]))
    expect(button(createLabel)).toHaveFocus()
    if (state === "resolve late") await act(async () => { pending.resolve(undefined) })
    if (state === "reject late") await act(async () => { pending.reject(new Error(SECRET)) })
    expect(screen.queryByText("Key copied.")).not.toBeInTheDocument()
    expect(screen.queryByText("Select the key and copy it manually.")).not.toBeInTheDocument()
    expect(button(createLabel)).toHaveFocus()
    h.noLeak()
  })

  it.each([
    "person", "workspace", "location key", "other route", "signed out",
    "missing person", "missing workspace", "unmount",
  ] as const)("drops a reveal when its person workspace route or session changes (%s)", async (change) => {
    const h = harness()
    const write = clipboard(() => Promise.resolve())
    h.answer([])
    h.answer(issued, 201)
    const ui = await h.mount()
    await press(createLabel)
    const field = visibleField()
    const copy = savedCopy()
    const refresh = h.hold()

    switch (change) {
      case "person": ui.update({ ...identity, personId: "person-2" }); break
      case "workspace": ui.update({ ...identity, workspaceId: "workspace-2" }); break
      case "location key": fireEvent.click(button("Go to Profile")); break
      case "other route": fireEvent.click(button("Go elsewhere")); break
      case "signed out": fireEvent.click(button("Go to signed out")); break
      case "missing person": ui.update({ ...identity, personId: "" }); break
      case "missing workspace": ui.update({ ...identity, workspaceId: "" }); break
      case "unmount": ui.unmount(); break
    }

    clearedField(field)
    act(copy)
    expect(write).not.toHaveBeenCalled()
    noReveal()
    h.noLeak()

    if (change === "other route" || change === "signed out") {
      await press("Go to Profile")
    } else if (change === "missing person" || change === "missing workspace") {
      ui.update(identity)
    } else if (change === "unmount") {
      await h.mount()
    }

    expect(h.methods()).toEqual(["GET", "POST", "GET"])
    await settle(refresh, json([A]))
    expect(rowButton(1)).toBeVisible()
    noReveal()
    clearedField(field)
    h.noLeak()
  })

  it.each(["person", "workspace", "route", "identity loss", "hide", "unmount"] as const)(
    "ignores a late issuer response from an earlier screen (%s)",
    async (change) => {
      const h = harness()
      const write = clipboard(() => Promise.resolve())
      h.answer([])
      const post = h.hold()
      const ui = await h.mount()
      await press(createLabel)
      expect(screen.getByText("Creating your key…")).toBeVisible()
      h.answer([A])

      switch (change) {
        case "person": ui.update({ ...identity, personId: "person-2" }); break
        case "workspace": ui.update({ ...identity, workspaceId: "workspace-2" }); break
        case "route":
          await press("Go elsewhere")
          await press("Go to Profile")
          break
        case "identity loss":
          ui.update({ ...identity, personId: "" })
          ui.update(identity)
          break
        case "hide":
          act(() => { window.dispatchEvent(new Event("pagehide")) })
          act(() => { window.dispatchEvent(new Event("pageshow")) })
          break
        case "unmount":
          ui.unmount()
          await h.mount()
          break
      }

      await act(async () => {})
      expect(rowButton(1)).toBeVisible()
      expect(h.fetch.mock.calls[1]?.[1]?.signal?.aborted).toBe(true)
      const parsed = { ...issued }
      await settle(post, retainedAnswer(parsed))
      expect(parsed).not.toHaveProperty("token")
      expect(screen.getByText(absolute(A.expires_at))).toBeVisible()
      noReveal()
      expect(write).not.toHaveBeenCalled()
      expect(toast).not.toHaveBeenCalled()
      expect(toast.error).not.toHaveBeenCalled()
      expect(h.methods()).toEqual(["GET", "POST", "GET"])
      h.noLeak()
    },
  )

  it.each(refusals)("shows fixed issuer refusals and preserves revocation ($name)", async ({ status, detail, text, name }) => {
    const h = harness()
    vi.setSystemTime(new Date("2026-01-30T23:59:59Z"))
    h.answer([A, B])
    const post = h.hold()
    await h.mount()
    expect(rowButton(2)).toBeVisible()
    await press(createLabel)
    await tick(1_000)
    await settle(post, json({ detail }, status))
    expect(screen.getByText(text, { exact: true })).toBeVisible()
    expect(screen.queryByText(absolute(A.expires_at))).not.toBeInTheDocument()
    expect(screen.getByText(absolute(B.expires_at))).toBeVisible()
    expect(heading()).toHaveFocus()
    expect(button("Try again")).toBeVisible()
    if (name === "workspace account") {
      const action = button(text)
      expect(action).toHaveAttribute("data-variant", "link")
      expect.soft(action, "workspace sign-in is underlined without hover")
        .toHaveClass("underline", "px-0", "text-left")
      expect.soft(action, "workspace sign-in can wrap")
        .toHaveClass("h-auto", "min-h-8", "max-w-full", "whitespace-normal")
      expect.soft(button("Try again"), "sign-in takes priority over retry")
        .toHaveAttribute("data-variant", "outline")
    } else {
      expect(button("Try again")).toHaveAttribute("data-variant", "default")
    }
    noButton(createLabel)
    expect(h.methods()).toEqual(["GET", "POST"])
    h.noLeak()
    await pressRow(1)
    expect(screen.getByRole("heading", { name: "Revoke this company-data key?" })).toBeVisible()
    await press("Cancel")
    if (name === "workspace account") {
      await press(text)
      expectSignIn()
    }
    h.noLeak()
  })

  it.each([
    { name: "network interruption", response: null, rows: [B, A] },
    { name: "408", response: () => json({}, 408), rows: [A] },
    { name: "502", response: () => json({}, 502), rows: [B, A] },
    { name: "unexpected 200", response: () => json(issued), rows: [A] },
    { name: "invalid JSON", response: () => new Response("{", { status: 201 }), rows: [B, A] },
    { name: "empty token", response: () => json({ ...issued, token: "" }, 201), rows: [A] },
    { name: "whitespace token", response: () => json({ ...issued, token: " " }, 201), rows: [B, A] },
    { name: "invalid date", response: () => json({ ...issued, created_at: "invalid" }, 201), rows: [A] },
    { name: "wrong lifetime", response: () => json({ ...issued, expires_at: "2026-02-02T00:00:00+00:00" }, 201), rows: [B, A] },
    { name: "duplicate ID", response: () => json({ ...issued, id: A.id }, 201), rows: [A] },
    {
      name: "wrong shape",
      response: (item: typeof issued) => retainedAnswer([null, item], 201),
      rows: [B, A],
    },
    { name: "operational 503", response: () => json({ detail: operational }, 503), rows: [A] },
  ])("recovers an uncertain create through inventory alone ($name)", async ({ name, response, rows }) => {
    const h = harness()
    h.answer([A])
    const item = { ...issued }
    if (response) h.queue.push(() => response(item))
    else h.fail()
    const refresh = h.hold()
    await h.mount()
    await press(createLabel)
    const text = name === "operational 503"
      ? "Daimon can’t check your access right now. Try again later. Check your keys before creating another one."
      : uncertain
    expect(screen.getByText(text, { exact: true })).toBeVisible()
    expect(screen.getByText("Checking your keys…")).toBeVisible()
    noWrites()
    noReveal()
    expect(h.methods()).toEqual(["GET", "POST", "GET"])
    h.noLeak()
    if (name === "wrong shape") expect(item).not.toHaveProperty("token")
    await settle(refresh, json(rows))
    expect(screen.getByText(text, { exact: true })).toBeVisible()
    expect(screen.getAllByRole("group")).toHaveLength(rows.length)
    expect.soft(button(createLabel), "uncertain creation does not promote another key")
      .toHaveAttribute("data-variant", "outline")
    expect(screen.getByText(absolute(A.expires_at))).toBeVisible()
    expect(button(createLabel)).toBeVisible()
    noButton("Try again")
    noReveal()
    expect(h.methods()).toEqual(["GET", "POST", "GET"])
    h.noLeak()
  })

  it("keeps creation blocked when recovery cannot load the list", async () => {
    const h = harness()
    h.answer([A])
    h.fail()
    h.answer({}, 503)
    await h.mount()
    await press(createLabel)
    expect(screen.getByText(uncertain)).toBeVisible()
    expect(screen.getByRole("alert")).toHaveTextContent(loadFailed)
    noWrites()
    const retry = h.hold()
    await press("Try again")
    expect(screen.getByText(uncertain)).toBeVisible()
    noWrites()
    await settle(retry, json([B, A]))
    expect(button(createLabel)).toBeVisible()
    expect(h.methods()).toEqual(["GET", "POST", "GET", "GET"])
  })

  it.each([
    { name: "different creation times", first: A, second: B, tied: false },
    {
      name: "identical creation times",
      first: { ...B, id: A.id },
      second: B,
      tied: true,
    },
    {
      name: "different seconds in the same displayed minute",
      first: { ...B, id: A.id },
      second: {
        ...B,
        created_at: "2026-01-02T00:00:39+00:00",
        expires_at: "2026-02-01T00:00:39+00:00",
      },
      tied: true,
    },
  ])("permits a second key without replacing the first ($name)", async ({ first, second, tied }) => {
    const h = harness()
    h.answer([first])
    h.answer({ ...second, token: SECRET }, 201)
    h.answer([second, first])
    await h.mount()
    await press(createLabel)
    visibleField()
    await press("Done")
    expect(rowButton(1)).toBeVisible()
    expect(rowButton(2)).toBeVisible()
    for (const ordinal of [1, 2]) {
      const label = `Key ${ordinal}`
      const group = screen.getByRole("group", { name: label })
      const shown = within(group).queryByText(label)
      expect(shown !== null, `visible ordinal for ${label} follows the displayed minute`).toBe(tied)
      if (tied) expect(shown).toBeVisible()
    }
    await pressRow(1)
    expect(screen.getByText("Key 1", { exact: true })).toBeVisible()
    await press("Cancel")
    expect(rowButton(1)).toHaveFocus()
    await pressRow(2)
    expect(screen.getByText("Key 2", { exact: true })).toBeVisible()
    expect(h.methods()).toEqual(["GET", "POST", "GET"])
    const remove = h.hold()
    h.answer([second])
    await press("Revoke")
    expect(h.methods()).toEqual(["GET", "POST", "GET", "DELETE"])
    expect(h.fetch.mock.calls[3]?.[0]).toBe(`${ROOT}/${first.id}`)
    await settle(remove, json({ ok: true }))
    expect(h.methods()).toEqual(["GET", "POST", "GET", "DELETE", "GET"])
    expect(screen.getAllByRole("group")).toHaveLength(1)
    expect(rowButton(1)).toBeVisible()
    expect(screen.getByText(revoked)).toBeVisible()
  })

  it("revokes only the confirmed row in the current inventory", async () => {
    const h = harness()
    h.answer([B, A])
    const remove = h.hold()
    h.answer([B])
    await h.mount()
    await pressRow(2)
    noButton(createLabel)
    noButton("Try again")
    expect(screen.queryAllByRole("group")).toHaveLength(0)
    expect(screen.queryAllByRole("button", { name: /^Revoke key / })).toHaveLength(0)
    expect(screen.getAllByRole("button", { name: "Revoke" })).toHaveLength(1)
    expect.soft(screen.queryByText(`Created ${absolute(A.created_at)}`), "local confirmation creation").toBeVisible()
    expect.soft(screen.queryByText(`Expires ${absolute(A.expires_at)}`), "local confirmation expiry").toBeVisible()
    expect(button("Cancel")).toHaveAttribute("data-variant", "outline")
    expect(button("Revoke")).toHaveAttribute("data-variant", "destructive")
    expect(button("Cancel")).toHaveFocus()
    await press("Cancel")
    expect(rowButton(2)).toHaveFocus()
    expect(h.methods()).toEqual(["GET"])

    await pressRow(2)
    const revoke = button("Revoke")
    act(() => {
      revoke.click()
      revoke.click()
    })

    expect(h.methods()).toEqual(["GET", "DELETE"])
    expect(h.fetch.mock.calls[1]?.[0]).toBe(`${ROOT}/${A.id}`)
    expect(h.fetch.mock.calls[1]?.[1]).toEqual({
      method: "DELETE",
      signal: expect.any(AbortSignal),
      credentials: "include",
      cache: "no-store",
      redirect: "error",
      headers: { "X-Daimon-Web": "1" },
    })
    expect(screen.getByText("Revoking your key…")).toBeVisible()
    noWrites()
    await settle(remove, json({ ok: true }))
    expect(screen.getByText(revoked)).toBeVisible()
    expect(screen.getByText(absolute(B.expires_at))).toBeVisible()
    expect(screen.getAllByRole("group")).toHaveLength(1)
    expect(h.methods()).toEqual(["GET", "DELETE", "GET"])
  })

  it.each([
    { name: "already gone", response: fixed404, text: gone, rows: [B] },
    { name: "malformed 200", response: () => json({ ok: true, extra: true }), text: revokeUnknown, rows: [B, A] },
    { name: "network failure", response: null, text: revokeUnknown, rows: [B, A] },
    { name: "503", response: () => json({}, 503), text: revokeUnknown, rows: [B, A] },
  ])("reconciles an already revoked key or an uncertain revoke ($name)", async ({ response, text, rows }) => {
    const h = harness()
    h.answer([B, A])
    if (response) h.queue.push(response)
    else h.fail()
    h.answer(rows)
    await h.mount()
    await pressRow(2)
    await press("Revoke")
    expect(screen.getByText(text, { exact: true })).toBeVisible()
    expect(screen.getAllByRole("group")).toHaveLength(rows.length)
    if (text === revokeUnknown) {
      expect(button("Try again")).toHaveAttribute("data-variant", "default")
      expect(button(createLabel), "retry takes priority over creating another key")
        .toHaveAttribute("data-variant", "outline")
    } else {
      expect(button(createLabel)).toHaveAttribute("data-variant", "default")
      noButton("Try again")
    }
    expect(screen.queryByText(revoked)).not.toBeInTheDocument()
    expect(h.methods()).toEqual(["GET", "DELETE", "GET"])
  })

  it.each(["confirmation", "reveal"] as const)(
    "removes expired rows and cancels an expired confirmation (%s)",
    async (phase) => {
      const h = harness()
      const write = clipboard(() => Promise.resolve())
      const expired = {
        ...C,
        created_at: "2025-11-01T00:00:00Z",
        expires_at: "2025-12-01T00:00:00Z",
      }
      const first = {
        ...A,
        created_at: "2026-01-01T00:00:39Z",
        expires_at: "2026-01-31T00:00:39Z",
      }
      const second = {
        ...B,
        created_at: "2026-01-02T00:00:39Z",
        expires_at: "2026-02-01T00:00:39Z",
      }
      h.answer(phase === "confirmation" ? [second, first, expired] : [expired])
      await h.mount()
      expect(screen.queryByText(absolute(expired.expires_at))).not.toBeInTheDocument()
      if (phase === "confirmation") {
        await pressRow(2)
        await tick(Date.parse(first.expires_at) - Date.now() - 1)
        expect(screen.getByRole("heading", { name: "Revoke this company-data key?" })).toBeVisible()
        await tick(1)
        expect(screen.queryByText(absolute(first.expires_at))).not.toBeInTheDocument()
        expect(screen.getByText(absolute(second.expires_at))).toBeVisible()
        expect(screen.getByText(gone)).toBeVisible()
        expect(heading()).toHaveFocus()
        expect(h.methods()).toEqual(["GET"])
      } else {
        h.answer({ ...second, token: SECRET }, 201)
        await press(createLabel)
        const field = visibleField()
        const copy = savedCopy()
        const refresh = h.hold()
        await tick(2_147_000_000)
        expect(field).toBeVisible()
        await tick(Date.parse(second.expires_at) - Date.now() - 1)
        expect(field).toBeVisible()
        expect(field).toHaveValue(SECRET)
        await tick(1)
        clearedField(field)
        act(copy)
        expect(write).not.toHaveBeenCalled()
        noReveal()
        expect(screen.getByText(gone)).toBeVisible()
        await settle(refresh, json([second]))
        expect(screen.queryByRole("group")).not.toBeInTheDocument()
        expect(heading()).toHaveFocus()
        expect(h.methods()).toEqual(["GET", "POST", "GET"])
        h.noLeak()
      }
    },
  )

  it.each(["GET", "POST", "DELETE"] as const)(
    "clears protected content on a session refusal (%s)",
    async (method) => {
      const h = harness()
      if (method !== "GET") h.answer([A])
      const response = json({ detail: SECRET }, 401)
      const body = deferred<unknown>()
      const readBody = vi.spyOn(response, "json").mockReturnValue(body.promise)
      h.queue.push(() => response)
      await h.mount()
      if (method === "POST") await press(createLabel)
      if (method === "DELETE") {
        await pressRow(1)
        await press("Revoke")
      }

      expect(readBody, "401 is final at headers").not.toHaveBeenCalled()
      expect(button(signIn)).toBeVisible()
      expect(h.methods()).toEqual(method === "GET" ? ["GET"] : ["GET", method])
      await tick(30_000)
      expect(button(signIn)).toBeVisible()
      expect(h.methods()).toEqual(method === "GET" ? ["GET"] : ["GET", method])
      expect(screen.queryByRole("group")).not.toBeInTheDocument()
      noWrites()
      noReveal()
      noButton("Try again")
      await press(signIn)
      expectSignIn()
      expect(h.methods()).toEqual(method === "GET" ? ["GET"] : ["GET", method])
      h.noLeak()
    },
  )

  it.each(
    (["GET", "POST", "DELETE"] as const).flatMap((method) => [
      { method, abort: "honored" },
      { method, abort: "ignored" },
    ]),
  )("ends a slow operation without replaying a write ($method, abort $abort)", async ({ method, abort }) => {
    const h = harness()
    if (method !== "GET") h.answer([A])
    const pending = h.hold(abort === "honored")
    await h.mount()
    if (method === "POST") await press(createLabel)
    if (method === "DELETE") {
      await pressRow(1)
      await press("Revoke")
    }
    h.answer([B, A])
    const signal = h.fetch.mock.lastCall?.[1]?.signal
    await tick(29_999)
    expect(signal?.aborted).toBe(false)
    expect(screen.getByText({
      GET: "Loading your keys…",
      POST: "Creating your key…",
      DELETE: "Revoking your key…",
    }[method])).toBeVisible()
    await tick(1)
    expect(signal?.aborted).toBe(true)

    if (method === "GET") {
      expect(screen.getByRole("alert")).toHaveTextContent(loadFailed)
      await press("Try again")
    } else {
      expect(screen.getByText(method === "POST" ? uncertain : revokeUnknown)).toBeVisible()
    }

    const late = { ...issued }
    if (abort === "ignored") {
      await settle(pending, method === "GET" ? json([]) :
        method === "POST" ? retainedAnswer(late) : json({ ok: true }))
      if (method === "POST") expect(late).not.toHaveProperty("token")
    }
    expect(screen.getByText(absolute(A.expires_at))).toBeVisible()
    expect(screen.getByText(absolute(B.expires_at))).toBeVisible()
    expect(screen.queryByText(revoked)).not.toBeInTheDocument()
    noReveal()
    expect(h.methods()).toEqual(method === "GET" ? ["GET", "GET"] : ["GET", method, "GET"])
    h.noLeak()
  })

  it("shows the actual key after strict mode effect replay", async () => {
    const h = harness()
    const write = clipboard(() => Promise.resolve())
    const discarded = h.hold()
    const active = h.hold()
    history.replaceState(null, "", "/profile")
    render(
      <StrictMode>
        <QueryClientProvider client={h.client}>
          <BrowserRouter>{h.routes(identity)}</BrowserRouter>
        </QueryClientProvider>
      </StrictMode>,
    )
    expect(h.methods()).toEqual(["GET", "GET"])
    expect(h.fetch.mock.calls[0]?.[1]?.signal?.aborted).toBe(true)
    await settle(active, json([A]))
    await settle(discarded, json([]))
    expect(rowButton(1)).toBeVisible()
    expect(h.methods()).toEqual(["GET", "GET"])
    const post = h.hold()
    await press(createLabel)
    await settle(post, json(issued, 201))
    const field = visibleField()
    expect(screen.getByText(`Expires ${absolute(B.expires_at)}`)).toBeVisible()
    expect(screen.getByRole("heading", { name: "Copy your key now" })).toHaveFocus()
    expect(h.methods()).toEqual(["GET", "GET", "POST"])
    await press("Copy key")
    expect(write).toHaveBeenCalledExactlyOnceWith(SECRET)
    h.noLeak()
    h.answer([B, A])
    act(() => {
      button("Done").click()
      clearedField(field)
    })
    await act(async () => {})
    noReveal()
    h.noLeak()
  })

  it.each(["Done", "Escape", "unmount", "failed refresh", "malformed response"] as const)(
    "disposes the issued response and every dismissed field (%s)",
    async (exit) => {
      const h = harness()
      const keys = keyboard()
      const write = clipboard(() => Promise.resolve())
      h.answer([])
      const post = h.hold()
      const ui = await h.mount()
      await press(createLabel)
      if (exit === "malformed response") {
        const invalid = { ...issued, expires_at: "invalid" }
        h.answer([])
        await settle(post, retainedAnswer(invalid))
        expect(screen.getByText(uncertain)).toBeVisible()
        expect(invalid).not.toHaveProperty("token")
        noReveal()
        h.noLeak()
        return
      }

      const parsed = { ...issued }
      await settle(post, retainedAnswer(parsed))
      const field = visibleField()
      const copy = savedCopy()
      expect(parsed).not.toHaveProperty("token")
      h.noLeak()
      if (exit === "unmount") {
        ui.unmount()
      } else {
        if (exit === "failed refresh") h.fail()
        else h.answer([B])
        if (exit === "Escape") {
          button("Done").focus()
          await keys.keyboard("{Escape}")
        } else {
          await press("Done")
        }
      }

      clearedField(field)
      act(copy)
      expect(write).not.toHaveBeenCalled()
      noReveal()
      if (exit === "failed refresh") expect(screen.getByRole("alert")).toHaveTextContent(loadFailed)
      h.noLeak()
    },
  )

  it.each(["revealed", "copy pending", "create pending", "revoke pending"] as const)(
    "clears the key before pagehide returns (%s)",
    async (phase) => {
      const h = harness()
      const delivery = deferred<void>()
      const write = clipboard(() => delivery.promise)
      h.answer([A])
      const request = h.hold()
      await h.mount()
      if (phase === "revoke pending") {
        await pressRow(1)
        await press("Revoke")
      } else {
        await press(createLabel)
      }

      let field: HTMLTextAreaElement | undefined
      let copy: (() => void) | undefined
      if (phase === "revealed" || phase === "copy pending") {
        await settle(request, json(issued, 201))
        field = visibleField()
        copy = savedCopy()
        if (phase === "copy pending") await press("Copy key")
      }

      act(() => {
        window.dispatchEvent(new Event("pagehide"))
        if (field) clearedField(field)
        noReveal()
        copy?.()
        expect(write).toHaveBeenCalledTimes(phase === "copy pending" ? 1 : 0)
      })
      expect(h.methods()).toEqual(phase === "revoke pending" ? ["GET", "DELETE"] : ["GET", "POST"])
      h.noLeak()

      h.answer([B, A])
      act(() => {
        window.dispatchEvent(new Event("pageshow"))
        window.dispatchEvent(new Event("pageshow"))
      })
      await act(async () => {})
      expect(rowButton(2)).toBeVisible()
      if (phase === "create pending") {
        expect(screen.getByText(uncertain)).toBeVisible()
        const parsed = { ...issued }
        await settle(request, retainedAnswer(parsed))
        expect(parsed).not.toHaveProperty("token")
      } else if (phase === "revoke pending") {
        expect(screen.getByText(revokeUnknown)).toBeVisible()
        await settle(request, json({ ok: true }))
        expect(screen.queryByText(revoked)).not.toBeInTheDocument()
      } else if (phase === "copy pending") {
        await act(async () => { delivery.resolve(undefined) })
        expect(screen.queryByText("Key copied.")).not.toBeInTheDocument()
      }
      expect(h.methods()).toEqual(phase === "revoke pending" ? ["GET", "DELETE", "GET"] : ["GET", "POST", "GET"])
      noReveal()
      if (field) clearedField(field)
      h.noLeak()
    },
  )

  it.each(["combined events", "visibility alone"] as const)(
    "clears on document hiding and restores only once (%s)",
    async (mode) => {
      const h = harness()
      const write = clipboard(() => Promise.resolve())
      h.answer([])
      h.answer(issued, 201)
      await h.mount()
      await press(createLabel)
      const field = visibleField()
      const copy = savedCopy()
      let visibility: DocumentVisibilityState = "hidden"
      Object.defineProperty(document, "visibilityState", { configurable: true, get: () => visibility })
      act(() => {
        document.dispatchEvent(new Event("visibilitychange"))
        clearedField(field)
        noReveal()
        copy()
        expect(write).not.toHaveBeenCalled()
      })

      if (mode === "combined events") {
        act(() => {
          window.dispatchEvent(new Event("pagehide"))
          window.dispatchEvent(new Event("pageshow"))
        })
      }
      expect(h.methods()).toEqual(["GET", "POST"])
      h.noLeak()
      h.answer([B])
      visibility = "visible"
      act(() => {
        document.dispatchEvent(new Event("visibilitychange"))
        document.dispatchEvent(new Event("visibilitychange"))
      })
      await act(async () => {})
      expect(h.methods()).toEqual(["GET", "POST", "GET"])
      expect(rowButton(1)).toBeVisible()
      clearedField(field)
      noReveal()
      h.noLeak()
    },
  )

  it("cannot copy a previous key during a second creation", async () => {
    const h = harness()
    const write = clipboard(() => Promise.resolve())
    h.answer([])
    h.answer(issued, 201)
    h.answer([B])
    await h.mount()
    await press(createLabel)
    const previous = visibleField()
    const stale = savedCopy()
    await press("Done")
    clearedField(previous)
    h.noLeak()

    h.answer(secondIssue, 201)
    await press(createLabel)
    const current = screen.getByRole<HTMLTextAreaElement>("textbox", { name: "Company-data key" })
    expect(current).toHaveValue(secondIssue.token)
    act(stale)
    expect(write).not.toHaveBeenCalled()
    clearedField(previous)
    await press("Copy key")
    expect(write).toHaveBeenCalledExactlyOnceWith(secondIssue.token)
    h.noLeak()

    h.answer([C, B])
    await press("Done")
    clearedField(current)
    h.answer({ ok: true })
    h.answer([C])
    await pressRow(2)
    clearedField(previous)
    clearedField(current)
    await press("Revoke")
    expect(screen.getByText(revoked)).toBeVisible()
    clearedField(previous)
    clearedField(current)
    const refusal = json({ detail: SECRET }, 422)
    const body = deferred<unknown>()
    const readBody = vi.spyOn(refusal, "json").mockReturnValue(body.promise)
    h.queue.push(() => refusal)
    await press(createLabel)
    expect(readBody, "definite 422 requires no body").not.toHaveBeenCalled()
    expect(screen.getByText("Your key couldn’t be created. Try again later.")).toBeVisible()
    clearedField(previous)
    clearedField(current)
    noReveal()
    h.noLeak()
  })

  it.each(refusals.flatMap((refusal) => [
    { ...refusal, outcome: "success" },
    { ...refusal, outcome: "already gone" },
    { ...refusal, outcome: "uncertain" },
    { ...refusal, outcome: "failed recovery" },
  ]))("keeps a creation refusal through every revoke transition ($name, $outcome)", async ({ status, detail, text, outcome }) => {
    const h = harness()
    const keys = keyboard()
    h.answer([B, A])
    h.answer({ detail }, status)
    await h.mount()
    await press(createLabel)

    function retained() {
      expect(screen.getByText(text, { exact: true })).toBeVisible()
      noButton(createLabel)
      h.noLeak()
    }

    retained()
    await pressRow(2)
    retained()
    await press("Cancel")
    expect(rowButton(2)).toHaveFocus()
    retained()
    await pressRow(2)
    await keys.keyboard("{Escape}")
    expect(rowButton(2)).toHaveFocus()
    retained()

    const remove = h.hold()
    const refresh = h.hold()
    await pressRow(2)
    await press("Revoke")
    expect(screen.getByText("Revoking your key…")).toBeVisible()
    retained()

    const response = outcome === "success" ? json({ ok: true }) :
      outcome === "already gone" ? fixed404() : json({}, 503)
    await settle(remove, response)
    expect(screen.getByText("Checking your keys…")).toBeVisible()
    retained()
    const rows = outcome === "uncertain" ? [B, A] : [B]
    await settle(refresh, outcome === "failed recovery" ? json({}, 503) : json(rows))
    retained()
    if (outcome === "failed recovery") {
      expect(screen.getByRole("alert")).toHaveTextContent(loadFailed)
      noWrites()
      h.answer({}, 503)
      await press("Try again")
      retained()
    } else {
      expect(rowButton(1)).toBeVisible()
    }
    h.answer(rows)
    await press("Try again")
    expect(screen.queryByText(text, { exact: true })).not.toBeInTheDocument()
    expect(button(createLabel)).toBeVisible()
    expect(rowButton(1)).toBeVisible()
    expect(h.methods().filter((method) => method === "POST")).toHaveLength(1)
    h.noLeak()
  })

  it.each([
    "confirm", "cancel", "Escape", "revoke", "expiry", "eligibility",
    "failed refresh", "uncertain revoke then absence", "uncertain revoke then retry",
  ] as const)("keeps uncertainty through confirmation and unrelated actions (%s)", async (transition) => {
    const h = harness()
    const keys = keyboard()
    const revokeRisk = transition.startsWith("uncertain revoke")
    h.answer([B, A])
    h.fail()
    h.answer([B, A])
    const ui = await h.mount()

    async function confirmA() {
      await pressRow(2)
      expect(screen.getByRole("heading", { name: "Revoke this company-data key?" })).toBeVisible()
    }

    if (revokeRisk) {
      await confirmA()
      await press("Revoke")
      expect(screen.getByText(revokeUnknown)).toBeVisible()
      expect(rowButton(2)).toBeVisible()
      await pressRow(1)
      expect(screen.getByText(revokeUnknown)).toBeVisible()
      await press("Cancel")
      expect(screen.getByText(revokeUnknown)).toBeVisible()
      h.answer({ ok: true })
      h.answer([A])
      await pressRow(1)
      await press("Revoke")
      expect(screen.getByText(revokeUnknown)).toBeVisible()
      expect(screen.getByText(revoked)).toBeVisible()
      const rows = transition === "uncertain revoke then absence" ? [B] : [A]
      h.answer(rows)
      if (transition === "uncertain revoke then retry") {
        await press("Try again")
        expect(rowButton(1)).toBeVisible()
      } else {
        ui.update({ ...identity, canCreate: false })
        await act(async () => {})
        expect(screen.getByText(absolute(B.expires_at))).toBeVisible()
      }
      expect(screen.queryByText(revokeUnknown)).not.toBeInTheDocument()
    } else {
      await press(createLabel)
      expect(screen.getByText(uncertain)).toBeVisible()
      await confirmA()
      expect(screen.getByText(uncertain)).toBeVisible()

      switch (transition) {
        case "cancel": await press("Cancel"); break
        case "Escape": await keys.keyboard("{Escape}"); break
        case "revoke":
          h.answer({ ok: true })
          h.answer([B])
          await press("Revoke")
          expect(screen.getByText(revoked)).toBeVisible()
          break
        case "expiry":
          await tick(Date.parse("2026-01-31T00:00:00Z") - Date.now())
          expect(screen.getByText(gone)).toBeVisible()
          expect(heading()).toHaveFocus()
          break
        case "eligibility":
          h.answer([B, A])
          ui.update({ ...identity, canCreate: false })
          await act(async () => {})
          expect(screen.getByText(unavailable)).toBeVisible()
          break
        case "failed refresh":
          h.answer({ ok: true })
          h.fail()
          await press("Revoke")
          expect(screen.getByRole("alert")).toHaveTextContent(loadFailed)
          noWrites()
          break
      }

      expect(screen.getByText(uncertain)).toBeVisible()
      expect(h.methods().filter((method) => method === "POST")).toHaveLength(1)
    }

    h.noLeak()
  })

  it.each([
    ...(["GET", "POST", "DELETE"] as const).flatMap((method) => [
      { method, name: "suspension", detail: "This account is suspended.", text: "This account is suspended." },
      { method, name: "workspace departure", detail: "You're no longer in this workspace.", text: "You're no longer in this workspace." },
    ]),
    { method: "GET", name: "other 403", detail: SECRET, text: access },
    { method: "DELETE", name: "other 403", detail: SECRET, text: access },
    ...(["GET", "POST", "DELETE"] as const).map((method) => ({
      method,
      name: "stalled body",
      detail: SECRET,
      text: access,
    })),
    ...[
      "rejected body",
      "invalid JSON",
      "null body",
      "missing detail",
      "non-string detail",
      "blank detail",
    ].map((name) => ({
      method: "POST",
      name,
      detail: SECRET,
      text: access,
    })),
  ].flatMap((refusal) => [
    { ...refusal, next: "sign in" },
    { ...refusal, next: "refresh" },
  ]))("distinguishes session and management refusals on every verb ($method, $name, $next)", async ({
    method, name, detail, text, next,
  }) => {
    const h = harness()
    if (method !== "GET") h.answer([A])
    const body = deferred<unknown>()
    const response = json({ detail }, 403)
    switch (name) {
      case "stalled body":
        vi.spyOn(response, "json").mockReturnValue(body.promise)
        break
      case "rejected body":
        vi.spyOn(response, "json").mockRejectedValue(new TypeError(SECRET))
        break
      case "invalid JSON":
        vi.spyOn(response, "json").mockRejectedValue(new SyntaxError(SECRET))
        break
      case "null body":
        vi.spyOn(response, "json").mockResolvedValue(null)
        break
      case "missing detail":
        vi.spyOn(response, "json").mockResolvedValue({})
        break
      case "non-string detail":
        vi.spyOn(response, "json").mockResolvedValue({ detail: [SECRET] })
        break
      case "blank detail":
        vi.spyOn(response, "json").mockResolvedValue({ detail: " \t " })
        break
    }
    h.queue.push(() => response)
    await h.mount({ ...identity, canCreate: method === "POST" })
    if (method === "POST") await press(createLabel)
    if (method === "DELETE") {
      await pressRow(1)
      await press("Revoke")
    }
    const before = method === "GET" ? ["GET"] : ["GET", method]
    if (name === "stalled body") {
      const signal = h.fetch.mock.lastCall?.[1]?.signal
      await tick(29_999)
      expect(signal?.aborted).toBe(false)
      noWrites()
      expect(h.methods()).toEqual(before)
      await tick(1)
      expect(signal?.aborted).toBe(true)
    }
    expect(screen.queryByText(text, { exact: true })).toBeVisible()
    expect(h.methods()).toEqual(before)
    expect(button(signIn)).toBeVisible()
    if (name === "stalled body") {
      await act(async () => {
        body.resolve({ detail: "This account is suspended." })
      })
      expect(screen.getByText(access, { exact: true })).toBeVisible()
      expect(screen.queryByText("This account is suspended.")).not.toBeInTheDocument()
      expect(h.methods()).toEqual(before)
    }
    expect(screen.queryByRole("group")).not.toBeInTheDocument()
    noWrites()
    noReveal()
    h.noLeak()

    h.answer({}, 503)
    await press("Try again")
    expect(h.methods()).toEqual([...before, "GET"])
    expect(screen.getByText(text, { exact: true })).toBeVisible()
    expect(screen.getByRole("alert")).toHaveTextContent(loadFailed)
    noWrites()
    h.noLeak()

    if (next === "sign in") {
      // A repeated refusal restores the sign-in action after the failed read.
      h.answer({ detail }, 403)
      await press("Try again")
      await press(signIn)
      expectSignIn()
    } else {
      h.answer([A])
      await press("Try again")
      expect(screen.queryByText(text, { exact: true })).not.toBeInTheDocument()
      expect(rowButton(1)).toBeVisible()
      if (method === "POST") expect(button(createLabel)).toBeVisible()
      else noButton(createLabel)
    }
    expect(h.methods()).toEqual([...before, "GET", "GET"])
    h.noLeak()
  })

  it.each([
    { exit: "Done", result: "resolve" },
    { exit: "Done", result: "reject" },
    { exit: "expiry", result: "resolve" },
    { exit: "expiry", result: "reject" },
    { exit: "replacement", result: "resolve" },
    { exit: "replacement", result: "reject" },
  ])("cannot use a stale callback during or after a pending copy ($exit, $result)", async ({ exit, result }) => {
    const h = harness()
    const delivery = deferred<void>()
    const write = clipboard(() => delivery.promise)
    h.answer([])
    h.answer(issued, 201)
    await h.mount()
    await press(createLabel)
    const old = visibleField()
    const copy = savedCopy()
    await press("Copy key")
    act(() => {
      copy()
      copy()
    })
    expect(write).toHaveBeenCalledExactlyOnceWith(SECRET)
    expect(button("Copy key")).toBeDisabled()
    h.answer([B])
    if (exit === "expiry") await tick(Date.parse("2026-02-01T00:00:00Z") - Date.now())
    else await press("Done")
    clearedField(old)
    act(copy)
    expect(write).toHaveBeenCalledTimes(1)
    noReveal()

    if (exit === "replacement") {
      h.answer(secondIssue, 201)
      await press(createLabel)
      expect(screen.getByRole("textbox", { name: "Company-data key" })).toHaveValue(secondIssue.token)
      act(copy)
      expect(write).toHaveBeenCalledTimes(1)
    }

    const focused = document.activeElement
    await act(async () => {
      if (result === "resolve") delivery.resolve(undefined)
      else delivery.reject(new Error(SECRET))
    })
    expect(screen.queryByText("Key copied.")).not.toBeInTheDocument()
    expect(screen.queryByText("Select the key and copy it manually.")).not.toBeInTheDocument()
    expect(document.activeElement).toBe(focused)
    clearedField(old)
    h.noLeak()
  })

  it.each(["ready", "confirmation", "reveal", "held POST", "held DELETE"] as const)(
    "invalidates writes when creation eligibility changes (%s)",
    async (phase) => {
      const h = harness()
      const write = clipboard(() => Promise.resolve())
      h.answer([A])
      const ui = await h.mount()
      let issuedField: HTMLTextAreaElement | undefined
      let copy: (() => void) | undefined
      let outstanding: InFlight | undefined
      let signal: AbortSignal | null | undefined

      if (phase === "confirmation") {
        await pressRow(1)
        expect(button("Cancel")).toHaveFocus()
      } else if (phase === "reveal") {
        h.answer(issued, 201)
        await press(createLabel)
        issuedField = visibleField()
        copy = savedCopy()
      } else if (phase === "held POST" || phase === "held DELETE") {
        outstanding = h.hold()
        if (phase === "held POST") {
          await press(createLabel)
          expect(screen.getByText("Creating your key…")).toBeVisible()
        } else {
          await pressRow(1)
          await press("Revoke")
          expect(screen.getByText("Revoking your key…")).toBeVisible()
        }
        signal = h.fetch.mock.lastCall?.[1]?.signal
      } else {
        expect(button(createLabel)).toBeVisible()
      }

      const inventory = h.hold()
      ui.update({ ...identity, canCreate: false })
      if (issuedField && copy) {
        clearedField(issuedField)
        act(copy)
        expect(write).not.toHaveBeenCalled()
      }
      if (outstanding) expect(signal?.aborted).toBe(true)
      noReveal()
      noWrites()
      expect(h.fetch.mock.lastCall?.[1]?.method).toBe("GET")
      await settle(inventory, json([A]))
      expect(screen.getByText(unavailable)).toBeVisible()
      expect(rowButton(1)).toBeVisible()
      noButton(createLabel)

      if (outstanding) {
        const parsed = { ...issued }
        await settle(outstanding, phase === "held POST" ? retainedAnswer(parsed) : json({ ok: true }))
        if (phase === "held POST") {
          expect(parsed).not.toHaveProperty("token")
          expect(screen.getByText(uncertain)).toBeVisible()
        } else {
          expect(screen.getByText(revokeUnknown)).toBeVisible()
          expect(screen.queryByText(revoked)).not.toBeInTheDocument()
        }
      }
      noReveal()
      h.noLeak()

      const enabled = h.hold()
      ui.update(identity)
      noWrites()
      await settle(enabled, json([B, A]))
      expect(rowButton(2)).toBeVisible()
      expect(button(createLabel)).toBeVisible()
      noReveal()
      h.noLeak()
    },
  )

  it.each([
    { name: "malformed JSON", response: () => new Response("{", { status: 404 }), expected: revokeUnknown },
    { name: "unknown detail", response: () => json({ detail: "Unknown" }, 404), expected: revokeUnknown },
    { name: "sensitive detail", response: () => json({ detail: SECRET }, 404), expected: revokeUnknown },
    { name: "fixed route detail", response: fixed404, expected: gone },
  ])("does not call an arbitrary 404 a completed revoke ($name)", async ({ response, expected }) => {
    const h = harness()
    h.answer([A])
    h.queue.push(response)
    h.answer(expected === gone ? [] : [A])
    await h.mount()
    await pressRow(1)
    await press("Revoke")
    expect(screen.getByText(expected, { exact: true })).toBeVisible()
    expect(screen.queryByText(expected === gone ? revokeUnknown : gone)).not.toBeInTheDocument()
    expect(screen.queryByText(revoked)).not.toBeInTheDocument()
    expect(h.methods()).toEqual(["GET", "DELETE", "GET"])
    h.noLeak()
  })
})

it("production entry points cannot import company keys", () => {
  const sources = import.meta.glob<string>(
    [
      "/index.html",
      "/src/**/*.{ts,tsx,js,jsx,mts,mjs,cts,cjs,html}",
      "!/src/**/*.test.{ts,tsx,js,jsx,mts,mjs,cts,cjs}",
      "!/src/**/*.spec.{ts,tsx,js,jsx,mts,mjs,cts,cjs}",
      "!/src/test/**",
      "!/src/mock/**",
    ],
    { eager: true, query: "?raw", import: "default" },
  )

  const target = "/src/pages/CompanyDataKeys.tsx"
  expect(sources[target]).toContain("export function CompanyDataKeys")
  expect(sources["/index.html"]).toContain("/src/main.tsx")
  expect(sources["/src/main.tsx"]).toContain("import App")
  expect(sources["/src/App.tsx"]).toContain("ProfilePage")
  expect(sources["/src/pages/Profile.tsx"]).toContain("Access via MCP")

  const callers = Object.entries(sources)
    .filter(([path]) => path !== target)
    .filter(([, source]) =>
      /CompanyDataKeys|\/api\/profile\/personal-keys/.test(source),
    )
    .map(([path]) => path)
    .sort()

  expect(callers).toEqual([])
})

it("checks Model and Reveal declarations and literal token access sites", () => {
  const sources = import.meta.glob<string>(
    "/src/pages/CompanyDataKeys.tsx",
    { eager: true, query: "?raw", import: "default" },
  )
  const source = sources["/src/pages/CompanyDataKeys.tsx"]
  expect(source).toContain("type Model")
  expect(source).toContain("function createSession")
  expect(source).toContain("function Reveal")
  expect(source).toContain("export function CompanyDataKeys")
  const model = source.match(/type Model = \{[\s\S]*?\n\}/)?.[0]
  expect(model).toBeDefined()
  expect(model).not.toMatch(/IssuedKey|\b(?:token|value|defaultValue)\b/)
  const reveal = source.match(/^function Reveal\([\s\S]*?^}$/m)?.[0]
  expect(reveal).toBeDefined()
  expect(reveal).toMatch(
    /^function Reveal\(\{\s*model,\s*session,?\s*\}:\s*\{\s*model: Model\s+session: Session\s*\}\)\s*\{/,
  )
  expect(reveal).not.toMatch(/\.token\b|\b(?:value|defaultValue)\s*=|\b(?:IssuedKey|token)\b/)
  const validation = source.match(/function validIssue\([\s\S]*?\n\}/)?.[0]
  expect(validation).toBeDefined()
  expect(validation?.match(/\.token\b/g)).toEqual([".token", ".token", ".token"])
  const outsideValidation = source.replace(validation ?? "", "")
  expect(outsideValidation.match(/[^\n]*\.token\b[^\n]*/g)?.map((line) => line.trim())).toEqual([
    "if (object(value)) delete value.token",
    "field.value = value.token",
  ])
  expect(source).toContain("navigator.clipboard.writeText(field.value)")
})
