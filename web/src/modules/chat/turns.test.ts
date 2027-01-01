import { QueryClient } from "@tanstack/react-query"
import { act, renderHook, waitFor } from "@testing-library/react"
import { afterEach, describe, expect, it, vi } from "vitest"

import type { Me } from "@/lib/types"
import { events, json } from "@/test/render"
import type { Msg, SessionDetail } from "./types"
import { answer, hydrate, loadEarlier, send, switchBack, useThread } from "./turns"

const reply = (content: string, extra: Partial<Msg> = {}): Msg => ({ id: "m2", role: "assistant", content, created_at: "2030-01-01T00:00:00Z", ...extra })
const detail = (messages: Msg[], resume_from?: string) => ({ session: { id: "s" }, messages, resume_from }) as unknown as SessionDetail

/** Routes `fetch` by method and path; each route answers in turn, the last one repeats. */
function server(routes: Record<string, (() => Response)[]>) {
  const calls: Record<string, number> = {}
  const f = vi.fn(async (path: string, init?: RequestInit) => {
    const key = `${init?.method ?? "GET"} ${path}`
    const list = routes[key] ?? [() => json({ detail: "Not found" }, 404)]
    const i = calls[key] = (calls[key] ?? -1) + 1
    return list[Math.min(i, list.length - 1)]!()
  })
  vi.stubGlobal("fetch", f)
  return f
}
afterEach(() => vi.unstubAllGlobals())

const user: Msg = { id: "m1", role: "user", content: "hi", created_at: "2030-01-01T00:00:00Z" }

describe("a turn that loses its connection", () => {
  it("shows Reconnecting, re-attaches from the last event and finishes the reply", async () => {
    const qc = new QueryClient()
    const sid = "s-reattach"
    hydrate(sid, { messages: [] })
    const f = server({
      [`POST /api/chat/sessions/${sid}/messages`]: [() => events([{ type: "delta", text: "Hel" }], { drop: true })],
      [`GET /api/chat/sessions/${sid}`]: [() => json(detail([user, reply("Hel", { streaming: true })], "1"))],
      [`GET /api/chat/sessions/${sid}/stream`]: [() => events([{ type: "delta", text: "lo" }, { type: "done", message: reply("Hello") }])],
    })
    const { result } = renderHook(() => useThread(sid))
    void send(qc, sid, "hi")
    await waitFor(() => expect(result.current.reconnecting).toBe(true))
    await waitFor(() => expect(result.current.busy).toBe(false), { timeout: 4000 })
    expect(result.current.reconnecting).toBe(false)
    expect(result.current.messages.at(-1)).toMatchObject({ content: "Hello" })
    const attach = f.mock.calls.find(([p]) => p === `/api/chat/sessions/${sid}/stream`)!
    expect(((attach[1] as RequestInit).headers as Record<string, string>)["Last-Event-ID"]).toBe("1")
  })

  it("does not call a dropped reply stopped when the server still runs it", async () => {
    const qc = new QueryClient()
    const sid = "s-twice"
    hydrate(sid, { messages: [] })
    server({
      [`POST /api/chat/sessions/${sid}/messages`]: [() => events([{ type: "delta", text: "a" }], { drop: true })],
      [`GET /api/chat/sessions/${sid}`]: [() => json(detail([user, reply("a", { streaming: true })], "1"))],
      // The first re-attach drops again; the second finishes.
      [`GET /api/chat/sessions/${sid}/stream`]: [
        () => events([{ type: "delta", text: "b" }], { drop: true }),
        () => events([{ type: "done", message: reply("ab") }]),
      ],
    })
    const { result } = renderHook(() => useThread(sid))
    void send(qc, sid, "hi")
    await waitFor(() => expect(result.current.busy).toBe(true))
    await waitFor(() => expect(result.current.busy).toBe(false), { timeout: 6000 })
    const last = result.current.messages.at(-1)!
    expect(last.content).toBe("ab")
    expect(last.stopped).toBeUndefined()
    expect(last.card).toBeUndefined()
  })

  it("takes the saved reply when the stream is gone for good (404)", async () => {
    const qc = new QueryClient()
    const sid = "s-gone"
    hydrate(sid, { messages: [] })
    server({
      [`POST /api/chat/sessions/${sid}/messages`]: [() => events([{ type: "delta", text: "a" }], { drop: true })],
      [`GET /api/chat/sessions/${sid}`]: [
        () => json(detail([user, reply("a", { streaming: true })], "1")),
        () => json(detail([user, reply("a finished elsewhere")])),
      ],
      [`GET /api/chat/sessions/${sid}/stream`]: [() => json({ detail: "Not found" }, 404)],
    })
    const { result } = renderHook(() => useThread(sid))
    void send(qc, sid, "hi")
    await waitFor(() => expect(result.current.busy).toBe(true))
    await waitFor(() => expect(result.current.busy).toBe(false), { timeout: 4000 })
    expect(result.current.messages.at(-1)).toMatchObject({ content: "a finished elsewhere" })
  })
})

describe("a refused turn", () => {
  it("shows the server's words on the reply", async () => {
    const qc = new QueryClient()
    const sid = "s-refused"
    hydrate(sid, { messages: [] })
    server({ [`POST /api/chat/sessions/${sid}/messages`]: [() => json({ detail: "This agent isn't available to you. Ask an admin." }, 403)] })
    const { result } = renderHook(() => useThread(sid))
    await send(qc, sid, "hi")
    expect(result.current.messages.at(-1)?.card).toMatchObject({ kind: "refusal", body: "This agent isn't available to you. Ask an admin." })
  })

  it("keeps a message that never reached the server and says the connection was lost", async () => {
    const qc = new QueryClient()
    const sid = "s-unsent"
    hydrate(sid, { messages: [] })
    server({
      "POST /api/chat/uploads": [() => { throw new TypeError("Failed to fetch") }],
      [`GET /api/chat/sessions/${sid}`]: [() => json(detail([]))],
    })
    const { result } = renderHook(() => useThread(sid))
    await send(qc, sid, "hi", [new File(["a"], "notes.txt")])
    expect(result.current.messages[0]).toMatchObject({ content: "hi", attachments: [{ name: "notes.txt" }] })
    expect(result.current.messages.at(-1)?.card).toMatchObject({ kind: "refusal", body: "Connection lost." })
  })
})

describe("a message another agent would have to read", () => {
  const card = { id: "c_1", kind: "refusal" as const, title: "Your message wasn't read.", body: "Daimon answers here now.", help: "Send it again to ask Daimon.", action: null }
  const refused = { type: "done", message: reply("", { card }) }
  const cut = () => events([], { drop: true })

  // `saved` is what each read of the chat says, after the message itself.
  it.each<[string, { post: () => Response; saved: [Msg, string?][]; stream?: () => Response }]>([
    ["live", { post: () => events([refused]), saved: [[reply("", { card })]] }],
    ["when the connection dropped and it was refused by then", { post: cut, saved: [[reply("", { card })]] }],
    ["when it is refused on the stream after the reconnect", {
      post: cut, saved: [[reply("", { streaming: true }), "1"], [reply("", { card })]], stream: () => events([refused]),
    }],
    ["when it is refused before the reconnect finds the stream", {
      post: cut, saved: [[reply("", { streaming: true }), "1"], [reply("", { card })]], stream: () => json({ detail: "Nothing is running in this chat." }, 404),
    }],
  ])("stays in the chat under its card %s, and the page asks who answers now", async (how, { post, saved, stream }) => {
    const sid = `s-unread ${how}`
    hydrate(sid, { messages: [user] })
    let posted = user
    const save = () => ({ id: posted.id, role: "user" as const, content: "the prices", created_at: user.created_at, attachments: [{ name: "notes.txt", size: 1 }] })
    const f = server({
      "POST /api/chat/uploads": [() => json({ id: "up_1" })],
      [`POST /api/chat/sessions/${sid}/messages`]: [() => {
        posted = JSON.parse(String(f.mock.calls.at(-1)![1]!.body)) as Msg
        return post()
      }],
      [`GET /api/chat/sessions/${sid}`]: saved.map(([answer, from]) => () => json(detail([user, save(), answer], from))),
      [`GET /api/chat/sessions/${sid}/stream`]: [stream ?? (() => json({ detail: "Not found" }, 404))],
    })
    const qc = new QueryClient()
    const read = vi.spyOn(qc, "invalidateQueries")
    const { result } = renderHook(() => useThread(sid))
    await send(qc, sid, "the prices", [new File(["a"], "notes.txt")], { agent: "ag_w" })
    const seen = () => result.current.messages.map((m) => [m.content, m.attachments?.[0]?.name, m.card?.kind === "refusal" ? `${m.card.title} ${m.card.body} ${m.card.help}` : undefined])
    const shown = [
      ["hi", undefined, undefined],
      ["the prices", "notes.txt", undefined],
      ["", undefined, "Your message wasn't read. Daimon answers here now. Send it again to ask Daimon."],
    ]
    expect(seen()).toEqual(shown)
    expect(read).toHaveBeenCalledWith({ queryKey: ["chat", "session", sid], exact: true })
    act(() => hydrate(sid, detail([user, save(), reply("", { card })])))
    expect(seen(), "after a reload").toEqual(shown)
  })

  it("leaves a message that was not sent on the page, which alone has it", async () => {
    const sid = "s-not-sent"
    hydrate(sid, { messages: [] })
    server({ [`POST /api/chat/sessions/${sid}/messages`]: [() => json({ detail: "This chat has another agent now. Reload the page." }, 409)] })
    const qc = new QueryClient()
    const read = vi.spyOn(qc, "invalidateQueries")
    const { result } = renderHook(() => useThread(sid))
    await send(qc, sid, "the prices")
    expect(result.current.messages[0]).toMatchObject({ content: "the prices" })
    expect(result.current.messages[1]?.card).toMatchObject({ title: "Not sent.", body: "This chat has another agent now. Reload the page." })
    expect(read).not.toHaveBeenCalledWith({ queryKey: ["chat", "session", sid], exact: true })
  })
})

describe("a card answer whose response is lost", () => {
  const card = (state: "pending" | "approved"): Msg => ({ ...user, id: "m0", role: "assistant", content: "", card: { id: "c1", kind: "approval", state, title: "Send it?", details: [], always_allowed: false } })
  const lost = (sid: string, after: Msg[]) => server({
    [`POST /api/chat/sessions/${sid}/cards/c1`]: [() => { throw new TypeError("Failed to fetch") }],
    [`GET /api/chat/sessions/${sid}`]: [() => json(detail(after))],
  })

  it("shows the reply when the server took the answer", async () => {
    const sid = "s-card-took"
    hydrate(sid, { messages: [card("pending")] })
    lost(sid, [card("approved"), reply("Sent.")])
    const { result } = renderHook(() => useThread(sid))
    await answer(new QueryClient(), sid, "c1", { answer: "approve" })
    expect(result.current.messages.at(-1)).toMatchObject({ content: "Sent." })
    expect(result.current.messages.at(-1)?.card).toBeUndefined()
  })

  it("says not sent when the server never got it", async () => {
    const sid = "s-card-lost"
    hydrate(sid, { messages: [card("pending")] })
    lost(sid, [card("pending")])
    const { result } = renderHook(() => useThread(sid))
    await answer(new QueryClient(), sid, "c1", { answer: "approve" })
    expect(result.current.messages.at(-1)?.card).toMatchObject({ kind: "refusal", body: "Connection lost." })
  })
})

describe("the credit meter", () => {
  it("is read from the meter after a reply, without fetching the account again", async () => {
    const qc = new QueryClient()
    qc.setQueryData<Me>(["me"], { credit: { left_usd: 10, total_usd: 20, window: "month", resets_at: null } } as Me)
    const sid = "s-meter"
    hydrate(sid, { messages: [] })
    const f = server({
      [`POST /api/chat/sessions/${sid}/messages`]: [() => events([{ type: "done", message: reply("ok", { cost_usd: 0.25 }) }])],
      "GET /api/credits/meter": [() => json({ left_usd: 9.7, total_usd: 20, window: "month", resets_at: null })],
    })
    await send(qc, sid, "hi")
    await waitFor(() => expect(qc.getQueryData<Me>(["me"])?.credit?.left_usd).toBe(9.7))
    expect(f.mock.calls.some(([p]) => p === "/api/me")).toBe(false)
  })

  it("is read after a reply with no cost too, as an unpriced call still spends", async () => {
    const qc = new QueryClient()
    qc.setQueryData<Me>(["me"], { credit: { left_usd: 10, total_usd: 20, window: "month", resets_at: null } } as Me)
    const sid = "s-unpriced"
    hydrate(sid, { messages: [] })
    server({
      [`POST /api/chat/sessions/${sid}/messages`]: [() => events([{ type: "done", message: reply("ok") }])],
      "GET /api/credits/meter": [() => json({ left_usd: 4, total_usd: 20, window: "month", resets_at: null })],
    })
    await send(qc, sid, "hi")
    await waitFor(() => expect(qc.getQueryData<Me>(["me"])?.credit?.left_usd).toBe(4))
  })
})

describe("earlier messages", () => {
  const msg = (n: number): Msg => ({ id: `m${n}`, role: "user", content: `${n}`, created_at: "2030-01-01T00:00:00Z" })

  it("load in front of the newest page and survive a refetch of it", async () => {
    const sid = "s-earlier"
    hydrate(sid, { messages: [msg(3), msg(4)], next: 3 })
    const f = server({ [`GET /api/chat/sessions/${sid}?before=3`]: [() => json({ session: { id: sid }, messages: [msg(1), msg(2)] })] })
    const { result } = renderHook(() => useThread(sid))
    await loadEarlier(sid)
    expect(result.current.messages.map((m) => m.id)).toEqual(["m1", "m2", "m3", "m4"])
    expect(result.current.next).toBeUndefined()
    hydrate(sid, { messages: [msg(3), msg(4), msg(5)], next: 3 })
    await waitFor(() => expect(result.current.messages.map((m) => m.id)).toEqual(["m1", "m2", "m3", "m4", "m5"]))
    await loadEarlier(sid)
    expect(f).toHaveBeenCalledTimes(1)
  })
})

it.each([
  ["a denied call", { answer: "deny" }, { id: "c1", kind: "approval", title: "Delete it", state: "pending" }, { state: "denied" }],
  ["a skipped key", { answer: "skip" }, { id: "c1", kind: "credential", title: "A key", state: "pending" }, { state: "skipped" }],
])("keeps the name a reply was shown under after %s, whoever answers now", async (_, a, card, settled) => {
  const sid = `s-named-${a.answer}`
  hydrate(sid, { messages: [reply("", { card: card as never, agent: "Scout" })] })
  const answered = { type: "settled", message: reply("", { card: { ...card, ...settled } as never }) }
  server({ [`POST /api/chat/sessions/${sid}/cards/c1`]: [() => json(answered)] })
  await answer(new QueryClient(), sid, "c1", a as never)
  const { result } = renderHook(() => useThread(sid))
  expect(result.current.messages.map((m) => [m.agent, (m.card as { state?: string }).state])).toEqual([["Scout", settled.state]])
})

it("names the live reply's writer as soon as the stream does", async () => {
  const sid = "s-writer"
  hydrate(sid, { messages: [] })
  const done = { type: "done", message: reply("Hi", { agent: "Scout" }) }
  server({ [`POST /api/chat/sessions/${sid}/messages`]: [() => events([{ type: "agent", name: "Scout" }, { type: "delta", text: "H" }, done])] })
  const live: (string | undefined)[] = []
  renderHook(() => {
    const last = useThread(sid).messages.at(-1)
    if (last?.streaming && last.content) live.push(last.agent)
  })
  await send(new QueryClient(), sid, "hi")
  expect(new Set(live)).toEqual(new Set(["Scout"]))
})

it("switches back the agent its card is about, and reads the chat again when it was refused", async () => {
  const sid = "s-back"
  const refusal = "This changed since you looked. Try again."
  const f = server({ [`POST /api/chat/sessions/${sid}/switch-back`]: [() => json({ detail: refusal }, 409)] })
  const qc = new QueryClient()
  const refetched = vi.spyOn(qc, "invalidateQueries")
  await expect(switchBack(qc, sid, "ag_card")).rejects.toThrow(refusal)
  expect(JSON.parse(String(f.mock.calls[0]![1]!.body))).toEqual({ agent_id: "ag_card" })
  expect(refetched).toHaveBeenCalledWith({ queryKey: ["chat", "session", sid] })
})
