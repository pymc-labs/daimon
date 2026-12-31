import { setupServer } from "msw/node"
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest"

import type { Routine } from "@/modules/routines/types"
import { adminHandlers } from "./admin"
import { roster } from "./agents"
import { channelsHandlers } from "./channels"
import { routineOf, routinesHandlers } from "./routines"
import { PEOPLE, session } from "./world"

vi.mock("./util", async (original) => ({
  ...await original<typeof import("./util")>(),
  wait: async () => {},
}))

const server = setupServer(...routinesHandlers, ...adminHandlers, ...channelsHandlers)
beforeAll(() => server.listen({ onUnhandledRequest: "error" }))
afterEach(() => localStorage.clear())
afterAll(() => server.close())

const as = (role: string) => session.signIn(PEOPLE.find((p) => p.role === role)!.email)
async function send(method: string, path: string, body: object) {
  const res = await fetch(new URL(`/api/routines${path}`, location.href), { method, body: JSON.stringify(body) })
  return { status: res.status, body: await res.json() as Routine & { detail?: string } }
}
const NEW = { cron: "0 9 * * *", timezone: "UTC", message: "post the numbers" }
const PICK_CHANNEL = { status: 422, body: { detail: "Pick a channel from the list." } }

it("chooses a member's agent and refuses another, an empty id included", async () => {
  as("member")
  const chooses = { status: 422, body: { detail: "Daimon now chooses the agent for a new routine. Reload the page and try again." } }
  expect(await send("POST", "", { ...NEW, agent_id: "ag_mmm" })).toEqual(chooses)
  expect(await send("POST", "", { ...NEW, agent_id: "" })).toEqual(chooses)
  const made = await send("POST", "", NEW)
  expect(made).toMatchObject({ status: 200, body: { agent: { id: "ag_default" } } })

  const keeps = { status: 422, body: { detail: "You can't change this routine's agent. Ask an admin." } }
  expect(await send("PATCH", `/${made.body.id}`, { agent_id: "ag_mmm" })).toEqual(keeps)
  expect(await send("PATCH", `/${made.body.id}`, { agent_id: "" })).toEqual(keeps)
  expect((await send("PATCH", `/${made.body.id}`, { agent_id: "ag_default", message: "new" })).body.message).toBe("new")
})

it("gives a member's routine the agent of the place it posts to", async () => {
  as("member")
  const agentAt = async (place: object) => (await send("POST", "", { ...NEW, ...place })).body.agent?.id
  const choose = async (path: string, body: object, method = "PATCH") => {
    const res = await fetch(new URL(path, location.href), { method, body: JSON.stringify(body) })
    expect(res.status).toBe(200)
  }
  expect(await agentAt({ destination: "d_mmm" })).toBe("ag_mmm")
  expect(await agentAt({ destination: "d_pricing" })).toBe("ag_pricing")
  expect([await agentAt({ destination: "d_eng" }), await agentAt({ dm: true }), await agentAt({})]).toEqual(["ag_default", "ag_default", "ag_default"])

  await choose("/api/admin/dm", { default_agent: "MMM Analyst" })
  await choose("/api/admin/settings", { default_agent: "ag_pricing" })
  expect([await agentAt({ dm: true }), await agentAt({})]).toEqual(["ag_mmm", "ag_pricing"])

  as("owner")
  await choose("/api/channel-defaults/agent", { agent: "clv", expected: "default" }, "PUT")
  as("member")
  await choose("/api/admin/dm", { default_agent: null })
  expect([await agentAt({ destination: "d_eng" }), await agentAt({ dm: true })]).toEqual(["ag_mmm", "ag_mmm"])

  const unavailable = { status: 422, body: { detail: "Daimon picks the agent for a routine from where it posts, and that agent isn't available to you here. Ask an admin." } }
  for (const kept of ["ag_review", "ag_sales", "ag_gone"]) {
    await choose("/api/admin/settings", { default_agent: kept })
    expect(await send("POST", "", NEW)).toEqual(unavailable)
  }
})

it("refuses a member when two agents carry the default's name, however capitalised", async () => {
  as("member")
  const dm = async (name: string | null) => {
    const res = await fetch(new URL("/api/admin/dm", location.href), { method: "PATCH", body: JSON.stringify({ default_agent: name }) })
    expect(res.status).toBe(200)
  }
  await dm("MMM Analyst")
  expect((await send("POST", "", { ...NEW, dm: true })).body.agent?.id).toBe("ag_mmm")
  const twin = roster.copy(roster.all().find((r) => r.id === "ag_mmm")!, "mmm analyst", "Mia")
  expect(await send("POST", "", { ...NEW, dm: true })).toEqual({ status: 422, body: { detail: "Daimon picks the agent for a routine from where it posts, and that agent isn't available to you here. Ask an admin." } })
  roster.remove(twin.id)
  await dm(null)
})

it("takes only a listed channel, and changes nothing when it refuses", async () => {
  as("owner")
  const body = { ...NEW, agent_id: "ag_mmm" }
  expect(await send("POST", "", { ...body, destination: "d_promo" })).toEqual(PICK_CHANNEL)
  expect(await send("POST", "", { ...body, destination: "d_promo", dm: true })).toMatchObject({ status: 200, body: { dm: true, destination: null } })

  const { body: made } = await send("POST", "", { ...body, destination: "d_eng" })
  expect(await send("PATCH", `/${made.id}`, { agent_id: "ag_sales", message: "new", destination: "d_promo" })).toEqual(PICK_CHANNEL)
  const both = { status: 422, body: { detail: "clear_destination cannot be combined with a new destination" } }
  expect(await send("PATCH", `/${made.id}`, { message: "new", clear_destination: true, destination: "d_mmm" })).toEqual(both)
  expect(await send("PATCH", `/${made.id}`, { message: "new", clear_destination: true, dm: true })).toEqual(both)
  const kept = await send("PATCH", `/${made.id}`, { name: "Still here" })
  expect(kept.body).toMatchObject({ agent: { id: "ag_mmm" }, message: "post the numbers", destination: { id: "d_eng" } })
})

it("keeps the thread a routine already posts to when the destination is left out", async () => {
  as("owner")
  const stored = routineOf("r2")!
  stored.workflow = null
  const saved = await send("PATCH", "/r2", { message: "new words" })
  expect(saved).toMatchObject({ status: 200, body: { message: "new words", destination: { id: "d_promo", kind: "thread" } } })
  expect(await send("PATCH", "/r2", { destination: "d_promo" })).toEqual(PICK_CHANNEL)
})
