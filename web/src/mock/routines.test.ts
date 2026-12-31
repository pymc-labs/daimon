import { setupServer } from "msw/node"
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest"

import type { Routine } from "@/modules/routines/types"
import { routineOf, routinesHandlers } from "./routines"
import { PEOPLE, session } from "./world"

vi.mock("./util", async (original) => ({
  ...await original<typeof import("./util")>(),
  wait: async () => {},
}))

const server = setupServer(...routinesHandlers)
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
  const chooses = { status: 422, body: { detail: "Daimon chooses the agent for a new routine. Leave the agent out and try again." } }
  expect(await send("POST", "", { ...NEW, agent_id: "ag_mmm" })).toEqual(chooses)
  expect(await send("POST", "", { ...NEW, agent_id: "" })).toEqual(chooses)
  const made = await send("POST", "", NEW)
  expect(made).toMatchObject({ status: 200, body: { agent: { id: "ag_default" } } })

  const keeps = { status: 422, body: { detail: "You can't change this routine's agent. Ask an admin." } }
  expect(await send("PATCH", `/${made.body.id}`, { agent_id: "ag_mmm" })).toEqual(keeps)
  expect(await send("PATCH", `/${made.body.id}`, { agent_id: "" })).toEqual(keeps)
  expect((await send("PATCH", `/${made.body.id}`, { agent_id: "ag_default", message: "new" })).body.message).toBe("new")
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
