import { setupServer } from "msw/node"
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest"

import type { Workspace } from "@/lib/types"
import { PLATFORMS } from "@/modules/channels/lib"
import type { DeletePreview } from "@/pages/Profile"
import cases from "./fixtures/delete-place-names.json"
import { profileHandlers } from "./profile"
import { PEOPLE, WORKSPACES, session } from "./world"
import * as world from "./world"

vi.mock("./util", async (original) => ({
  ...await original<typeof import("./util")>(),
  wait: async () => {},
}))

const server = setupServer(...profileHandlers)
const url = new URL("/api/profile/delete", location.href)

beforeAll(() => server.listen({ onUnhandledRequest: "error" }))
afterEach(() => localStorage.clear())
afterAll(() => server.close())

async function read(): Promise<DeletePreview> {
  const response = await fetch(url)
  expect(response.status).toBe(200)
  return await response.json() as DeletePreview
}

it("binds the place, person and ID to the same mock preview", async () => {
  session.signIn(PEOPLE[0]!.email)
  const [first, second] = WORKSPACES
  session.setWorkspace(first!.id)
  const a = await read()
  expect(a.workspace_name).toBe(first!.name)
  expect(a.display_name).toBe(PEOPLE[0]!.name)
  expect(a.place_label).toBe(`${PEOPLE[0]!.identities[0]!.provider_label} server`)
  expect((await read()).account_id).toBe(a.account_id)

  session.setWorkspace(second!.id)
  const b = await read()
  expect(b.workspace_name).toBe(second!.name)
  expect(b.display_name).toBe(a.display_name)
  expect(b.place_label).toBe(
    `${second!.platform[0]!.toUpperCase()}${second!.platform.slice(1)} workspace`,
  )
  expect(b.account_id).not.toBe(a.account_id)
  expect(b.held).toEqual(a.held)
  expect(b.kept).toEqual(a.kept)

  const stale = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ confirm: a.display_name, account_id: a.account_id }),
  })
  expect(stale.status).toBe(403)
  expect(stale.headers.get("X-Daimon-Error")).toBe("stale_delete_preview")
  expect((await read()).account_id).toBe(b.account_id)

  session.signIn(PEOPLE[1]!.email)
  const other = await read()
  expect(other.display_name).toBe(PEOPLE[1]!.name)
  expect(other.workspace_name).toBe(b.workspace_name)
  expect(other.account_id).not.toBe(b.account_id)

  const deleted = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ confirm: other.display_name, account_id: other.account_id }),
  })
  expect(deleted.status).toBe(200)
  expect(await deleted.json()).toEqual({ ok: true, receiver_cleanup_queued: false, warnings: [] })

  session.signOut()
  expect((await fetch(url)).status).toBe(401)
})

it.each(cases)(
  "applies the shared place rule (%s, %j, %j)",
  async (arrangement, nameA, nameB, expectedA, expectedB) => {
    session.signIn(PEOPLE[0]!.email)
    const base = world.me()!
    const original = [...WORKSPACES]
    const first = original[0]!
    const second = original[1]!
    const web = arrangement === "web"
    const different = arrangement === "different"

    const a: Workspace = {
      ...first,
      id: "11111111-0000-4000-8000-000000000001",
      name: nameA!,
      platform: web ? "web" : first.platform,
    }
    const b: Workspace = {
      ...second,
      id: "22222222-0000-4000-8000-000000000002",
      name: nameB!,
      platform: web ? "web" : different ? second.platform : first.platform,
    }
    const labelA = web ? "web app" : `${PLATFORMS[first.platform]} server`
    const labelB = different
      ? `${PLATFORMS[second.platform]} workspace`
      : labelA

    let available = [a, b]
    const current = vi.spyOn(world, "me").mockImplementation(() => ({
      ...base,
      workspace: available.find((w) => w.id === session.workspace())!,
      workspaces: available,
    }))

    try {
      WORKSPACES.splice(0, WORKSPACES.length, a, b)
      session.setWorkspace(a.id)
      const firstAnswer = await read()
      expect(firstAnswer.workspace_name).toBe(expectedA)
      expect(firstAnswer.place_label).toBe(labelA)
      expect(firstAnswer.display_name).toBe(base.name)

      session.setWorkspace(b.id)
      const secondAnswer = await read()
      expect(secondAnswer.workspace_name).toBe(expectedB)
      expect(secondAnswer.place_label).toBe(labelB)
      expect(secondAnswer.display_name).toBe(base.name)
      expect(secondAnswer.account_id).not.toBe(firstAnswer.account_id)
      expect(secondAnswer.held).toEqual(firstAnswer.held)
      expect(secondAnswer.kept).toEqual(firstAnswer.kept)

      session.setWorkspace(a.id)
      expect(await read()).toEqual(firstAnswer)

      if (arrangement === "same" && nameA === "North" && nameB === "North") {
        available = [a]
        expect((await read()).workspace_name).toBe("North")
      }
    } finally {
      current.mockRestore()
      WORKSPACES.splice(0, WORKSPACES.length, ...original)
    }
  },
)
