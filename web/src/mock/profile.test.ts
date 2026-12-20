import { setupServer } from "msw/node"
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest"

import type { DeletePreview } from "@/pages/Profile"
import { profileHandlers } from "./profile"
import { PEOPLE, WORKSPACES, session } from "./world"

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

  session.signOut()
  expect((await fetch(url)).status).toBe(401)
})
