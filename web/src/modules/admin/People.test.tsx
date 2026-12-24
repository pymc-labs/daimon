import { screen } from "@testing-library/react"
import { describe, expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { api } from "@/lib/api"
import { newClient, renderAt } from "@/test/render"
import { People } from "./People"
import type { AdminPerson } from "./types"

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  api: { get: vi.fn(), page: vi.fn() },
}))

const person: AdminPerson = {
  id: "p1", name: "Ann", email: "ann@example.com", role: "member", status: "active",
  groups: [], identities: [], credit: null, last_seen: null,
}

describe("People", () => {
  it("marks the month's spend as an estimate when the route says so", async () => {
    Element.prototype.scrollIntoView = vi.fn()
    const me = { capabilities: ["people.manage", "credits.manage"], workspace: { name: "Workspace" } }
    const answers: Record<string, unknown> = {
      "/api/admin/people/p1": person,
      "/api/credits/spend?by=person&period=this": [{ id: "p1", name: "Ann", turns: 3, usd: 1.5, estimated: true }],
    }
    vi.mocked(api.get).mockImplementation(async (path: string) => answers[path] ?? [])
    vi.mocked(api.page).mockResolvedValue({ rows: [person], next: null })
    const client = newClient()
    client.setQueryData(["me"], me)
    renderAt("/admin/people?person=p1", "/admin/people", <TooltipProvider><People /></TooltipProvider>, client)
    expect(await screen.findByText("$1.50 (estimate), 3 replies")).toBeInTheDocument()
  })
})
