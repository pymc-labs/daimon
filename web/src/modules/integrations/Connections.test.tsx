import { screen } from "@testing-library/react"
import { describe, expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { api } from "@/lib/api"
import type { Capability } from "@/lib/types"
import { renderAt } from "@/test/render"
import { Integrations } from "./Integrations"
import type { Connections, ConnectionRow } from "./types"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn() } }))

const row = (id: string, name: string): ConnectionRow => ({
  id, name, url: `https://${id}.example.com/mcp`, sign_in: "none", changes: "reads", paused: false, status: "ready",
  shares: [], added_by: { id: "p1", name: "Ada" }, mine: true,
})
const list: Connections = { connections: [row("docs", "Docs search")], pending: 1, signed_servers: [] }
const request = { id: "r1", kind: "share", connection: { id: "docs", name: "Docs search", url: "" }, requested_by: null, created_at: new Date().toISOString(), detail: "Everyone", first_share: false }

function show(capabilities: Capability[]) {
  Element.prototype.scrollIntoView = () => {}
  vi.mocked(api.get).mockImplementation(async (path: string) =>
    (path === "/api/me" ? { capabilities, workspace: { name: "Acme" } }
      : path.endsWith("/requests") ? [request]
        : path.endsWith("/connections") ? list : { servers: [] }) as never)
  renderAt("/integrations/mcp", "/integrations/*", <TooltipProvider><Integrations /></TooltipProvider>)
}

describe("Connections", () => {
  it("shows admins the requests and members only their connections", async () => {
    show(["integrations.view", "integrations.manage", "connections.use"])
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(await screen.findByText("Requests (1)")).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Add connection" })).toBeInTheDocument()
  })

  it("lists connections for a member without the other tabs", async () => {
    show(["connections.use"])
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(screen.queryByText(/Requests/)).not.toBeInTheDocument()
    expect(screen.queryByText("GitHub")).not.toBeInTheDocument()
  })

  it("keeps the tab as Tool servers with the feature off", async () => {
    show(["integrations.view"])
    expect(await screen.findByRole("link", { name: "Tool servers" })).toBeInTheDocument()
    expect(screen.queryByText("Add connection")).not.toBeInTheDocument()
  })
})
