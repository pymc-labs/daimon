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
  id, name, host: `${id}.example.com`, sign_in: "none", changes: "reads", paused: false, status: "ready",
  shares: [], added_by: { id: "p1", name: "Ada" }, mine: true,
})
const list: Connections = { connections: [row("docs", "Docs search"), { ...row("wiki", "Team wiki"), mine: false }], pending: 1, signed_servers: [], door: false, hub_address: "https://daimon.example.com/discord/mcp" }
const request = { id: "r1", kind: "share", connection: { id: "docs", name: "Docs search", host: "docs.example.com" }, agent: null, requested_by: null, created_at: new Date().toISOString(), detail: "Everyone", first_share: false }

function show(capabilities: Capability[], requests: unknown[] = [request], data: Connections = list) {
  Element.prototype.scrollIntoView = () => {}
  vi.mocked(api.get).mockImplementation(async (path: string) =>
    (path === "/api/me" ? { capabilities, workspace: { name: "Acme" } }
      : path.endsWith("/requests") ? requests
        : path.endsWith("/connections") ? data : { servers: [] }) as never)
  renderAt("/integrations/mcp", "/integrations/*", <TooltipProvider><Integrations /></TooltipProvider>)
}

describe("Connections", () => {
  it("shows admins the requests and members only their connections", async () => {
    show(["integrations.view", "integrations.manage", "connections.use"])
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(await screen.findByText("Requests (1)")).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Add connection" })).toBeInTheDocument()
  })

  it("names the agent on a request to share one", async () => {
    show(["integrations.view", "integrations.manage", "connections.use"], [{ ...request, connection: null, agent: { id: "ag1", name: "Research agent" } }])
    expect(await screen.findByText("Research agent")).toBeInTheDocument()
  })

  it("lists connections for a member without the other tabs", async () => {
    show(["connections.use"])
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(screen.queryByText(/Requests/)).not.toBeInTheDocument()
    expect(screen.queryByText("GitHub")).not.toBeInTheDocument()
  })

  it("says Not shared only on a connection the reader manages", async () => {
    show(["connections.use"])
    expect(await screen.findByText("Team wiki")).toBeInTheDocument()
    expect(screen.getAllByText("Not shared")).toHaveLength(1)
  })

  it("shows the address to add to a coding tool only where there is one", async () => {
    show(["connections.use"])
    expect(await screen.findByText("https://daimon.example.com/discord/mcp")).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Copy coding tool address" })).toBeInTheDocument()
  })

  it("shows no address where the hub is not set up", async () => {
    show(["connections.use"], [], { ...list, hub_address: null })
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(screen.queryByRole("button", { name: "Copy coding tool address" })).not.toBeInTheDocument()
  })

  it("keeps the tab as Tool servers with the feature off", async () => {
    show(["integrations.view"])
    expect(await screen.findByRole("link", { name: "Tool servers" })).toBeInTheDocument()
    expect(screen.queryByText("Add connection")).not.toBeInTheDocument()
  })
})
