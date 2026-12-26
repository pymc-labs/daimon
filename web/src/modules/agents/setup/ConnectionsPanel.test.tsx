import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { MemoryRouter } from "react-router"
import { beforeEach, describe, expect, it, vi } from "vitest"

import { ApiError, api } from "@/lib/api"
import type { Agent, AgentConfig } from "../types"
import { ConnectionsPanel } from "./ConnectionsPanel"

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  api: { get: vi.fn(), put: vi.fn() },
}))
vi.mock("@/lib/hooks", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/hooks")>()), useCan: () => () => true }))

const agent = { id: "ag_w", nodes: [] } as unknown as Agent
const schema = {
  key: "agent_connections", name: "Connections for this agent", category: "capabilities", categoryName: "Capabilities",
  values: [{ value: "on", label: "On" }, { value: "ask", label: "Ask first" }, { value: "off", label: "Blocked" }],
  default: "ask", tiers: ["agent"], lockable: [], platforms: [], threadAnyone: false, native: false, doc: "",
}
const view = (value: string, extra: object = {}) => ({
  key: "agent_connections", tiers: [{ tier: "agent", value: "default", locked: false, text: "default" }], value, source: "default", locked: false, unavailable: null, summary: value, ...extra,
})
const serve = (value: string, serverAdmin: boolean, extra: object = {}) =>
  vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/api/features/schema" ? [schema] : { platform: "discord", features: [view(value, extra)], server_admin: serverAdmin }) as never)
const show = (ro = false) => {
  const select = vi.fn()
  render(
    <QueryClientProvider client={new QueryClient()}><MemoryRouter>
      <ConnectionsPanel node="connections" agent={agent} config={agent as unknown as AgentConfig} ro={ro} changed={new Set()} update={vi.fn()} select={select} />
    </MemoryRouter></QueryClientProvider>,
  )
  return select
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
})

describe("ConnectionsPanel", () => {
  it("offers all three to a server admin and saves the pick at the agent", async () => {
    serve("ask", true)
    vi.mocked(api.put).mockResolvedValue(view("on"))
    show()
    expect(await screen.findByRole("radio", { name: "Ask first" })).toBeChecked()
    await userEvent.click(screen.getByRole("radio", { name: "On" }))
    expect(api.put).toHaveBeenCalledWith("/api/features?agent=ag_w", { key: "agent_connections", tier: "agent", value: "on", locked: false, expected: "default" })
    expect(await screen.findByText("Saved as On")).toBeInTheDocument()
  })

  it("does not offer On to someone who may not pick it", async () => {
    serve("ask", false)
    show()
    expect(await screen.findByRole("radio", { name: "Ask first" })).toBeInTheDocument()
    expect(screen.getByRole("radio", { name: "Blocked" })).toBeInTheDocument()
    expect(screen.queryByRole("radio", { name: "On" })).toBeNull()
  })

  it("shows an On that was set, without letting a non-admin pick it again", async () => {
    serve("on", false)
    show()
    expect(await screen.findByRole("radio", { name: "On" })).toBeDisabled()
  })

  it("names who can help when the save is refused", async () => {
    serve("ask", true)
    vi.mocked(api.put).mockRejectedValue(new ApiError(403, "Only a server admin can set Connections for this agent to On. Ask a server admin."))
    show()
    await userEvent.click(await screen.findByRole("radio", { name: "On" }))
    expect(await screen.findByRole("alert")).toHaveTextContent("Ask a server admin.")
    expect(screen.getByRole("radio", { name: "Ask first" })).toBeChecked()
  })

  it("shows the value only to a viewer, and the reason when the feature is off", async () => {
    serve("off", true)
    show(true)
    expect(await screen.findByText("Blocked")).toBeInTheDocument()
    expect(screen.queryByRole("radio")).toBeNull()
  })

  it("says when connections are not available", async () => {
    serve("ask", true, { unavailable: "Connections are off. Ask a server admin." })
    show()
    expect(await screen.findByText("Connections are off. Ask a server admin.")).toBeInTheDocument()
    expect(screen.queryByRole("radio")).toBeNull()
  })

  it("links to the Connections page and the tool rules", async () => {
    serve("ask", true)
    const select = show()
    expect(await screen.findByRole("link", { name: "Connections page" })).toHaveAttribute("href", "/integrations/connections")
    await userEvent.click(screen.getByRole("button", { name: "Tool rules" }))
    expect(select).toHaveBeenCalledWith("tools")
  })
})
