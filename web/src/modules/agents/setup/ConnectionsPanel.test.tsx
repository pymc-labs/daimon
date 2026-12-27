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
  values: [{ value: "on", label: "On" }, { value: "off", label: "Off" }],
  default: "on", tiers: ["agent"], lockable: [], platforms: [], threadAnyone: false, native: false, doc: "",
}
const view = (value: string, extra: object = {}) => ({
  key: "agent_connections", tiers: [{ tier: "agent", value: "default", locked: false, text: "default" }], value, source: "default", locked: false, unavailable: null, summary: value, ...extra,
})
const serve = (value: string, extra: object = {}) =>
  vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/api/features/schema" ? [schema] : { platform: "discord", features: [view(value, extra)] }) as never)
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
  it("has one switch, with one line, and saves it at the agent", async () => {
    serve("on")
    vi.mocked(api.put).mockResolvedValue(view("off"))
    show()
    const on = await screen.findByRole("switch", { name: "Connections" })
    expect(on).toBeChecked()
    expect(screen.getByText("The agent can use what the person asking can use.")).toBeInTheDocument()
    await userEvent.click(on)
    expect(api.put).toHaveBeenCalledWith("/api/features?agent=ag_w", { key: "agent_connections", tier: "agent", value: "off", locked: false, expected: "default" })
  })

  it("shows the refusal beside the switch", async () => {
    serve("on")
    vi.mocked(api.put).mockRejectedValue(new ApiError(403, "You cannot change this. Ask a server admin."))
    show()
    await userEvent.click(await screen.findByRole("switch", { name: "Connections" }))
    expect(await screen.findByRole("alert")).toHaveTextContent("Ask a server admin.")
  })

  it("shows the value only to a viewer", async () => {
    serve("off")
    show(true)
    expect(await screen.findByText("Off")).toBeInTheDocument()
    expect(screen.queryByRole("switch")).toBeNull()
  })

  it("says when connections are not available", async () => {
    serve("on", { unavailable: "Connections are off. Ask a server admin." })
    show()
    expect(await screen.findByText("Connections are off. Ask a server admin.")).toBeInTheDocument()
    expect(screen.queryByRole("switch")).toBeNull()
  })

  it("links to the Connections page and the tool rules", async () => {
    serve("on")
    const select = show()
    expect(await screen.findByRole("link", { name: "Connections page" })).toHaveAttribute("href", "/integrations/connections")
    await userEvent.click(screen.getByRole("button", { name: "Tool rules" }))
    expect(select).toHaveBeenCalledWith("tools")
  })
})
