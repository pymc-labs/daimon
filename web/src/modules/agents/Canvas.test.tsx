import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { ReactFlowProvider } from "@xyflow/react"
import { fireEvent, render, screen } from "@testing-library/react"
import { MemoryRouter } from "react-router"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { api } from "@/lib/api"
import { Canvas } from "./Canvas"
import type { AgentGithub } from "./setup/github"
import type { Agent, Catalog } from "./types"

vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), api: { get: vi.fn() } }))

const AT = "2026-11-01T00:00:00Z"
const github: AgentGithub = {
  configured: true, can_manage: true, can_connect: true, skills: [], release: { name: "v2.4.1", at: AT, url: null }, sync: { state: "done", at: AT, error: null },
  repos: [{ name: "acme/data", url: "https://github.com/acme/data", access: "write", working: true, shared: false, status: "active", installation: "active", granted_at: AT, granted_by: "Ada" }],
}

const config = {
  name: "Analyst", purpose: "", avatar: "", model: { id: "claude-sonnet-5-5", effort: null }, system: "", skills: [], tools: [], mcp_servers: [], places: [],
}
let setting = "ask"
const show = (details: boolean, extra: object = {}, select = () => {}, selected = "", catalog?: Catalog) => {
  const agent = { ...config, ...extra, id: "ag_w", can_view_details: details, nodes: [], owner: { id: "p_ada", name: "Ada" }, co_owners: [] } as unknown as Agent
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter><TooltipProvider><ReactFlowProvider>
        <Canvas agent={agent} config={agent} catalog={catalog} changed={new Set()} changedNodes={new Set()} selected={selected} select={select} ro={false} />
      </ReactFlowProvider></TooltipProvider></MemoryRouter>
    </QueryClientProvider>,
  )
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
  vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/api/features/schema" ? [{ key: "agent_connections", values: [{ value: "on", label: "On" }, { value: "ask", label: "Ask first" }, { value: "off", label: "Blocked" }] }]
    : path.startsWith("/api/features") ? { platform: "discord", features: [{ key: "agent_connections", value: setting, unavailable: null }] } : path.endsWith("/github") ? github : path === "/api/agents" ? [] : path.includes("/knowledge") ? { shared: false, channels: [] } : []) as never)
})

describe("Canvas model card", () => {
  it("states the price as the model list does, web search included", async () => {
    const model = { id: "claude-sonnet-5-5", label: "Sonnet 5.5", backend: "anthropic", group: "Anthropic", in_usd: 3, out_usd: 15, web_search: true }
    show(true, { model: { id: model.id, backend: "anthropic", effort: null } }, () => {}, "", { models: [model], tools: [] } as unknown as Catalog)
    expect(await screen.findByLabelText("Model")).toHaveTextContent("Anthropic, $3 / $15 per M, with web search")
  })
})

describe("Canvas GitHub card", () => {
  it("shows the working repo and the sync to someone who sees setup", async () => {
    show(true)
    const card = await screen.findByLabelText("GitHub")
    expect(await screen.findByText("acme/data")).toBeInTheDocument()
    expect(card).toHaveTextContent(/Synced/)
    expect(card).not.toHaveTextContent("v2.4.1")
  })

  it("is absent for someone who does not", async () => {
    show(false)
    await screen.findByLabelText("Skills")
    expect(screen.queryByLabelText("GitHub")).toBeNull()
    expect(api.get).not.toHaveBeenCalledWith("/api/agents/ag_w/github")
  })
})

describe("Canvas Access via MCP card", () => {
  it("is named for the connection, not the tools", async () => {
    show(true)
    expect(await screen.findByLabelText("Access via MCP")).toBeInTheDocument()
    expect(screen.queryByLabelText("Coding tools")).toBeNull()
  })
})

describe("Canvas Connections card", () => {
  it.each([["on", "On"], ["ask", "Ask first"], ["off", "Blocked"]])("says %s as %s, to someone who sees setup or not", async (value, label) => {
    setting = value
    show(false)
    await screen.findByText(label)
    expect(screen.getByLabelText("Connections")).toHaveTextContent(label)
    expect(screen.getAllByLabelText("Connections")).toHaveLength(1)
  })

  it("opens its panel when pressed", async () => {
    const select = vi.fn()
    show(true, {}, select)
    fireEvent.click(await screen.findByLabelText("Connections"))
    expect(select).toHaveBeenCalledWith("connections")
  })

  it("keeps a server still in the definition as a card with no editing in it", async () => {
    show(true, { mcp_servers: [{ key: "notes", name: "Notes", url: "https://notes.example.com/mcp", auth: "none", credential: null, tools: [{ name: "search", description: "", effect: "read", rule: "allow" }] }] })
    expect(await screen.findByLabelText("Notes")).toHaveTextContent("search")
    expect(screen.queryByText("Add server")).toBeNull()
  })
})

describe("Canvas card fold", () => {
  const tools = Array.from({ length: 20 }, (_, i) => ({ name: `tool_${i}`, description: "", effect: "read", rule: "allow" }))
  const big = { mcp_servers: [{ key: "big", name: "Big", url: "https://mcp.example.com", auth: "token", credential: "connected", tools }] }

  beforeEach(() => {
    // jsdom has no layout: rows are 32px and stack, a card body is as tall as its rows, and card bodies
    // (the only observed elements without a class; React Flow's own have one) are measured at once.
    vi.stubGlobal("ResizeObserver", class {
      cb: () => void
      constructor(cb: () => void) { this.cb = cb }
      observe(el: Element) { if (!el.className) this.cb() }
      unobserve() {}
      disconnect() {}
    })
    vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockImplementation(function (this: HTMLElement) {
      return this.dataset.row ? 32 : this.querySelectorAll("[data-row]").length * 32
    })
    vi.spyOn(HTMLElement.prototype, "offsetTop", "get").mockImplementation(function (this: HTMLElement) {
      return this.dataset.row ? [...this.parentElement!.children].indexOf(this) * 32 : 0
    })
  })
  afterEach(() => vi.restoreAllMocks())

  it("folds a long card behind Show more, and opening it selects nothing", async () => {
    const select = vi.fn()
    show(false, big, select)
    // React Flow hides cards it has not measured, so find the button by its text.
    fireEvent.click(await screen.findByText("Show 13 more"))
    expect(await screen.findByText("Show less"), "the card opens").toBeInTheDocument()
    expect(select, "the button is not a click on the card").not.toHaveBeenCalled()
    expect(screen.queryByText(/^Show (\d+ )?more$/), "short cards never fold").toBeNull()
  })

  it("opens for a hidden row that is selected", async () => {
    show(false, big, () => {}, "mcp:big/tool_17")
    expect(await screen.findByText("Show less"), "a selected row shows").toBeInTheDocument()
  })

  it("opens when Tab reaches a hidden row", async () => {
    show(false, big)
    await screen.findByText("Show 13 more")
    fireEvent.focus(document.querySelector('[data-row="mcp:big/tool_3"]')!)
    expect(screen.queryByText("Show less"), "a visible row leaves it folded").toBeNull()
    fireEvent.focus(document.querySelector('[data-row="mcp:big/tool_12"]')!)
    expect(await screen.findByText("Show less")).toBeInTheDocument()
  })
})
