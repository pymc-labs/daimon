import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { beforeEach, describe, expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import type { Agent, AgentConfig, Catalog } from "../types"
import { ModelEditor } from "./ModelEditor"

vi.mock("@/lib/api", () => ({ api: { get: vi.fn() } }))

const catalog = {
  models: [
    { id: "claude-opus-5-5", label: "Opus 5.5", backend: "anthropic", group: "Anthropic", in_usd: 4, out_usd: 20, fast: true },
    { id: "gpt-6-luna", label: "GPT-6 Luna", backend: "openai", group: "OpenAI", in_usd: 0.1, out_usd: 0.5, efforts: ["low", "medium", "high"] },
    { id: "gpt-6-plain", label: "GPT-6 Plain", backend: "selfhosted", group: "gateway", in_usd: 0.1, out_usd: 0.5 },
    { id: "gpt-6-free", label: "GPT-6 Free", backend: "selfhosted", group: "gateway", in_usd: 0, out_usd: 0 },
    { id: "gpt-6-web", label: "GPT-6 Web", backend: "selfhosted", group: "gateway", in_usd: 1, out_usd: 2, web_search: true },
  ],
} as Catalog
const agent = { id: "ag_1", model: { id: "claude-opus-5-5", backend: "anthropic" } } as Agent
const show = (model: AgentConfig["model"], update = vi.fn(), models = catalog) => {
  const config = { model } as AgentConfig
  render(
    <QueryClientProvider client={new QueryClient()}><TooltipProvider>
      <ModelEditor node="model" agent={agent} config={config} catalog={models} ro={false} changed={new Set()} update={update} select={() => {}} />
    </TooltipProvider></QueryClientProvider>,
  )
  return update
}

beforeEach(() => vi.clearAllMocks())

describe("ModelEditor", () => {
  it("lists the models under their provider's heading and the picked one selected", () => {
    show({ id: "gpt-6-luna", backend: "openai", speed: "standard", effort: "medium" })
    expect(screen.getAllByRole("heading", { level: 4 }).map((h) => h.textContent), "providers in server order").toEqual(["Anthropic", "OpenAI", "gateway"])
    expect(screen.getByRole("button", { name: /GPT-6 Luna/ })).toHaveClass("border-primary")
    expect(screen.getByRole("button", { name: /Opus 5\.5/ }), "other provider not selected").not.toHaveClass("border-primary")
  })

  it("says a model can search the web after its price", () => {
    show({ id: "gpt-6-luna", backend: "openai", speed: "standard", effort: "medium" })
    expect(screen.getByRole("button", { name: /GPT-6 Web/ })).toHaveTextContent("$1 / $2 per M, with web search")
    expect(screen.getByRole("button", { name: /GPT-6 Plain/ })).not.toHaveTextContent("web search")
  })

  it("searches the models by label or id, and shows a price line or Free", async () => {
    show({ id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "high" })
    await userEvent.type(screen.getByRole("textbox", { name: "Search models" }), "plain")
    expect(screen.queryByRole("button", { name: /Opus 5\.5/ })).toBeNull()
    expect(screen.getByRole("button", { name: /GPT-6 Plain/ })).toHaveTextContent("$0.1 / $0.5 per M")
    await userEvent.clear(screen.getByRole("textbox", { name: "Search models" }))
    await userEvent.type(screen.getByRole("textbox", { name: "Search models" }), "gpt-6-free")
    expect(screen.getByRole("button", { name: /GPT-6 Free/ }), "a model that costs nothing").toHaveTextContent("Free")
    await userEvent.clear(screen.getByRole("textbox", { name: "Search models" }))
    await userEvent.type(screen.getByRole("textbox", { name: "Search models" }), "zzz")
    expect(screen.getByText("No match")).toBeInTheDocument()
  })

  it("picks the model with its provider, and shows no fast mode where there is none", async () => {
    const update = show({ id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "high" })
    await userEvent.click(screen.getByRole("button", { name: /GPT-6 Luna/ }))
    expect(update).toHaveBeenCalledOnce()
    const c = { model: { id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "high" } } as AgentConfig
    vi.mocked(update).mock.calls[0]![0](c)
    expect(c.model, "picked model").toMatchObject({ id: "gpt-6-luna", backend: "openai", speed: "standard" })
  })

  it("says what fast mode costs on a model that has it", () => {
    show({ id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "high" })
    expect(screen.getByRole("switch"), "fast on offer").toBeEnabled()
    expect(screen.getByText("2x price")).toBeInTheDocument()
  })

  it("offers the profile's efforts where it declares them and keeps fast off", async () => {
    const update = show({ id: "gpt-6-luna", backend: "openai", speed: "standard", effort: "medium" })
    expect(screen.getByRole("switch"), "fast off").toBeDisabled()
    expect(screen.queryByRole("radio", { name: "Max" }), "claude-only level").toBeNull()
    expect(screen.getByRole("radio", { name: "High" }), "effort on").toBeEnabled()
    await userEvent.click(screen.getByRole("radio", { name: "High" }))
    const c = { model: { effort: "medium" } } as AgentConfig
    vi.mocked(update).mock.calls[0]![0](c)
    expect(c.model.effort, "picked effort").toBe("high")
  })

  it("disables effort on a model whose profile declares none", () => {
    show({ id: "gpt-6-plain", backend: "selfhosted", speed: "standard", effort: "medium" })
    expect(screen.getByRole("radio", { name: "High" }), "effort off").toBeDisabled()
  })

  it("moves Claude's top effort to the new model's highest when the model is picked", async () => {
    const update = show({ id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "max" })
    await userEvent.click(screen.getByRole("button", { name: /GPT-6 Luna/ }))
    const c = { model: { id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "max" } } as AgentConfig
    vi.mocked(update).mock.calls[0]![0](c)
    expect(c.model.effort, "mapped down").toBe("high")
  })

  it("shows no level for a model default and keeps it unset on another provider", async () => {
    const update = show({ id: "gpt-6-luna", backend: "openai", speed: "standard", effort: null })
    expect(screen.getByRole("radio", { name: "Medium" }), "nothing picked").not.toBeChecked()
    await userEvent.click(screen.getByRole("button", { name: /GPT-6 Plain/ }))
    const c = { model: { id: "gpt-6-luna", backend: "openai", speed: "standard", effort: null } } as AgentConfig
    vi.mocked(update).mock.calls[0]![0](c)
    expect(c.model.effort, "still the model default").toBeNull()
  })

  it("drops a level when the picked model has no effort setting", async () => {
    const update = show({ id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "high" })
    await userEvent.click(screen.getByRole("button", { name: /GPT-6 Plain/ }))
    const c = { model: { id: "claude-opus-5-5", backend: "anthropic", speed: "standard", effort: "high" } } as AgentConfig
    vi.mocked(update).mock.calls[0]![0](c)
    expect(c.model.effort, "no level shown on a model without one").toBeNull()
  })

  it("holds a self-hosted model to chosen hosts, and never loosens by unticking the last", async () => {
    const hosts = [{ slug: "acme", name: "Acme", no_retention: true }, { slug: "bolt", name: "Bolt", no_retention: false }]
    const withHosts = { models: [...catalog.models, { id: "open-1", label: "Open 1", backend: "selfhosted", group: "gateway", in_usd: 1, out_usd: 2, hosts }] } as Catalog
    const update = show({ id: "open-1", backend: "selfhosted", speed: "standard", effort: null, hosts: { no_retention: true, only: ["acme"] } }, vi.fn(), withHosts)
    expect(screen.getByRole("checkbox", { name: /Acme/ }), "the last chosen host stays").toBeDisabled()
    await userEvent.click(screen.getByRole("checkbox", { name: /Bolt/ }))
    const config = { model: { id: "open-1" } } as AgentConfig
    update.mock.calls[0]![0](config)
    expect(config.model.hosts, "adding a host keeps the no-data rule").toEqual({ no_retention: true, only: ["acme", "bolt"] })
  })

  it("offers no host choice where the model has none", () => {
    show({ id: "gpt-6-plain", backend: "selfhosted", speed: "standard", effort: null })
    expect(screen.queryByText("Who may run it")).toBeNull()
  })
})
