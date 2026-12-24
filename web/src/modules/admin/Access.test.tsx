import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { Access, Providers } from "./Access"
import type { Access as AccessState, Providers as ProvidersState } from "./types"

const open: AccessState = { people: null, others: 0 }
const wrap = (ui: React.ReactNode) => render(<QueryClientProvider client={new QueryClient()}>{ui}</QueryClientProvider>)

describe("Access", () => {
  it("names the chosen people and removes one", async () => {
    const save = vi.fn()
    const people = [{ id: "p1", name: "Maya" }, { id: "p2", name: "Jonas" }]
    wrap(<Access access={{ ...open, people, others: 2 }} save={save} />)
    expect(screen.getByText("2 more from chat")).toBeInTheDocument()
    await userEvent.click(screen.getByRole("button", { name: "Remove Maya" }))
    expect(save).toHaveBeenCalledWith({ invokers: { everyone: false, people: ["p2"] } })
  })

  it("disables removing the last person when nobody else is listed", () => {
    wrap(<Access access={{ ...open, people: [{ id: "p1", name: "Maya" }] }} save={vi.fn()} />)
    expect(screen.getByRole("button", { name: "Remove Maya" })).toBeDisabled()
  })

  it("disables removing Everyone", () => {
    wrap(<Access access={open} save={vi.fn()} />)
    expect(screen.getByRole("button", { name: "Remove Everyone" })).toBeDisabled()
  })
})

describe("Providers", () => {
  const providers: ProvidersState = {
    offered: [{ id: "anthropic", label: "Anthropic" }, { id: "openai", label: "OpenAI" }],
    allowed: ["anthropic"],
    followed: false,
    selfhosted: null,
  }
  const gateway = {
    models: [{ id: "gw/a", label: "Model A", group: "gw" }, { id: "gw/b", label: "Model B", group: "gw" }],
    allowed: null as string[] | null,
  }

  it("adds a provider to the list, keeping Anthropic", async () => {
    const save = vi.fn()
    wrap(<Providers providers={providers} save={save} />)
    await userEvent.click(screen.getByRole("switch", { name: "OpenAI" }))
    expect(save).toHaveBeenCalledWith({ providers: ["anthropic", "openai"] })
  })

  it("locks the switches while the list follows the defaults", () => {
    wrap(<Providers providers={{ ...providers, followed: true }} save={vi.fn()} />)
    expect(screen.getByRole("switch", { name: "OpenAI" })).toBeDisabled()
  })

  it("offers every self-hosted model, or the ones picked from a searchable list", async () => {
    const save = vi.fn()
    const { rerender } = wrap(<Providers providers={{ ...providers, selfhosted: gateway }} save={save} />)
    expect(screen.getByRole("switch", { name: "All models" })).toBeChecked()
    await userEvent.click(screen.getByRole("switch", { name: "All models" }))
    expect(save, "off keeps every model listed").toHaveBeenCalledWith({ selfhosted_models: ["gw/a", "gw/b"] })
    rerender(<QueryClientProvider client={new QueryClient()}><Providers providers={{ ...providers, selfhosted: { ...gateway, allowed: ["gw/a"] } }} save={save} /></QueryClientProvider>)
    expect(screen.getByRole("button", { name: "Remove Model A" }), "the last model stays").toBeDisabled()
    await userEvent.click(screen.getByRole("switch", { name: "All models" }))
    expect(save).toHaveBeenLastCalledWith({ selfhosted_models: "all" })
  })

  it("keeps a pattern as one entry when a model is removed", async () => {
    const save = vi.fn()
    wrap(<Providers providers={{ ...providers, selfhosted: { ...gateway, allowed: ["gw/*", "gw/b"] } }} save={save} />)
    expect(screen.getByRole("button", { name: "Remove gw/*" }), "a pattern is shown as it is").toBeEnabled()
    await userEvent.click(screen.getByRole("button", { name: "Remove Model B" }))
    expect(save).toHaveBeenLastCalledWith({ selfhosted_models: ["gw/*"] })
  })
})
