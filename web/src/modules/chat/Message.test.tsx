import { QueryClientProvider } from "@tanstack/react-query"
import { render, screen } from "@testing-library/react"
import { describe, expect, it } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { newClient } from "@/test/render"

import { AssistantMessage } from "./Message"
import type { Msg } from "./types"

const reply = (more: Partial<Msg>): Msg => ({ id: "tmp1", role: "assistant", content: "ok", created_at: "2026-01-01T00:00:00Z", cost_usd: 0.25, ...more })
const agent = { id: "a", name: "Agent", avatar: "", model: "m", description: "" }
const view = (m: Msg) =>
  render(<QueryClientProvider client={newClient()}><TooltipProvider><AssistantMessage m={m} agent={agent} first={false} last busy={false} onAnswer={() => {}} /></TooltipProvider></QueryClientProvider>)

describe("AssistantMessage", () => {
  it("marks a reply's cost while it holds an estimate", () => {
    view(reply({ cost_estimated: true }))
    expect(screen.getByText(/0\.25 \(estimate\)/)).toBeInTheDocument()
  })

  it("shows an exact cost unmarked", () => {
    view(reply({}))
    expect(screen.getByText(/0\.25/).textContent).not.toMatch(/estimate/)
  })
})
