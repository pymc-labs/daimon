import { QueryClientProvider } from "@tanstack/react-query"
import { render, screen } from "@testing-library/react"
import { describe, expect, it, vi } from "vitest"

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

  const notice = "This reply can send at most 10 files. Ask me to put any others you need in `outputs/`."
  const files: Msg["files"] = [{ id: "f1", name: "a.csv", size: 4, kind: "csv" }]

  it("says under the files what it could not send, and keeps its buttons", () => {
    view(reply({ id: "m1", files, notices: [notice] }))
    const line = screen.getByText(/^This reply can send at most 10 files\./)
    expect(line).toHaveTextContent("This reply can send at most 10 files. Ask me to put any others you need in outputs/.")
    expect(screen.getByText("a.csv").compareDocumentPosition(line)).toBe(Node.DOCUMENT_POSITION_FOLLOWING)
    expect(screen.getByLabelText("Copy answer")).toBeInTheDocument()
    expect(screen.getByLabelText("Good answer")).toBeInTheDocument()
  })

  it("shows two notices with the same words", () => {
    const errors = vi.spyOn(console, "error").mockImplementation(() => {})
    view(reply({ id: "m1", files, notices: [notice, notice] }))
    expect(screen.getAllByText(/^This reply can send at most 10 files\./)).toHaveLength(2)
    expect(errors).not.toHaveBeenCalled()
    errors.mockRestore()
  })

  it("lists the helpers while it streams, a row each, and not once it is done", () => {
    const helpers: Msg["helpers"] = [{ name: "Astra", title: "pricing", status: "done" }, { name: "DeepSeek", title: null, status: "running" }, { name: "Copy", status: "queued" }]
    const { rerender } = view(reply({ streaming: true, content: "", helpers, more_helpers: 3 }))
    expect(screen.getByText("Helpers")).toBeInTheDocument()
    expect(screen.getByText("Astra").nextSibling).toHaveTextContent("pricing")
    expect(screen.getByText("DeepSeek")).toBeInTheDocument()
    expect(screen.getByText("+3 more")).toBeInTheDocument()
    rerender(<QueryClientProvider client={newClient()}><TooltipProvider><AssistantMessage m={reply({ helpers })} agent={agent} first={false} last busy={false} onAnswer={() => {}} /></TooltipProvider></QueryClientProvider>)
    expect(screen.queryByText("Helpers")).toBeNull()
  })

  it("draws a stopped helper with a square and a failed one with the alert sign", () => {
    const helpers: Msg["helpers"] = [{ name: "Astra", status: "stopped" }, { name: "Copy", status: "failed" }]
    const { container } = view(reply({ streaming: true, content: "", helpers }))
    expect(container.querySelectorAll(".lucide-square")).toHaveLength(1)
    expect(container.querySelectorAll(".lucide-circle-alert")).toHaveLength(1)
  })

  it("shows a reply saved without the list as before", () => {
    view(reply({ id: "m1", files }))
    expect(screen.getByText("a.csv")).toBeInTheDocument()
    expect(screen.queryByText(/at most 10 files/)).toBeNull()
  })
})
