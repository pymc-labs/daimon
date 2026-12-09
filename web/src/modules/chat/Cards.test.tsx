import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { CardView } from "./Cards"
import type { Card } from "./types"

const card = (action: "switch_back_to_claude" | null): Card => ({ id: "c1", kind: "refusal", title: "GPT can't answer.", body: "It can't run right now.", help: "Switch back to Claude.", action })
const view = (c: Card, onSwitchBack = vi.fn(async () => "Claude answers here again.")) => {
  render(<CardView card={c} busy={false} onAnswer={() => {}} onSwitchBack={onSwitchBack} />)
  return onSwitchBack
}

describe("refusal card", () => {
  it("offers the way back to Claude when the card carries it, and says what changed", async () => {
    const back = view(card("switch_back_to_claude"))
    await userEvent.click(screen.getByRole("button", { name: "Switch back to Claude" }))
    expect(back).toHaveBeenCalledOnce()
    expect(await screen.findByText("Claude answers here again.")).toBeInTheDocument()
    expect(screen.queryByRole("button", { name: "Switch back to Claude" }), "button gone").not.toBeInTheDocument()
  })

  it("has no button for someone who can't switch", () => {
    view(card(null))
    expect(screen.queryByRole("button")).not.toBeInTheDocument()
  })
})

const approval = (footer?: string): Card => ({ id: "hcc:1", kind: "approval", state: "denied", title: "Publish the report?", details: [], footer, always_allowed: false })

describe("closed approval card", () => {
  it("says the tool changed, not that anyone denied it", () => {
    const changed = "What this does changed after you were asked, so nothing ran. Ask again to see it as it is now."
    render(<CardView card={approval(changed)} busy={false} onAnswer={() => {}} />)
    expect(screen.getByText(changed)).toBeInTheDocument()
    expect(screen.queryByText(/denied|refused|declined/i)).not.toBeInTheDocument()
  })

  it("reads Denied when a person said no and the card says nothing more", () => {
    render(<CardView card={approval()} busy={false} onAnswer={() => {}} />)
    expect(screen.getByText("Denied")).toBeInTheDocument()
  })
})

describe("pending approval card", () => {
  const notebook = (consequence: string | undefined, details: string[]): Card => ({
    id: "hcc:2",
    kind: "approval",
    state: "pending",
    title: 'Publish notebook "q3-forecast"?',
    consequence,
    details,
    footer: "Only the person who asked can approve. Expires in 10 minutes.",
    always_allowed: false,
  })
  const facts = ["Notebook: q3-forecast", "Link expires: in 1 day", "Editable: No"]

  it("shows the notebook card's consequence first, then each fact with its label", () => {
    render(<CardView card={notebook("Anyone with the link can open it.", facts)} busy={false} onAnswer={() => {}} />)
    expect(screen.getByText('Publish notebook "q3-forecast"?')).toBeInTheDocument()
    const consequence = screen.getByText("Anyone with the link can open it.")
    const labels = screen.getAllByRole("term").map((t) => t.textContent)
    const values = screen.getAllByRole("definition").map((d) => d.textContent)
    expect(labels).toEqual(["Notebook", "Link expires", "Editable"])
    expect(values).toEqual(["q3-forecast", "in 1 day", "No"])
    expect(consequence.compareDocumentPosition(screen.getByText("Notebook")) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(screen.getAllByRole("button").map((b) => b.textContent)).toEqual(["Approve", "Deny"])
  })

  it("shows a line with no label as it is, never split into a label", () => {
    render(<CardView card={notebook(undefined, ["Anyone with the link can open it.", ...facts])} busy={false} onAnswer={() => {}} />)
    expect(screen.getByText("Anyone with the link can open it.")).toBeInTheDocument()
    expect(screen.queryByText(/^nyone/)).not.toBeInTheDocument()
    expect(screen.getAllByRole("term").map((t) => t.textContent)).toEqual(["Notebook", "Link expires", "Editable"])
  })
})
