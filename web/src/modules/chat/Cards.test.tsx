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
