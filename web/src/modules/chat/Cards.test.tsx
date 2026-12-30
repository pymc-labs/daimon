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

describe("approval card", () => {
  it("shows a call's values whole, on lines of their own", () => {
    const values = '{\n  "title": "Late"\n}'
    view({ id: "hcc:1", kind: "approval", state: "pending", title: "Create issue on Tracker?", always_allowed: false, details: ["Ana's own access.", values] })
    expect(screen.getByText("Ana's own access.")).toBeInTheDocument()
    expect(screen.getByText((_, e) => e?.textContent === values)).toHaveClass("whitespace-pre-wrap")
  })

  it("keeps the inputs behind Details where the card already says what happens", async () => {
    view({ id: "hcc:2", kind: "approval", state: "pending", title: "Echo on Tracker?", consequence: "Text: hello", always_allowed: false, fold_details: true, details: ['Tool "echo"', 'Values: {"text": "hello"}'] })
    expect(screen.getByText("Text: hello")).toBeVisible()
    expect(screen.getByText('Tool "echo"')).not.toBeVisible()
    await userEvent.click(screen.getByText("Details"))
    expect(screen.getByText('Tool "echo"')).toBeVisible()
  })

  it("asks and settles in the card's own words where it has them", () => {
    const use = { id: "hcc:4", kind: "approval", title: "Use Tracker?", consequence: "Shared by Ana", always_allowed: false, details: [], buttons: ["Use it", "Not now"] } satisfies Omit<Extract<Card, { kind: "approval" }>, "state">
    view({ ...use, state: "pending" })
    expect(screen.getAllByRole("button").map((b) => b.textContent)).toEqual(["Use it", "Not now"])
    view({ ...use, state: "approved" })
    expect(screen.getByText("Approved")).toBeInTheDocument()
    view({ ...use, state: "denied" })
    expect(screen.getByText("Not now", { selector: "span" })).toBeInTheDocument()
  })

  it("says which helper asked, before and after the answer", () => {
    const asked = { id: "hcc:6", kind: "approval", title: "Add the row?", always_allowed: false, details: [], note: "Asked by a helper, Data agent: Check the sums" } satisfies Omit<Extract<Card, { kind: "approval" }>, "state">
    view({ ...asked, state: "pending" })
    expect(screen.getAllByText("Asked by a helper, Data agent: Check the sums")).toHaveLength(1)
    view({ ...asked, state: "approved" })
    expect(screen.getAllByText("Asked by a helper, Data agent: Check the sums")).toHaveLength(2)
  })

  it("says why a card nobody answered ended", () => {
    view({ id: "hcc:5", kind: "approval", state: "denied", title: "Echo on Tracker?", always_allowed: false, details: [], footer: "Ended without an answer" })
    expect(screen.getByText("Ended without an answer")).toBeInTheDocument()
    expect(screen.queryByText("Denied")).not.toBeInTheDocument()
  })

  it("shows the inputs at once on a card that doesn't say them", () => {
    view({ id: "hcc:3", kind: "approval", state: "pending", title: "Start a long job?", consequence: "It runs for up to an hour.", always_allowed: false, details: ["Goal: tidy the files"] })
    expect(screen.getByText("tidy the files")).toBeVisible()
  })
})
