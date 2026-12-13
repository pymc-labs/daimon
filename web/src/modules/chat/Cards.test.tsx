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

const rows = (container: HTMLElement) =>
  [...container.querySelectorAll("dl > div")].map((row) => [row.querySelector("dt")?.textContent, row.querySelector("dd")?.textContent, row.querySelector("dd")?.className])

describe("approval card", () => {
  it("shows a built-in integration's values as written: Markdown as typed, spaces, tabs and line breaks kept", () => {
    const post = "Post:\n  │ **Spring** <@123> [a](https://x.example)\n  │\n  │ Who can see it: Anyone\n  │   two  spaces\tand a tab"
    const approval: Card = {
      id: "a1", kind: "approval", state: "pending", title: "Post on LinkedIn as the company?", literal: true,
      consequence: "It goes out at once.\nPosted as: Example Co", details: ["Goes to: https://www.example.com/a", post], always_allowed: false,
    }
    const { container } = render(<CardView card={approval} busy={false} onAnswer={() => {}} onSwitchBack={vi.fn()} />)
    const wraps = "min-w-0 whitespace-pre-wrap break-words leading-5"
    expect(rows(container)).toEqual([["Goes to", "https://www.example.com/a", wraps], ["Post", post.slice("Post:\n".length), wraps]])
    expect(container.querySelector("p")?.className).toContain("whitespace-pre-wrap")
    expect(container.querySelector("strong, a, b")).toBeNull()
  })

  it("draws every other card as before: single-line facts, spaces, a line with no label (pinned from the base)", () => {
    const approval: Card = {
      id: "a2", kind: "approval", state: "pending", title: "Create issue?", consequence: "Visible to the team.\nTwo lines",
      details: ["Title: Bug  in   login", "Link: https://x.example/a <@123> :smile:", "1. first", "No colon here"], always_allowed: false,
    }
    const { container } = render(<CardView card={approval} busy={false} onAnswer={() => {}} onSwitchBack={vi.fn()} />)
    const plain = "min-w-0 leading-5"
    expect(rows(container)).toEqual([
      ["Title", "Bug  in   login", plain],
      ["Link", "https://x.example/a <@123> :smile:", plain],
      ["1. firs", ". first", plain],
      ["No colon her", "o colon here", plain],
    ])
    expect(container.querySelector("p")?.className).toBe("mt-0.5 text-sm text-muted-foreground")
  })
})

describe("key card", () => {
  // jsdom lacks what the Space picker's popup calls.
  Object.assign(Element.prototype, { hasPointerCapture: () => false, releasePointerCapture: () => {}, scrollIntoView: () => {} })
  const key = (choices?: { space: string; label: string }[]): Card => ({
    id: "k1", kind: "credential", state: "pending", headline: "Daimon needs API_KEY", fact: "The value isn't shown in chat.", key: "API_KEY", choices,
  })
  const answer = (c: Card) => {
    const onAnswer = vi.fn()
    render(<CardView card={c} busy={false} onAnswer={onAnswer} onSwitchBack={vi.fn()} />)
    return onAnswer
  }

  it("asks who can use the key only with Spaces to choose, and saves only once one is chosen", async () => {
    const onAnswer = answer(key([{ space: "s-core", label: "People in core" }, { space: "s-ops", label: "People in ops" }]))
    await userEvent.type(screen.getByPlaceholderText("Paste the token"), "secret")
    expect(screen.getByRole("button", { name: "Save" }), "no default Space").toBeDisabled()
    await userEvent.click(screen.getByRole("combobox", { name: "Who can use this key" }))
    await userEvent.click(await screen.findByRole("option", { name: "People in ops" }))
    await userEvent.click(screen.getByRole("button", { name: "Save" }))
    expect(onAnswer).toHaveBeenCalledWith({ answer: "save", value: "secret", space: "s-ops" })
  })

  it("sends the value once, and drops a Space the refreshed card no longer offers", async () => {
    const onAnswer = vi.fn()
    const view = (c: Card) => <CardView card={c} busy={false} onAnswer={onAnswer} onSwitchBack={vi.fn()} />
    const { rerender } = render(view(key([{ space: "s-core", label: "People in core" }, { space: "s-ops", label: "People in ops" }])))
    await userEvent.type(screen.getByPlaceholderText("Paste the token"), "secret")
    await userEvent.click(screen.getByRole("combobox", { name: "Who can use this key" }))
    await userEvent.click(await screen.findByRole("option", { name: "People in ops" }))
    await userEvent.click(screen.getByRole("button", { name: "Save" }))
    expect(onAnswer).toHaveBeenLastCalledWith({ answer: "save", value: "secret", space: "s-ops" })
    expect(screen.getByPlaceholderText("Paste the token"), "the value is not kept").toHaveValue("")
    // Refused: ops went, and the card comes back with core and dev to choose from.
    rerender(view(key([{ space: "s-core", label: "People in core" }, { space: "s-dev", label: "People in dev" }])))
    await userEvent.type(screen.getByPlaceholderText("Paste the token"), "secret")
    expect(screen.getByRole("button", { name: "Save" }), "the gone Space is not chosen").toBeDisabled()
    // Then only core is left: no choice to make, and no Space is sent.
    rerender(view(key([])))
    expect(screen.queryByRole("combobox")).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole("button", { name: "Save" }))
    expect(onAnswer).toHaveBeenLastCalledWith({ answer: "save", value: "secret" })
  })

  it("has no choice with nothing to choose", async () => {
    const onAnswer = answer(key())
    expect(screen.queryByRole("combobox")).not.toBeInTheDocument()
    await userEvent.type(screen.getByPlaceholderText("Paste the token"), "secret")
    await userEvent.click(screen.getByRole("button", { name: "Save" }))
    expect(onAnswer).toHaveBeenCalledWith({ answer: "save", value: "secret" })
  })
})
