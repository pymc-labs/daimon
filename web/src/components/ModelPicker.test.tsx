import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { ModelPicker } from "./ModelPicker"

globalThis.ResizeObserver ??= class { observe() {} unobserve() {} disconnect() {} } as unknown as typeof ResizeObserver
Element.prototype.scrollIntoView ??= () => {}

const options = [
  { value: "default", label: "Agent default" },
  { value: "anthropic:haiku", label: "Haiku 5.5", group: "Anthropic", hint: "$1 / $5 per M" },
  { value: "selfhosted:gw/flash", label: "Mistral 5 Flash", group: "openrouter", hint: "Free" },
  { value: "selfhosted:gw/astra", label: "GPT-6.3 Astra", group: "openrouter", hint: "$8 / $40 per M" },
]

const show = async (onPick = vi.fn()) => {
  render(<ModelPicker options={options} current="anthropic:haiku" onPick={onPick} trigger={<button>Model</button>} />)
  await userEvent.click(screen.getByRole("button", { name: "Model" }))
  return onPick
}

describe("ModelPicker", () => {
  it("lists every model under its provider, with its price line", async () => {
    await show()
    expect(screen.getByText("Anthropic")).toBeInTheDocument()
    expect(screen.getByText("openrouter")).toBeInTheDocument()
    expect(screen.getByText("Free")).toBeInTheDocument()
    expect(screen.getByText("Agent default"), "an ungrouped option").toBeInTheDocument()
  })

  it("filters on the label or id and picks the match", async () => {
    const pick = await show()
    await userEvent.type(screen.getByPlaceholderText("Search models"), "gw/astra")
    expect(screen.queryByText("Haiku 5.5")).toBeNull()
    await userEvent.click(screen.getByText("GPT-6.3 Astra"))
    expect(pick).toHaveBeenCalledWith("selfhosted:gw/astra")
  })

  it("says so when nothing matches", async () => {
    await show()
    await userEvent.type(screen.getByPlaceholderText("Search models"), "nothing here")
    expect(screen.getByText("No match")).toBeInTheDocument()
  })
})
