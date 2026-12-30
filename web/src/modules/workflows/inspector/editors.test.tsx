import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import type { Node, Spec } from "../types"
import { FinishEditor, PostEditor } from "./editors"

/** The step in an editor, and the node a change to it leaves. */
function edit(Editor: typeof FinishEditor, n: Node) {
  const set = vi.fn()
  const spec = { nodes: { s: n } } as unknown as Spec
  render(<Editor id="s" n={n} spec={spec} ro={false} set={set} />)
  const after = () => {
    const next = structuredClone(n)
    for (const [fn] of set.mock.calls) fn(next, spec)
    return next
  }
  return after
}

describe("a reaction in the editors", () => {
  it("edits a finish step's reaction without losing it or the rest of its delivery", async () => {
    const after = edit(FinishEditor, { kind: "finish", deliver: { to: "origin", react: "🐢" } })
    for (const gone of ["Message", "Deliver to"]) expect(screen.queryByText(gone)).toBeNull()
    const field = screen.getByLabelText("Reaction")
    expect(field).toHaveValue("🐢")
    await userEvent.type(field, "!")
    expect(after().deliver).toEqual({ to: "origin", react: "🐢!" })
  })

  it("edits a post step's reaction and hides the fields that cannot apply", async () => {
    const after = edit(PostEditor, { kind: "post", to: "origin", react: "🏖️" })
    for (const gone of ["Message", "Post to", "Post as", "Thread"]) expect(screen.queryByText(gone)).toBeNull()
    await userEvent.clear(screen.getByLabelText("Reaction"))
    await userEvent.type(screen.getByLabelText("Reaction"), "👍")
    expect(after()).toMatchObject({ kind: "post", to: "origin", react: "👍" })
  })

  it("still shows the message of a step that posts words, and keeps its other fields", async () => {
    const after = edit(FinishEditor, { kind: "finish", deliver: { to: "#general", thread: "Daily", message: "Done" } })
    expect(screen.queryByLabelText("Reaction")).toBeNull()
    await userEvent.type(screen.getByDisplayValue("Done"), "!")
    expect(after().deliver).toEqual({ to: "#general", thread: "Daily", message: "Done!" })
  })
})
