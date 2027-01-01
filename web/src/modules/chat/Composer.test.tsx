import { fireEvent, render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { Composer } from "./Composer"

const doc = new File(["a"], "notes.txt", { type: "text/plain" })
const view = (canAttach: boolean, onSend = vi.fn()) => {
  render(<Composer onSend={onSend} onStop={() => {}} busy={false} placeholder="Message" picker={null} canAttach={canAttach} />)
  return onSend
}

describe("Composer files", () => {
  it("offers the paperclip and takes dropped and pasted files when allowed", async () => {
    const send = view(true)
    expect(screen.getByRole("button", { name: "Attach files" })).toBeInTheDocument()
    fireEvent.drop(screen.getByRole("textbox", { name: "Message" }), { dataTransfer: { files: [doc], types: ["Files"] } })
    expect(await screen.findByText("notes.txt")).toBeInTheDocument()
    await userEvent.click(screen.getByRole("button", { name: "Send" }))
    expect(send).toHaveBeenCalledWith("", [doc], undefined)
  })

  it("shows no paperclip and ignores dropped and pasted files when not allowed", () => {
    view(false)
    expect(screen.queryByRole("button", { name: "Attach files" })).not.toBeInTheDocument()
    const box = screen.getByRole("textbox", { name: "Message" })
    fireEvent.drop(box, { dataTransfer: { files: [doc], types: ["Files"] } })
    fireEvent.paste(box, { clipboardData: { files: [doc], types: ["Files"] } })
    expect(screen.queryByText("notes.txt")).not.toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Send" })).toBeDisabled()
  })
})

describe("Composer send", () => {
  it("keeps the draft when the send fails", async () => {
    view(false, vi.fn().mockRejectedValue(new Error("offline")))
    const box = screen.getByRole("textbox", { name: "Message" })
    await userEvent.type(box, "hello{Enter}")
    expect(box).toHaveValue("hello")
  })

  it("sends a suggestion to the agent shown when it was picked", async () => {
    const send = vi.fn()
    const box = (agent: string, fill?: { text: string; id: number }) => <Composer onSend={send} busy={false} placeholder="Message" picker={null} canAttach agent={agent} fill={fill} />
    const { rerender } = render(box("ag_1"))
    await userEvent.type(screen.getByRole("textbox", { name: "Message" }), "my own words")
    rerender(box("ag_2"))
    const picked = { text: "Add a step", id: 1 }
    rerender(box("ag_2", picked))
    rerender(box("ag_3", picked))
    await userEvent.click(screen.getByRole("button", { name: "Send" }))
    expect(send.mock.calls).toEqual([["Add a step", [], "ag_2"]])
  })
})
