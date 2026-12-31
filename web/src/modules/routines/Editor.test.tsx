import { act, fireEvent, screen, waitFor } from "@testing-library/react"
import { useState } from "react"
import { toast } from "sonner"
import { afterEach, describe, expect, it, vi } from "vitest"

import { json, renderAt } from "@/test/render"
import { Editor } from "./Editor"
import type { Choices, Routine } from "./types"

vi.mock("sonner", () => ({ toast: vi.fn() }))
Element.prototype.scrollIntoView ??= () => {}
afterEach(() => vi.unstubAllGlobals())

const routine: Routine = {
  id: "job-1", name: "Morning", title: "Morning", agent: { id: "agent-1", name: "Daimon" },
  cron: "0 9 * * *", timezone: "UTC", schedule: "daily", message: "old words", enabled: true,
  catch_up: "skip", destination: null, dm: true, sandbox_tools: false, next_run: null,
  last_run: null, failed: false, last_output: null, mine: false, owner: "Mia", workflow: null,
}

const MEMBER: Choices = { can_pick_agent: false, agents: [], destinations: [{ id: "c-1", name: "general" }], can_create: true, can_dm: true, platform: "discord" }
const ADMIN: Choices = { ...MEMBER, can_pick_agent: true, agents: [{ id: "agent-1", name: "Daimon" }, { id: "agent-2", name: "Billing" }] }

/** Render the editor over a stubbed API; `sent()` is the body of its one save. */
function open(choices: Choices, routine?: Routine) {
  const fetched = vi.fn().mockResolvedValue(json(routine ?? { id: "job-2" }))
  const onDone = vi.fn()
  vi.stubGlobal("fetch", fetched)
  renderAt("/routines", "/routines", <Editor routine={routine} choices={choices} onDone={onDone} />)
  return { onDone, sent: () => { expect(fetched).toHaveBeenCalledTimes(1); return JSON.parse(fetched.mock.calls[0]![1].body as string) as Record<string, unknown> } }
}
const write = (text: string) => fireEvent.change(screen.getByLabelText("Prompt"), { target: { value: text } })

describe("routine editor", () => {
  it("lets a member add a routine with no agent to pick", async () => {
    const { onDone, sent } = open(MEMBER)
    expect(screen.queryByLabelText("Agent")).toBeNull()
    write("post the numbers")
    fireEvent.click(screen.getByText("Add routine"))

    await waitFor(() => expect(onDone).toHaveBeenCalledWith("job-2"))
    expect(sent()).not.toHaveProperty("agent_id")
    expect(sent()).toMatchObject({ message: "post the numbers", destination: null, dm: false })
  })

  it("sends no agent with a member's edit", async () => {
    const { onDone, sent } = open(MEMBER, routine)
    expect(screen.queryByLabelText("Agent")).toBeNull()
    write("new words")
    fireEvent.click(screen.getByText("Save"))

    await waitFor(() => expect(onDone).toHaveBeenCalledWith("job-1"))
    expect(sent()).toEqual({ message: "new words" })
  })

  it("keeps an admin with no agents to pick from adding a routine", () => {
    open({ ...ADMIN, agents: [] })
    expect(screen.getByLabelText("Agent")).toBeInTheDocument()
    write("post the numbers")
    expect(screen.getByText("Add routine")).toBeDisabled()
  })

  it("lets a person pick from an older server's agents, which says nothing of who picks", async () => {
    const { agents, destinations } = ADMIN
    const { onDone, sent } = open({ agents, destinations, can_create: true, can_dm: true, platform: "discord" })
    expect(screen.getByLabelText("Agent")).toBeInTheDocument()
    write("post the numbers")
    fireEvent.click(screen.getByText("Add routine"))
    await waitFor(() => expect(onDone).toHaveBeenCalledWith("job-2"))
    expect(sent()).toMatchObject({ agent_id: "agent-1" })
  })

  it("adds nothing on an older server that lists no agent, since that server needs one", () => {
    open({ agents: [], destinations: [], can_create: true, can_dm: true, platform: "discord" })
    expect(screen.getByLabelText("Agent")).toBeInTheDocument()
    write("post the numbers")
    expect(screen.getByText("Add routine")).toBeDisabled()
  })

  it("sends nothing once the agent an admin had picked is gone", async () => {
    const fetched = vi.fn().mockResolvedValue(json({ id: "job-2" }))
    vi.stubGlobal("fetch", fetched)
    function Refreshing() {
      const [choices, setChoices] = useState(ADMIN)
      return <><button onClick={() => setChoices({ ...ADMIN, agents: [] })}>Refresh</button><Editor choices={choices} onDone={vi.fn()} /></>
    }
    renderAt("/routines", "/routines", <Refreshing />)
    write("post the numbers")
    const add = screen.getByText("Add routine")
    expect(add).toBeEnabled()

    fireEvent.click(screen.getByText("Refresh"))
    expect(add).toBeDisabled()
    await act(async () => { fireEvent.submit(add.closest("form")!) })
    expect(fetched).not.toHaveBeenCalled()
  })

  it("lets an admin pick the agent of a new routine", async () => {
    const { onDone, sent } = open(ADMIN)
    fireEvent.keyDown(screen.getByLabelText("Agent"), { key: "Enter" })
    fireEvent.click(await screen.findByRole("option", { name: "Billing" }))
    write("post the numbers")
    fireEvent.click(screen.getByText("Add routine"))

    await waitFor(() => expect(onDone).toHaveBeenCalledWith("job-2"))
    expect(sent()).toMatchObject({ agent_id: "agent-2" })
  })

  it("tells an admin when their edit made a private job shared", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(json({ ...routine, became_shared_because_owner_changed: true })))
    renderAt("/routines", "/routines", <Editor routine={routine} choices={{ can_pick_agent: true, agents: [routine.agent], destinations: [], can_create: true, can_dm: true, platform: "discord" }} onDone={vi.fn()} />)

    fireEvent.change(screen.getByRole("textbox", { name: "Prompt" }), { target: { value: "new words" } })
    fireEvent.click(screen.getByRole("button", { name: "Save" }))

    await waitFor(() => expect(toast).toHaveBeenCalledWith("This job became shared because its owner changed."))
  })
})
