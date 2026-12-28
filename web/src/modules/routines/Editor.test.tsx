import { fireEvent, screen, waitFor } from "@testing-library/react"
import { toast } from "sonner"
import { describe, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import { renderAt } from "@/test/render"
import { Editor } from "./Editor"
import type { Routine } from "./types"

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  api: { patch: vi.fn() },
}))
vi.mock("sonner", () => ({ toast: vi.fn() }))

const routine: Routine = {
  id: "job-1", name: "Morning", title: "Morning", agent: { id: "agent-1", name: "Daimon" },
  cron: "0 9 * * *", timezone: "UTC", schedule: "daily", message: "old words", enabled: true,
  catch_up: "skip", destination: null, dm: true, sandbox_tools: false, next_run: null,
  last_run: null, failed: false, last_output: null, mine: false, owner: "Mia", workflow: null,
}

describe("routine editor", () => {
  it("tells an admin when their edit made a private job shared", async () => {
    vi.mocked(api.patch).mockResolvedValue({ ...routine, became_shared_because_owner_changed: true })
    renderAt("/routines", "/routines", <Editor routine={routine} choices={{ agents: [routine.agent], destinations: [], can_create: true, can_dm: true, platform: "discord" }} onDone={vi.fn()} />)

    fireEvent.change(screen.getByRole("textbox", { name: "Prompt" }), { target: { value: "new words" } })
    fireEvent.click(screen.getByRole("button", { name: "Save" }))

    await waitFor(() => expect(toast).toHaveBeenCalledWith("This job became shared because its owner changed."))
  })
})
