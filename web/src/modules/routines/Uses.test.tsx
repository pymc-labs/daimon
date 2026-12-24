import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import type { Routine } from "./types"
import { Uses } from "./Uses"

vi.mock("@/lib/api", () => ({ api: { post: vi.fn() } }))

const routine: Routine = {
  id: "r1", name: null, title: "report", agent: { id: "a1", name: "Analyst" }, cron: "0 9 * * *", timezone: "UTC", schedule: "every day at 09:00 UTC", message: "report",
  enabled: true, catch_up: "skip", destination: null, dm: false, sandbox_tools: false, next_run: null, last_run: null, failed: false, last_output: null, mine: true, owner: null, workflow: null,
  uses: [
    { id: "c1", name: "Linear", state: "allowed" },
    { id: "c2", name: "Notion", state: "waiting" },
    { id: "c3", name: "Docs", state: "declined" },
    { id: "c4", name: "Wiki", state: "lost" },
  ],
}
const view = (r: Routine) => render(<QueryClientProvider client={new QueryClient()}><Uses routine={r} /></QueryClientProvider>)

describe("Uses", () => {
  it("shows where each connection stands and stops only one it uses", async () => {
    vi.mocked(api.post).mockResolvedValue(routine)
    view(routine)
    expect(screen.getByText("Uses your Linear")).toBeInTheDocument()
    expect(screen.getByText("Notion: waiting for your answer")).toBeInTheDocument()
    expect(screen.getByText("Docs: not allowed")).toBeInTheDocument()
    expect(screen.getByText("Wiki: cannot be used any more")).toBeInTheDocument()
    expect(screen.getAllByRole("button", { name: "Stop" })).toHaveLength(1)
    await userEvent.click(screen.getByRole("button", { name: "Stop" }))
    await waitFor(() => expect(api.post).toHaveBeenCalledWith("/api/routines/r1/uses/c1/stop"))
  })

  it("shows nothing for a routine that uses nothing", () => {
    view({ ...routine, uses: [] })
    expect(screen.queryByText("Connections")).toBeNull()
  })
})
