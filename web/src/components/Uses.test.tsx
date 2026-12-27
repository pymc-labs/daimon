import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import { Uses, type Use } from "./Uses"

vi.mock("@/lib/api", () => ({ api: { post: vi.fn() } }))

const uses: Use[] = [
  { id: "c1", name: "Linear", state: "allowed" },
  { id: "c2", name: "Notion", state: "waiting" },
  { id: "c3", name: "Docs", state: "declined" },
  { id: "c4", name: "Wiki", state: "lost" },
]
const view = (list: Use[]) => render(<QueryClientProvider client={new QueryClient()}><Uses uses={list} base="/api/workflows/w1/uses" refresh={["workflows", "w1", "uses"]} /></QueryClientProvider>)

describe("Uses", () => {
  it("shows where each connection stands and stops only one it uses", async () => {
    vi.mocked(api.post).mockResolvedValue([])
    view(uses)
    expect(screen.getByText("Uses your Linear")).toBeInTheDocument()
    expect(screen.getByText("Notion: waiting for your answer")).toBeInTheDocument()
    expect(screen.getByText("Docs: not allowed")).toBeInTheDocument()
    expect(screen.getByText("Wiki: cannot be used any more")).toBeInTheDocument()
    expect(screen.getAllByRole("button", { name: "Stop" })).toHaveLength(1)
    await userEvent.click(screen.getByRole("button", { name: "Stop" }))
    await waitFor(() => expect(api.post).toHaveBeenCalledWith("/api/workflows/w1/uses/c1/stop"))
  })

  it("shows nothing where nothing is used", () => {
    view([])
    expect(screen.queryByRole("list")).toBeNull()
  })
})
