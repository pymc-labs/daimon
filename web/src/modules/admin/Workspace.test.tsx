import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen, waitFor, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { toast } from "sonner"
import { beforeEach, describe, expect, it, vi } from "vitest"

import { ApiError, api } from "@/lib/api"
import type { WorkspaceSettings } from "./types"
import { Workspace } from "./Workspace"

// The select's pointer handling needs what jsdom leaves out.
Object.assign(Element.prototype, { hasPointerCapture: () => false, releasePointerCapture: () => {}, scrollIntoView: () => {} })

vi.mock("sonner", () => ({ toast: Object.assign(vi.fn(), { error: vi.fn() }) }))
vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), patch: vi.fn() } }))
vi.mock("./DirectMessages", () => ({ WorkspaceDm: () => null }))

const BUSY = "Settings are being changed. Try again."
const agents = [{ id: "ag_1", name: "Ada", avatar: "" }, { id: "ag_2", name: "Bo", avatar: "" }]
const settings: WorkspaceSettings = {
  default_agent: "ag_1",
  access: { people: [{ id: "p1", name: "Maya" }, { id: "p2", name: "Jonas" }], others: 0 },
  providers: null,
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.mocked(api.get).mockImplementation(async (path: string) =>
    (path === "/api/admin/settings" ? settings : path === "/api/chat/agents" ? agents : []) as never)
  vi.mocked(api.patch).mockRejectedValue(new ApiError(409, BUSY))
})

const show = () => render(<QueryClientProvider client={new QueryClient()}><Workspace /></QueryClientProvider>)

describe("Workspace", () => {
  it("says why a choice wasn't saved and puts the old one back", async () => {
    show()
    const agent = await screen.findByRole("combobox")
    await waitFor(() => expect(agent).toHaveTextContent("Ada"))
    await userEvent.click(agent)
    await userEvent.click(within(await screen.findByRole("listbox")).getByRole("option", { name: /Bo$/ }))
    await waitFor(() => expect(toast.error).toHaveBeenCalledWith(BUSY))
    expect(api.patch).toHaveBeenCalledWith("/api/admin/settings", { default_agent: "ag_2" })
    expect(screen.getByRole("combobox")).toHaveTextContent("Ada")
  })

  it("says why who can use the agents wasn't saved and keeps the people listed", async () => {
    show()
    await userEvent.click(await screen.findByRole("button", { name: "Remove Maya" }))
    await waitFor(() => expect(toast.error).toHaveBeenCalledWith(BUSY))
    expect(api.patch).toHaveBeenCalledWith("/api/admin/settings", { invokers: { everyone: false, people: ["p2"] } })
    expect(screen.getByRole("button", { name: "Remove Maya" })).toBeInTheDocument()
  })
})
