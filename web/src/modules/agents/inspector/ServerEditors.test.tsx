import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { fireEvent, render, screen, waitFor } from "@testing-library/react"
import { toast } from "sonner"
import { beforeEach, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import type { Agent, AgentConfig, McpServer } from "../types"
import { ServerEditor } from "./ServerEditors"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), put: vi.fn(), del: vi.fn() } }))
beforeEach(() => vi.clearAllMocks())

vi.mock("sonner", () => ({ toast: { success: vi.fn(), error: vi.fn() } }))

const open = (held: Partial<McpServer>, no_shared_token?: string[]) => {
  const client = new QueryClient()
  const refetch = vi.spyOn(client, "invalidateQueries")
  const server = { key: "notes", name: "notes", url: "https://notes.example.com/mcp", tools: [], ...held } as unknown as McpServer
  const agent = { id: "ag_w", can_view_details: true, mcp_servers: [server], no_shared_token, owner: { name: "Owner" } } as unknown as Agent
  render(
    <QueryClientProvider client={client}>
      <ServerEditor node="mcp:notes" agent={agent} config={{} as AgentConfig} ro={false} changed={new Set()} update={vi.fn()} select={vi.fn()} server={server} />
    </QueryClientProvider>,
  )
  return refetch
}
const remove = () => screen.queryByRole("button", { name: "Remove" })

it.each([
  [null, "Token removed"],
  ["Some copies go later.", "Some copies go later."],
])("says what a removal did and reads the agent again (notice %s)", async (notice, said) => {
  vi.mocked(api.del).mockResolvedValue({ ok: true, notice })
  const refetch = open({ auth: "token", credential: "connected" })
  fireEvent.click(remove()!)
  await waitFor(() => expect(toast.success).toHaveBeenCalledWith(said))
  expect(refetch).toHaveBeenCalledWith({ queryKey: ["agents", "ag_w"], exact: true })
})

it.each([
  ["", []],
  [", also from a server that does not say who takes a token", undefined],
])("offers Remove only while a token is saved%s", (_, no_shared_token) => {
  open({ auth: "none", credential: null }, no_shared_token)
  expect(screen.getByText("Token")).toBeTruthy()
  expect(remove()).toBeNull()
})

it("offers no token field on a server that takes none, but still removes one saved before", () => {
  open({ auth: "token", credential: "connected" }, ["notes"])
  expect(screen.queryByText("Token")).toBeNull()
  expect(remove()).toBeTruthy()
})
