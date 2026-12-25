import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react"
import { beforeEach, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import type { Agent, AgentConfig, McpServer } from "../types"
import { ServerEditor } from "./ServerEditors"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), put: vi.fn(), del: vi.fn() } }))
beforeEach(() => vi.clearAllMocks())

const open = (held: Partial<McpServer>, ro = false) => {
  const client = new QueryClient()
  const refetch = vi.spyOn(client, "invalidateQueries")
  const server = { key: "notes", name: "notes", url: "https://notes.example.com/mcp", tools: [], ...held } as unknown as McpServer
  const agent = { id: "ag_w", can_view_details: true, mcp_servers: [server], owner: { name: "Owner" } } as unknown as Agent
  render(
    <QueryClientProvider client={client}>
      <ServerEditor node="mcp:notes" agent={agent} config={{} as AgentConfig} ro={ro} changed={new Set()} update={vi.fn()} select={vi.fn()} server={server} />
    </QueryClientProvider>,
  )
  return refetch
}
const remove = () => screen.queryByRole("button", { name: "Remove" })

it("reads the agent again after a removal that left a copy, and a page opened later can finish it", async () => {
  vi.mocked(api.del).mockRejectedValueOnce(new Error("copies left")).mockResolvedValueOnce({ ok: true })
  const refetch = open({ auth: "token", credential: "connected" })
  fireEvent.click(remove()!)
  await waitFor(() => expect(refetch).toHaveBeenCalledWith({ queryKey: ["agents", "ag_w"], exact: true }))
  cleanup()
  // Daimon's own token is gone, so after a reload nothing on the page says one was stored.
  open({ auth: "none", credential: null })
  fireEvent.click(remove()!)
  await waitFor(() => expect(api.del).toHaveBeenCalledTimes(2))
})

it("offers no token control to a viewer or on Daimon's own server", () => {
  open({ auth: "token", credential: "connected" }, true)
  expect(remove()).toBeNull()
  cleanup()
  open({ key: "daimon-mcp", auth: "none", credential: null })
  expect(remove()).toBeNull()
  expect(screen.queryByText("Token")).toBeNull()
})
