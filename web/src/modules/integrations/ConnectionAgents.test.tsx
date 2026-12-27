import { screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { api } from "@/lib/api"
import { renderAt } from "@/test/render"
import { ConnectionAgents } from "./ConnectionAgents"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), del: vi.fn() } }))

const show = () => renderAt("/", "/", <TooltipProvider><ConnectionAgents id="docs" /></TooltipProvider>)

it("lists the agents the person allowed and stops one", async () => {
  let agents = [{ id: "ag_1", name: "Analyst", avatar: null }, { id: "ag_2", name: "Writer", avatar: null }]
  vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/api/me" ? { capabilities: [] } : path.endsWith("/connections/docs/agents") ? agents : {}) as never)
  vi.mocked(api.del).mockImplementation(async () => { agents = agents.slice(1); return undefined as never })
  show()
  await userEvent.click(await screen.findByRole("button", { name: "Stop Analyst" }))
  expect(api.del).toHaveBeenCalledWith("/api/integrations/connections/docs/agents/ag_1")
  await waitFor(() => expect(screen.queryByText("Analyst")).not.toBeInTheDocument())
  expect(screen.getByText("Writer")).toBeInTheDocument()
})

it("shows nothing where no agent is allowed", async () => {
  vi.mocked(api.get).mockResolvedValue([] as never)
  show()
  await waitFor(() => expect(api.get).toHaveBeenCalled())
  expect(screen.queryByText("Agents in your private chats")).not.toBeInTheDocument()
})
