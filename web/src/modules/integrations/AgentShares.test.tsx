import { screen, waitFor } from "@testing-library/react"
import { expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import { renderAt } from "@/test/render"
import { AgentShares } from "./AgentShares"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn() } }))

it.each(["discord", "teams"])("offers sharing for coding tools where they can sign in: %s", async (platform) => {
  vi.mocked(api.get).mockReset().mockImplementation(async (path: string) =>
    (path === "/api/me" ? { capabilities: ["connections.use"], workspace: { platform } } : { shares: [], refusal: "Not this one." }) as never)
  renderAt("/", "/", <><p>Page</p><AgentShares id="ag_1" /></>)
  if (platform === "discord") {
    expect(await screen.findByText("Use from a coding tool")).toBeInTheDocument()
    return
  }
  await waitFor(() => expect(api.get).toHaveBeenCalledWith("/api/me"))
  await new Promise((done) => setTimeout(done, 50))
  expect(screen.queryByText("Use from a coding tool")).toBeNull()
})
