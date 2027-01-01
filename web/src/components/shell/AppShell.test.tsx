import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen } from "@testing-library/react"
import { MemoryRouter } from "react-router"
import { beforeEach, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import type { Me } from "@/lib/types"
import { AppShell } from "./AppShell"

vi.mock("@/lib/api", () => ({ api: { get: vi.fn(), post: vi.fn() } }))
vi.mock("@/lib/theme-context", () => ({ useTheme: () => ({ theme: "light", setTheme: vi.fn() }) }))

const NOTE = "I couldn't check your Discord roles.\nReload the page. If this keeps happening, ask an admin to check the member list."

const open = (over: Partial<Me>) => {
  const me = {
    id: "p1", name: "Maya Lindqvist", email: "", role: "member", workspaces: [], identities: [], accounts: [], credit: null,
    workspace: { id: "w1", name: "Acme", platform: "discord", role: "member", members: 3 }, modules: ["chat"], capabilities: ["chat.use"], ...over,
  } as unknown as Me
  vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/api/me" ? me : path === "/auth/legal" ? {} : []) as never)
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><AppShell /></MemoryRouter></QueryClientProvider>)
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
})

it("says above the page, outside the menu, that access could not be checked", async () => {
  open({ access_note: NOTE })
  const note = await screen.findByText(/check your Discord roles/)
  expect(note.textContent).toBe(NOTE)
  expect(note.getAttribute("role")).toBe("status")
  expect(note.closest("aside, [role=dialog]")).toBeNull()
})

it("says nothing when it could", async () => {
  open({})
  await screen.findByText("Maya Lindqvist")
  expect(screen.queryByText(NOTE)).toBeNull()
})
