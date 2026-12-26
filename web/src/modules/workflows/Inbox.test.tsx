import { screen, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { api } from "@/lib/api"
import { renderAt } from "@/test/render"
import { InboxPage } from "./Inbox"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), put: vi.fn(), del: vi.fn() } }))

globalThis.ResizeObserver ??= class { observe() {} unobserve() {} disconnect() {} } as unknown as typeof ResizeObserver

const mine = [
  { kind: "answers", label: "Answers to your requests", on: true, shown: true },
  { kind: "routines", label: "Your routines, watches and workflows", on: true, shown: true },
]

it("opens the message settings from the inbox, where Connections may be off", async () => {
  Element.prototype.scrollIntoView = () => {}
  vi.mocked(api.get).mockImplementation(async (path: string) =>
    (path === "/api/me" ? { capabilities: ["workflows.view"], workspace: { name: "Acme" } }
      : path.endsWith("/messages") ? { available: true, mine, who: null }
      : path.includes("/inbox") ? { items: [], next_cursor: null } : {}) as never)
  renderAt("/inbox", "/inbox", <TooltipProvider><InboxPage /></TooltipProvider>)
  await userEvent.click(await screen.findByRole("button", { name: "Messages" }))
  const drawer = await screen.findByRole("dialog")
  expect(await within(drawer).findByText("Sent to you")).toBeInTheDocument()
})
