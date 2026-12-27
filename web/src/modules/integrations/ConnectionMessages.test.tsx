import { screen, waitFor, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { api } from "@/lib/api"
import type { Capability } from "@/lib/types"
import { renderAt } from "@/test/render"
import { Integrations } from "./Integrations"
import type { MessageSettings } from "./types"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), put: vi.fn(), del: vi.fn() } }))

globalThis.ResizeObserver ??= class { observe() {} unobserve() {} disconnect() {} } as unknown as typeof ResizeObserver

const mine = (admin: boolean): MessageSettings["mine"] => [
  { kind: "ownerless", label: "Tasks with no owner", on: admin, shown: admin },
  { kind: "publish", label: "Publish requests", on: false, shown: false },
  { kind: "routines", label: "Your routines, watches and workflows", on: true, shown: true },
]
const who = (people: { id: string; name: string; off: boolean }[]) => ["ownerless", "publish"].map((kind) => ({ kind: kind as "ownerless", label: kind, people: kind === "ownerless" ? people : [] }))

function show(capabilities: Capability[], settings: MessageSettings) {
  Element.prototype.scrollIntoView = () => {}
  vi.mocked(api.get).mockImplementation(async (path: string) =>
    (path === "/api/me" ? { capabilities, workspace: { name: "Acme" } }
      : path.endsWith("/messages") ? settings : path.includes("/admins") ? [{ id: "a2", name: "Bo" }]
        : path.endsWith("/connections") ? { connections: [], hub_address: null } : {}) as never)
  vi.mocked(api.put).mockResolvedValue(settings as never)
  vi.mocked(api.del).mockResolvedValue(settings as never)
  renderAt("/integrations/connections?messages=open", "/integrations/*", <TooltipProvider><Integrations /></TooltipProvider>)
}

it("lets a member switch only the messages they get", async () => {
  show(["connections.use"], { available: true, mine: mine(false), who: null })
  const drawer = await screen.findByRole("dialog")
  expect(await within(drawer).findByText("Sent to you")).toBeInTheDocument()
  expect(within(drawer).getAllByRole("switch").map((s) => s.getAttribute("aria-label"))).toEqual(["Your routines, watches and workflows"])
  expect(within(drawer).queryByText("Sent to admins")).not.toBeInTheDocument()
  await userEvent.click(within(drawer).getByRole("switch", { name: "Your routines, watches and workflows" }))
  expect(api.put).toHaveBeenCalledWith("/api/integrations/connections/messages/routines", { on: false })
})

it("shows an admin who gets each kind, with who turned it off, and lets them pick and drop", async () => {
  show(["connections.use", "integrations.manage"], { available: true, mine: mine(true), who: who([{ id: "a1", name: "Ada", off: true }]) })
  const drawer = await screen.findByRole("dialog")
  expect(await within(drawer).findByText("Sent to admins")).toBeInTheDocument()
  expect(within(drawer).getByText("Ada")).toBeInTheDocument()
  expect(within(drawer).getByText("Off")).toBeInTheDocument()
  expect(within(drawer).getAllByText("Nobody")).toHaveLength(1)
  await userEvent.click(within(drawer).getByRole("button", { name: "Remove Ada" }))
  expect(api.del).toHaveBeenCalledWith("/api/integrations/connections/messages/ownerless/people/a1")
  await userEvent.click(within(drawer).getAllByRole("button", { name: "Add" })[0]!)
  await userEvent.click(await screen.findByText("Bo"))
  await waitFor(() => expect(api.put).toHaveBeenCalledWith("/api/integrations/connections/messages/ownerless/people/a2", {}))
})

it("shows no Messages button where the workspace allows no private messages", async () => {
  show(["connections.use"], { available: false, mine: [], who: null })
  await waitFor(() => expect(api.get).toHaveBeenCalledWith("/api/integrations/connections/messages"))
  expect(screen.queryByRole("button", { name: "Messages" })).not.toBeInTheDocument()
})
