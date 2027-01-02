import { screen, waitFor, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { toast } from "sonner"
import { beforeEach, describe, expect, it, vi } from "vitest"

import { ApiError, api } from "@/lib/api"
import { newClient, renderAt } from "@/test/render"
import type { SettingsPatch, WorkspaceSettings } from "./types"
import { Workspace } from "./Workspace"

vi.mock("sonner", () => ({ toast: Object.assign(vi.fn(), { error: vi.fn() }) }))
vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), patch: vi.fn() } }))
vi.mock("./DirectMessages", () => ({ WorkspaceDm: () => null }))

// The list's scrolling needs what jsdom leaves out.
Object.assign(Element.prototype, { scrollIntoView: () => {} })

type Save = SettingsPatch & { revision: { rev: number } }
const names: Record<string, string> = { maya: "Maya", jonas: "Jonas", dana: "Dana" }
/** The settings at a revision, with the people who may use the agents. */
const at = (rev: number, ...ids: string[]): WorkspaceSettings => ({
  revision: { rev, digest: `d${rev}` },
  default_agent: "ag_1", access: { people: ids.map((id) => ({ id, name: names[id]! })), others: 0 },
  selfhosted_models: { models: [{ id: "gw/a", label: "Model A", group: "gw" }], allowed: null },
})
const MOVED_ON = new ApiError(409, "Settings are being changed. Try again.")
const DENIED = new ApiError(403, "Ask a server admin.")
const button = (name: string) => screen.getByRole("button", { name })
const models = () => screen.getByRole("switch", { name: "All models" })
const saves = () => vi.mocked(api.patch).mock.calls.map(([, body]) => body as Save)
/** The controls that save: a person, their picker, the models' switch and the web chat agent. */
const controls = () => [button("Remove Jonas"), button("Add"), models(), screen.getByRole("combobox")]
const allOff = () => { for (const control of controls()) expect(control).toBeDisabled() }
const allOn = () => waitFor(() => { for (const control of controls()) expect(control).toBeEnabled() })

/** What the page asked the server and waits for, in order; the test gives each answer. */
type Asked = { resolve: (s: WorkspaceSettings) => void; reject: (e: Error) => void }
let reads: Asked[]
let saving: Asked[]
const asked = async (list: () => Asked[], n: number) => {
  await waitFor(() => expect(list().length).toBeGreaterThan(n))
  return list()[n]!
}
const read = (n: number) => asked(() => reads, n)
const open = (client = newClient()) => renderAt("/admin/settings", "/admin/settings", <Workspace />, client)
/** Open the page on revision 1, press the models' switch, leave before the answer and come back. */
const leaveDuringASave = async () => {
  const client = newClient()
  const page = open(client)
  ;(await read(0)).resolve(at(1, "maya", "jonas"))
  await allOn()
  await userEvent.click(models())
  page.unmount()
  return { client, page: open(client) }
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.unstubAllGlobals()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
  reads = []
  saving = []
  const ask = (list: Asked[]) => new Promise((resolve, reject) => list.push({ resolve, reject }))
  vi.mocked(api.patch).mockReset().mockImplementation(() => ask(saving))
  vi.mocked(api.get).mockImplementation((path: string) => path === "/api/admin/settings" ? ask(reads) : Promise.resolve([]))
})

describe("Workspace", () => {
  it("sends nothing after a refusal until the settings are read again, then saves on those", async () => {
    open()
    ;(await read(0)).resolve(at(1, "maya", "jonas"))
    await allOn()
    // Refused from the open list: it stays open, and its next pick must send nothing either.
    await userEvent.click(button("Add"))
    await userEvent.click(await screen.findByRole("option", { name: "Everyone" }))
    saving[0]!.reject(MOVED_ON)
    const again = await read(1)
    await userEvent.click(screen.getByRole("option", { name: "Everyone" }), { pointerEventsCheck: 0 })
    await userEvent.keyboard("{Escape}")
    allOff()
    await userEvent.click(button("Remove Maya"), { pointerEventsCheck: 0 })
    expect(saves()).toHaveLength(1)
    expect(screen.getByRole("status")).toHaveTextContent("Couldn't save. Reloading settings.")

    again.resolve(at(2, "maya", "jonas", "dana"))
    await allOn()
    expect(screen.getByRole("status")).toHaveTextContent("Settings reloaded. Check them and try again.")
    await userEvent.click(button("Remove Maya"))
    expect(saves()[1]).toEqual({ invokers: { everyone: false, people: ["jonas", "dana"] }, revision: { rev: 2, digest: "d2" } })
    saving[1]!.resolve(at(3, "jonas", "dana"))
    await allOn()
    expect(screen.queryByRole("status")).not.toBeInTheDocument()
  })

  it("refuses the save of a second tab that shows older settings, and shows it the new ones", async () => {
    let stored = at(1, "maya", "jonas", "dana")
    vi.mocked(api.get).mockImplementation(async (path: string) => path === "/api/admin/settings" ? stored : [])
    vi.mocked(api.patch).mockImplementation(async (_path, body) => {
      const { revision, invokers } = body as Save
      if (revision.rev !== stored.revision!.rev) throw MOVED_ON
      return (stored = at(revision.rev + 1, ...invokers!.people))
    })
    const [one, two] = [open(), open()].map((tab) => within(tab.container))
    const remove = async (tab: typeof one, name: string) => {
      await waitFor(() => expect(tab!.getByRole("button", { name: `Remove ${name}` })).toBeEnabled())
      await userEvent.click(tab!.getByRole("button", { name: `Remove ${name}` }))
    }
    await two!.findByRole("button", { name: "Remove Maya" })
    await remove(one, "Dana")
    await waitFor(() => expect(one!.queryByRole("button", { name: "Remove Dana" })).not.toBeInTheDocument())
    await remove(two, "Maya")
    await waitFor(() => expect(two!.queryByRole("button", { name: "Remove Dana" })).not.toBeInTheDocument())
    expect(two!.getByRole("button", { name: "Remove Maya" })).toBeInTheDocument()
    expect(stored.access.people!.map((p) => p.id)).toEqual(["maya", "jonas"])
    await remove(two, "Maya")
    await waitFor(() => expect(stored.access.people!.map((p) => p.id)).toEqual(["jonas"]))
  })

  it("keeps what someone else added when a save from before leaving the page is refused late", async () => {
    await leaveDuringASave()
    ;(await read(1)).resolve(at(2, "maya", "jonas", "dana"))
    await screen.findByRole("button", { name: "Remove Dana" })
    allOff()
    saving[0]!.reject(new ApiError(422, "Pick at least one model."))
    const again = await read(2)
    expect(button("Remove Dana")).toBeInTheDocument()
    allOff()
    again.resolve(at(2, "maya", "jonas", "dana"))
    await allOn()
    expect(toast.error).toHaveBeenCalledWith("Pick at least one model.")
    await userEvent.click(button("Remove Maya"))
    expect(saves()[1]).toEqual({ invokers: { everyone: false, people: ["jonas", "dana"] }, revision: { rev: 2, digest: "d2" } })
  })

  it("keeps Retry after a failed reload, also when an older save answers late, until the settings are read", async () => {
    const { client, page } = await leaveDuringASave()
    ;(await read(1)).resolve(at(3, "maya", "jonas", "dana"))
    await screen.findByRole("button", { name: "Remove Dana" })
    page.unmount()
    open(client)
    ;(await read(2)).reject(DENIED)
    expect(await screen.findByRole("alert")).toHaveTextContent("Ask a server admin.")
    allOff()
    saving[0]!.resolve(at(2, "maya", "jonas")) // saved before Dana was added
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Saved"))
    expect(button("Remove Dana")).toBeInTheDocument()
    allOff()

    await userEvent.click(button("Retry"))
    const again = await read(3)
    allOff()
    again.resolve(at(3, "maya", "jonas", "dana"))
    await allOn()
    expect(screen.queryByRole("alert")).not.toBeInTheDocument()
  })

  it("keeps Retry when a late refusal reloads the settings and that fails too", async () => {
    await leaveDuringASave()
    ;(await read(1)).reject(DENIED)
    await screen.findByRole("button", { name: "Retry" })
    saving[0]!.reject(new ApiError(422, "Pick at least one model."))
    ;(await read(2)).reject(DENIED)
    expect(await screen.findByRole("button", { name: "Retry" })).toBeEnabled()
    allOff()
  })

  it("shows the settings of a server from before revisions, and changes none of them", async () => {
    const reload = vi.fn()
    vi.stubGlobal("location", { reload })
    open()
    ;(await read(0)).resolve({ ...at(1, "maya", "jonas"), revision: undefined })
    await screen.findByText("Daimon was updated. Reload the page to change these settings.")
    allOff()
    await userEvent.click(button("Remove Maya"), { pointerEventsCheck: 0 })
    expect(api.patch).not.toHaveBeenCalled()
    await userEvent.click(button("Reload"))
    expect(reload).toHaveBeenCalledTimes(1)
  })

  it("sends nothing more when a refused save is followed by settings without a revision", async () => {
    open()
    ;(await read(0)).resolve(at(1, "maya", "jonas"))
    await allOn()
    await userEvent.click(button("Remove Maya"))
    saving[0]!.reject(new ApiError(422, "Extra inputs are not permitted"))
    ;(await read(1)).resolve({ ...at(1, "maya", "jonas", "dana"), revision: undefined })
    await screen.findByRole("button", { name: "Remove Dana" })
    await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("Daimon was updated. Reload the page to change these settings."))
    allOff()
    await userEvent.click(button("Remove Maya"), { pointerEventsCheck: 0 })
    expect(saves()).toHaveLength(1)
  })

  it("sends one save at a time", async () => {
    open()
    ;(await read(0)).resolve(at(1, "maya", "jonas", "dana"))
    await allOn()
    await userEvent.click(button("Remove Maya"))
    allOff()
    await userEvent.click(button("Remove Dana"), { pointerEventsCheck: 0 })
    expect(saves()).toHaveLength(1)
    saving[0]!.resolve(at(2, "jonas", "dana"))
    await allOn()
    expect(reads).toHaveLength(1)
  })
})
