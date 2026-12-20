import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { act, render, screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { MemoryRouter } from "react-router"
import { toast } from "sonner"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"

import { ConfirmProvider } from "@/components/confirm"
import { TooltipProvider } from "@/components/ui/tooltip"
import { ApiError, api } from "@/lib/api"
import type { ConnectedAccount } from "@/lib/types"
import { type DeletePreview, type Profile, ProfilePage } from "./Profile"

vi.mock("@/lib/api", async (importOriginal) => ({
  ...await importOriginal<typeof import("@/lib/api")>(),
  api: { get: vi.fn(), post: vi.fn(), del: vi.fn() },
}))

const daimon = { id: "ag_daimon", name: "Daimon" }
const data: Profile = {
  name: "Maya Lindqvist",
  memory: [{ agent: daimon, files: ["/style.md"] }],
  connections: [{ kind: "mcp", label: "Linear", agent: daimon, key: "https://mcp.linear.app/sse" }],
  sign_ins: [{ id: "i1", provider: "microsoft", label: "maya@fernhill.example" }],
  chat_accounts: [],
  keys: [{ id: "k1", agent: daimon, client: "codex", created_at: "2026-11-01T00:00:00Z", expires_at: null, bound: false }],
}
const accounts: ConnectedAccount[] = [
  { id: "a1", provider: "discord", provider_label: "Discord", label: "maya.l", last_used: "2026-11-04T08:00:00Z", current: true },
  { id: "a2", provider: "slack", provider_label: "Slack", label: "maya@northwind", last_used: "2026-11-01T08:00:00Z", current: false },
]
const A = "00000000-0000-0000-0000-000000000001"
const B = "00000000-0000-0000-0000-000000000002"
const preview: DeletePreview = { enabled: true, scope: ["It tries the same at OpenAI."], held: ["2 routines"], kept: ["3 conversations shared with other people"], account_id: A }
const otherPreview: DeletePreview = { ...preview, held: ["5 routines"], account_id: B }

function view({
  readPreview = () => preview,
  readWorkspace = () => "workspace-1",
  name = "user-1",
}: {
  readPreview?: () => Partial<DeletePreview> | Promise<Partial<DeletePreview>>
  readWorkspace?: () => string
  name?: string
} = {}) {
  vi.mocked(api.get).mockImplementation(async (path: string) => {
    if (path === "/api/profile") return { ...data, name } as never
    if (path === "/api/me") return { workspace: { id: readWorkspace() }, capabilities: [], accounts } as never
    return await readPreview() as never
  })
  vi.mocked(api.post).mockResolvedValue({ ok: true } as never)
  const client = new QueryClient({
    defaultOptions: { queries: { staleTime: 15_000, refetchOnWindowFocus: false, retry: false } },
  })
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter><TooltipProvider><ConfirmProvider><ProfilePage /></ConfirmProvider></TooltipProvider></MemoryRouter>
    </QueryClientProvider>,
  )
  return client
}

function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((settle) => { resolve = settle })
  return { promise, resolve }
}

const openDelete = async () => userEvent.click(await screen.findByRole("button", { name: "Delete my data" }))
const deleteButton = () => screen.getByRole("button", { name: "Delete" })
const confirmation = () => screen.findByRole("textbox", { name: "Type user-1 to confirm" })

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
  vi.stubGlobal("location", { ...location, assign: vi.fn() })
})

afterEach(() => vi.unstubAllGlobals())

describe("Profile", () => {
  it("lists what is held and forgets an agent's memory after a confirm", async () => {
    view()
    await userEvent.click(await screen.findByRole("button", { name: "Forget Daimon" }))
    await userEvent.click(await screen.findByRole("button", { name: "Forget" }))
    expect(api.post).toHaveBeenCalledWith("/api/profile/memory/ag_daimon/forget")
  })

  it("disconnects a connected account but never the one signed in with", async () => {
    view()
    expect(await screen.findByText("Signed in")).toBeInTheDocument()
    expect(screen.getByText("Sign-ins")).toBeInTheDocument()
    expect(screen.getByText("Connected accounts")).toBeInTheDocument()
    expect(screen.queryByRole("button", { name: "Disconnect Discord maya.l" })).toBeNull()
    await userEvent.click(await screen.findByRole("button", { name: "Disconnect Slack maya@northwind" }))
    await userEvent.click(await screen.findByRole("button", { name: "Disconnect" }))
    expect(api.del).toHaveBeenCalledWith("/api/me/accounts/a2")
  })

  it("keeps the only sign-in", async () => {
    view()
    expect(await screen.findByRole("button", { name: "Remove maya@fernhill.example" })).toBeDisabled()
  })

  it("deletes only once the name is typed", async () => {
    const client = view({ name: data.name })
    const response = deferred<{ ok: true }>()
    vi.mocked(api.post).mockReturnValueOnce(response.promise)
    await userEvent.click(await screen.findByRole("button", { name: "Delete my data" }))
    expect(await screen.findByText("2 routines")).toBeInTheDocument()
    expect(screen.getByText("3 conversations shared with other people")).toBeInTheDocument()
    expect(screen.getByText("It tries the same at OpenAI.")).toBeInTheDocument()
    const go = screen.getByRole("button", { name: "Delete" })
    expect(go).toBeDisabled()
    await userEvent.type(screen.getByLabelText(/Type Maya Lindqvist/), "maya lindqvist")
    expect(go).toBeEnabled()
    await userEvent.click(go)
    expect(api.post).toHaveBeenCalledExactlyOnceWith("/api/profile/delete", {
      confirm: "maya lindqvist",
      account_id: A,
    })
    expect(go).toBeDisabled()
    expect(client.getQueryData(["profile"])).toBeDefined()
    expect(location.assign).not.toHaveBeenCalled()

    await act(() => response.resolve({ ok: true }))
    await waitFor(() => expect(location.assign).toHaveBeenCalledExactlyOnceWith("/signed-out"))
    expect(client.getQueryData(["profile"])).toBeUndefined()
  })

  it("keeps the account shown when another tab switches", async () => {
    let workspace = A
    const readPreview = vi.fn(() => workspace === A ? preview : otherPreview)
    const client = view({
      readPreview,
      readWorkspace: () => workspace === A ? "workspace-1" : "workspace-2",
    })
    const response = deferred<{ ok: true }>()
    vi.mocked(api.post).mockReturnValueOnce(response.promise)
    await openDelete()
    await userEvent.type(await confirmation(), "user-1")

    workspace = B
    await act(async () => { await client.refetchQueries({ type: "active" }) })
    expect(client.getQueryData(["me"])).toMatchObject({ workspace: { id: "workspace-2" } })
    expect(screen.getByText("2 routines")).toBeInTheDocument()
    expect(screen.queryByText("5 routines")).not.toBeInTheDocument()
    await userEvent.click(deleteButton())
    expect(api.post).toHaveBeenCalledExactlyOnceWith("/api/profile/delete", {
      confirm: "user-1",
      account_id: A,
    })
    expect(readPreview).toHaveBeenCalledTimes(1)
    await act(() => response.resolve({ ok: true }))
  })

  it("closes a stale confirmation and keeps the person signed in", async () => {
    let workspace = A
    const client = view({
      readPreview: () => workspace === A ? preview : otherPreview,
      readWorkspace: () => workspace === A ? "workspace-1" : "workspace-2",
    })
    client.setQueryData(["unrelated"], "kept")
    const error = vi.spyOn(toast, "error").mockImplementation(() => 1)
    vi.mocked(api.post).mockRejectedValueOnce(
      new ApiError(403, "That isn't here any more.", [], "stale_delete_preview"),
    )
    await openDelete()
    await userEvent.type(await confirmation(), "user-1")
    workspace = B
    await userEvent.click(deleteButton())

    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument())
    expect(error).toHaveBeenCalledExactlyOnceWith(
      "Your workspace or account changed. Nothing was deleted. Check your workspace and open Delete my data again.",
    )
    expect(api.post).toHaveBeenCalledTimes(1)
    expect(client.getQueryData(["unrelated"])).toBe("kept")
    expect(location.assign).not.toHaveBeenCalled()
    await waitFor(() => expect(client.getQueryData(["me"])).toMatchObject({ workspace: { id: "workspace-2" } }))
    await openDelete()
    expect(await screen.findByText("5 routines")).toBeInTheDocument()
    expect(screen.queryByText("2 routines")).not.toBeInTheDocument()
    expect(await confirmation()).toHaveValue("")
    expect(deleteButton()).toBeDisabled()
  })

  it.each([false, true])("cancel discards this preview (pending: %s)", async (pending) => {
    const abandoned = deferred<DeletePreview>()
    const readPreview = vi.fn<() => DeletePreview | Promise<DeletePreview>>()
      .mockReturnValueOnce(pending ? abandoned.promise : preview)
      .mockReturnValueOnce(otherPreview)
    view({ readPreview })
    await openDelete()
    if (!pending) await userEvent.type(await confirmation(), "user-1")
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }))

    await openDelete()
    expect(await screen.findByText("5 routines")).toBeInTheDocument()
    if (pending) await act(() => abandoned.resolve(preview))
    expect(screen.queryByText("2 routines")).not.toBeInTheDocument()
    expect(await confirmation()).toHaveValue("")
    expect(deleteButton()).toBeDisabled()
    expect(readPreview).toHaveBeenCalledTimes(2)
    expect(api.post).not.toHaveBeenCalled()
  })

  it("cannot delete without a usable preview", async () => {
    const loading = deferred<Partial<DeletePreview>>()
    const readPreview = vi.fn<() => Partial<DeletePreview> | Promise<Partial<DeletePreview>>>()
      .mockReturnValueOnce(loading.promise)
      .mockRejectedValueOnce(new ApiError(403, "That isn't here any more."))
      .mockReturnValueOnce({ ...preview, enabled: false })
    view({ readPreview })
    await openDelete()
    expect(screen.getByRole("status", { name: "Loading" })).toBeInTheDocument()
    expect(deleteButton()).toBeDisabled()
    await act(() => loading.resolve({ enabled: true, scope: [], held: [], kept: [] }))
    await userEvent.type(await confirmation(), "user-1")
    expect(deleteButton()).toBeDisabled()
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }))

    await openDelete()
    expect(await screen.findByText("Couldn't load")).toBeInTheDocument()
    expect(screen.getByText("That isn't here any more.")).toBeInTheDocument()
    expect(deleteButton()).toBeDisabled()
    await userEvent.click(screen.getByRole("button", { name: "Retry" }))
    expect(await screen.findByText("Deleting is paused. Ask an admin.")).toBeInTheDocument()
    expect(deleteButton()).toBeDisabled()
    expect(readPreview).toHaveBeenCalledTimes(3)
    expect(api.post).not.toHaveBeenCalled()
  })

  it.each([
    [403, "Deleting your data is paused. Ask an admin."],
    [403, "That isn't here any more."],
    [422, "Type your name exactly to confirm."],
    [401, "Sign in to continue."],
  ] as const)("keeps other refusals distinct (%s %s)", async (status, message) => {
    view()
    const error = vi.spyOn(toast, "error").mockImplementation(() => 1)
    vi.mocked(api.post).mockRejectedValueOnce(new ApiError(status, message))
    await openDelete()
    await userEvent.type(await confirmation(), "user-1")
    await userEvent.click(deleteButton())

    await waitFor(() => expect(error).toHaveBeenCalledExactlyOnceWith(message))
    expect(screen.getByRole("dialog")).toBeInTheDocument()
    expect(location.assign).not.toHaveBeenCalled()
    expect(api.post).toHaveBeenCalledTimes(1)
  })
})
