import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { act, render, screen, waitFor, within } from "@testing-library/react"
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
  name: "user-1",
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
const preview: DeletePreview = {
  enabled: true,
  scope: ["Shared agents and their memory stay, and other people may keep using them."],
  held: ["2 routines"],
  kept: ["3 conversations shared with other people"],
  account_id: A,
  workspace_name: "North",
  place_label: "web app",
  display_name: "user-1",
}
const otherPreview: DeletePreview = {
  ...preview,
  account_id: B,
  workspace_name: "South",
  held: ["5 routines"],
}
const sameCounts: DeletePreview = {
  ...preview,
  account_id: B,
  workspace_name: "South",
}

function view({
  readPreview = () => preview,
  readWorkspace = () => "workspace-1",
  workspaceNames = ["North", "South"],
  name = "user-1",
}: {
  readPreview?: () => Partial<DeletePreview> | Promise<Partial<DeletePreview>>
  readWorkspace?: () => string
  workspaceNames?: readonly [string, string]
  name?: string
} = {}) {
  vi.mocked(api.get).mockImplementation(async (path: string) => {
    if (path === "/api/profile") return { ...data, name } as never
    if (path === "/api/me") {
      const id = readWorkspace()
      return {
        workspace: {
          id,
          name: workspaceNames[id === "workspace-1" ? 0 : 1],
          platform: "web",
        },
        capabilities: [],
        accounts,
      } as never
    }
    if (path === "/api/profile/delete") return await readPreview() as never
    throw new Error(`Unexpected GET ${path}`)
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
    const client = view({ name: "user-2" })
    const response = deferred<{ ok: true }>()
    vi.mocked(api.post).mockReturnValueOnce(response.promise)
    await userEvent.click(await screen.findByRole("button", { name: "Delete my data" }))
    expect(await screen.findByText("2 routines")).toBeInTheDocument()
    expect(screen.getByText("3 conversations shared with other people")).toBeInTheDocument()
    expect(screen.getByText(preview.scope[0]!)).toBeInTheDocument()
    const go = screen.getByRole("button", { name: "Delete" })
    expect(go).toBeDisabled()
    expect(screen.getByText("Your account in North (web app)")).toBeVisible()
    expect(screen.queryByText("Type user-2 to confirm")).toBeNull()
    await userEvent.type(await confirmation(), " USER-1 ")
    expect(go).toBeEnabled()
    await userEvent.click(go)
    expect(api.post).toHaveBeenCalledExactlyOnceWith("/api/profile/delete", {
      confirm: " USER-1 ",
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
    expect(screen.getByText("Your account in North (web app)")).toBeVisible()
    expect(screen.queryByText("Your account in South (web app)")).toBeNull()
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
    expect(screen.getByText("Your account in South (web app)")).toBeVisible()
    expect(screen.queryByText("Your account in North (web app)")).toBeNull()
    expect(await confirmation()).toHaveValue("")
    expect(deleteButton()).toBeDisabled()
  })

  it.each(["ready", "pending", "retry"] as const)(
    "identifies the new account with the first place cached (%s)",
    async (path) => {
      const first = {
        ...preview,
        workspace_name: "North Team #11111111",
      }
      const second = {
        ...sameCounts,
        workspace_name: "North  Team #22222222",
      }
      const lineA = "Your account in North Team #11111111 (web app)"
      const lineB = "Your account in North Team #22222222 (web app)"
      const abandoned = deferred<DeletePreview>()
      const fresh = deferred<DeletePreview>()
      const readPreview = vi.fn<() => Promise<DeletePreview>>()
      let workspace = "workspace-1"

      if (path === "retry") {
        readPreview.mockRejectedValueOnce(
          new ApiError(403, "That isn't here any more."),
        )
      } else {
        readPreview.mockReturnValueOnce(
          path === "pending" ? abandoned.promise : Promise.resolve(first),
        )
      }
      readPreview.mockReturnValueOnce(fresh.promise)
      readPreview.mockRejectedValue(
        new ApiError(401, "Sign in to continue."),
      )

      const client = view({
        readPreview,
        readWorkspace: () => workspace,
        workspaceNames: ["North Team", "North  Team"],
      })
      expect(await screen.findByText("Review what will be deleted and what will stay.")).toBeVisible()
      await openDelete()
      await waitFor(() => expect(client.getQueryData(["me"])).toMatchObject({
        workspace: { id: "workspace-1", name: "North Team" },
      }))
      expect(readPreview).toHaveBeenCalledTimes(1)

      if (path === "retry") {
        expect(await screen.findByText("Couldn't load")).toBeVisible()
        expect(screen.queryByRole("textbox")).toBeNull()
        expect(deleteButton()).toBeDisabled()
        workspace = "workspace-2"
        await userEvent.click(screen.getByRole("button", { name: "Retry" }))
      } else {
        if (path === "ready") {
          expect(await screen.findByText(lineA)).toBeVisible()
          await userEvent.type(await confirmation(), "user-1")
          expect(deleteButton()).toBeEnabled()
        } else {
          expect(deleteButton()).toBeDisabled()
        }
        await userEvent.click(screen.getByRole("button", { name: "Cancel" }))
        workspace = "workspace-2"
        await openDelete()
      }

      expect(readPreview).toHaveBeenCalledTimes(2)
      expect(deleteButton()).toBeDisabled()
      expect(screen.queryByRole("textbox")).toBeNull()
      expect(api.post).not.toHaveBeenCalled()

      await act(async () => { fresh.resolve(second) })
      const dialog = within(await screen.findByRole("dialog"))
      const place = await dialog.findByText(lineB)
      expect(place).toBeVisible()

      if (path === "pending") {
        await act(async () => { abandoned.resolve(first) })
      }
      expect(dialog.getByText(lineB)).toBeVisible()

      expect(client.getQueryData(["me"])).toMatchObject({
        workspace: { id: "workspace-1", name: "North Team" },
      })
      expect(client.getQueryData(["profile"])).toMatchObject({ name: "user-1" })
      expect(dialog.queryByText(lineA)).toBeNull()
      expect(dialog.getByText("2 routines")).toBeVisible()
      expect(dialog.getByText("3 conversations shared with other people")).toBeVisible()

      const field = dialog.getByRole("textbox", { name: "Type user-1 to confirm" })
      expect(field).toHaveAccessibleDescription(lineB)
      expect(place.compareDocumentPosition(field) & Node.DOCUMENT_POSITION_FOLLOWING)
        .toBeTruthy()
      expect(field).toHaveValue("")
      expect(deleteButton()).toBeDisabled()
      expect(api.post).not.toHaveBeenCalled()

      await userEvent.type(field, "user-1")
      expect(deleteButton()).toBeEnabled()
      expect(dialog.getByText(lineB)).toBeVisible()
      expect(dialog.queryByText(lineA)).toBeNull()
      expect(field).toHaveAccessibleDescription(lineB)
      expect(readPreview).toHaveBeenCalledTimes(2)
      await userEvent.click(deleteButton())
      expect(api.post).toHaveBeenCalledExactlyOnceWith("/api/profile/delete", {
        confirm: "user-1",
        account_id: B,
      })
      await waitFor(() =>
        expect(location.assign).toHaveBeenCalledExactlyOnceWith("/signed-out"),
      )
    },
  )

  it.each([
    "account_id",
    "workspace_name",
    "place_label",
    "display_name",
  ] as const)("cannot confirm without %s", async (field) => {
    const incomplete: Partial<DeletePreview> = { ...preview }
    delete incomplete[field]
    view({ readPreview: () => incomplete })
    await openDelete()
    expect(await screen.findByText("Couldn't load")).toBeVisible()
    expect(screen.queryByRole("textbox")).toBeNull()
    expect(deleteButton()).toBeDisabled()
    expect(api.post).not.toHaveBeenCalled()
  })

  it.each([
    { account_id: "invalid" },
    { workspace_name: " " },
    { place_label: "" },
    { display_name: " " },
  ])("rejects an unusable identity (%j)", async (bad) => {
    view({ readPreview: () => ({ ...preview, ...bad }) })
    await openDelete()
    expect(await screen.findByText("Couldn't load")).toBeVisible()
    expect(screen.queryByRole("textbox")).toBeNull()
    expect(deleteButton()).toBeDisabled()
    expect(api.post).not.toHaveBeenCalled()
  })

  it("keeps loading, failed and paused previews closed to deletion", async () => {
    const loading = deferred<DeletePreview>()
    const readPreview = vi.fn<() => Promise<DeletePreview>>()
      .mockReturnValueOnce(loading.promise)
      .mockRejectedValueOnce(new ApiError(403, "That isn't here any more."))
      .mockResolvedValueOnce({ ...sameCounts, enabled: false })
    view({ readPreview })
    await openDelete()
    expect(screen.getByRole("status", { name: "Loading" })).toBeVisible()
    expect(deleteButton()).toBeDisabled()
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }))
    await act(async () => { loading.resolve(preview) })

    await openDelete()
    expect(await screen.findByText("Couldn't load")).toBeVisible()
    expect(screen.getByText("That isn't here any more.")).toBeVisible()
    expect(deleteButton()).toBeDisabled()
    await userEvent.click(screen.getByRole("button", { name: "Retry" }))
    expect(await screen.findByText("Deleting is paused. Ask an admin.")).toBeVisible()
    expect(screen.getByText("Your account in South (web app)")).toBeVisible()
    expect(screen.queryByRole("textbox")).toBeNull()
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
