import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { toast } from "sonner"
import { beforeEach, describe, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import { ThreadModel } from "./ThreadModel"

globalThis.ResizeObserver ??= class { observe() {} unobserve() {} disconnect() {} } as unknown as typeof ResizeObserver
Element.prototype.scrollIntoView ??= () => {}

vi.mock("@/lib/api", () => ({ api: { get: vi.fn(), put: vi.fn() } }))
vi.mock("sonner", () => ({ toast: { success: vi.fn(), error: vi.fn() } }))

const models = {
  current: null,
  choices: [
    { value: "anthropic:claude-haiku-5-5", label: "Haiku 5.5", price: "$1 / $5", provider: "anthropic", group: "Anthropic" },
    { value: "openai:gpt-6-luna", label: "GPT-6 Luna", price: "$2 / $10", provider: "openai", group: "OpenAI" },
    { value: "selfhosted:openrouter/qwen/qwen-coder:free", label: "Qwen Coder", price: "Free", provider: "selfhosted", group: "Self-hosted: openrouter" },
  ],
}
const open = async () => {
  const qc = new QueryClient()
  render(<QueryClientProvider client={qc}><ThreadModel sid="s1" agent="ag_1" model="Sonnet 5.5" /></QueryClientProvider>)
  await userEvent.click(screen.getByRole("button", { name: "Chat model" }))
  return vi.spyOn(qc, "invalidateQueries")
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.mocked(api.get).mockResolvedValue(models as never)
  vi.mocked(api.put).mockResolvedValue({ note: "This conversation runs on GPT-6 Luna from the next reply. Memory is off there." } as never)
})

describe("ThreadModel", () => {
  it("lists the catalog with prices", async () => {
    await open()
    expect(await screen.findByText("GPT-6 Luna")).toBeInTheDocument()
    expect(screen.getByText("$2 / $10")).toBeInTheDocument()
  })

  it("keeps a pick on the agent's own provider at once", async () => {
    const invalidate = await open()
    await userEvent.click(await screen.findByText("Haiku 5.5"))
    await vi.waitFor(() => expect(api.put).toHaveBeenCalledWith("/api/chat/sessions/s1/model", { value: "anthropic:claude-haiku-5-5", agent_id: "ag_1" }))
    await vi.waitFor(() => expect(invalidate, "the chat refreshes").toHaveBeenCalledWith({ queryKey: ["chat", "session", "s1"] }))
    expect(invalidate, "the header's thread list refreshes").toHaveBeenCalledWith({ queryKey: ["chat", "sessions"] })
  })

  it("keeps a cross-provider pick at once and says what is off as information", async () => {
    await open()
    await userEvent.click(await screen.findByText("GPT-6 Luna"))
    await vi.waitFor(() => expect(api.put, "no card first").toHaveBeenCalledWith("/api/chat/sessions/s1/model", { value: "openai:gpt-6-luna", agent_id: "ag_1" }))
    expect(api.get, "no preview fetched").toHaveBeenCalledTimes(1)
    expect(toast.success, "the note names what is off").toHaveBeenCalledWith(expect.stringContaining("Memory is off there."))
    expect(screen.queryByRole("button", { name: "Switch" }), "no switch card").not.toBeInTheDocument()
  })

  it("keeps a self-hosted pick with its whole id", async () => {
    await open()
    expect(await screen.findByText("Self-hosted: openrouter")).toBeInTheDocument()
    await userEvent.click(screen.getByText("Qwen Coder"))
    await vi.waitFor(() => expect(api.put).toHaveBeenCalledWith("/api/chat/sessions/s1/model", { value: "selfhosted:openrouter/qwen/qwen-coder:free", agent_id: "ag_1" }))
  })

  it("offers nothing to pick where the chat's agent is not open to the person", async () => {
    vi.mocked(api.get).mockRejectedValue(new Error("No agent is available to you. Ask an admin."))
    await open()
    expect(await screen.findByText("No agent is available to you. Ask an admin.")).toBeInTheDocument()
    expect(screen.queryByText("Agent default")).not.toBeInTheDocument()
  })

  it("offers nothing where another agent answers by the time it opens, and reads the chat again", async () => {
    vi.mocked(api.get).mockRejectedValue(new Error("This changed since you looked. Try again."))
    const qc = new QueryClient()
    const invalidate = vi.spyOn(qc, "invalidateQueries")
    render(<QueryClientProvider client={qc}><ThreadModel sid="s1" agent="ag_1" model="Sonnet 5.5" /></QueryClientProvider>)
    await userEvent.click(screen.getByRole("button", { name: "Chat model" }))
    expect(await screen.findByText("This changed since you looked. Try again.")).toBeInTheDocument()
    expect(screen.queryByText("Agent default")).not.toBeInTheDocument()
    expect(vi.mocked(api.get).mock.calls).toEqual([["/api/chat/sessions/s1/models?agent_id=ag_1"]])
    expect(invalidate.mock.calls).toEqual([[{ queryKey: ["chat", "session", "s1"], exact: true }]])
  })

  it("withholds the choices it had when another agent answers, until that agent's are read", async () => {
    const qc = new QueryClient()
    const at = (agent: string) => <QueryClientProvider client={qc}><ThreadModel sid="s1" agent={agent} model="Sonnet 5.5" /></QueryClientProvider>
    const { rerender } = render(at("ag_1"))
    await userEvent.click(screen.getByRole("button", { name: "Chat model" }))
    expect(await screen.findByText("GPT-6 Luna")).toBeInTheDocument()

    let arrive: (read: unknown) => void = () => {}
    vi.mocked(api.get).mockReturnValue(new Promise((done) => { arrive = done }) as never)
    rerender(at("ag_2"))
    expect(await screen.findByRole("status", { name: "Loading" })).toBeInTheDocument()
    expect(screen.queryByText("GPT-6 Luna"), "the first agent's choice").not.toBeInTheDocument()
    expect(screen.queryByText("Agent default")).not.toBeInTheDocument()

    arrive({ current: null, choices: [models.choices[0]] })
    await userEvent.click(await screen.findByText("Haiku 5.5"))
    expect(screen.queryByText("GPT-6 Luna")).not.toBeInTheDocument()
    await vi.waitFor(() => expect(api.put).toHaveBeenCalledWith("/api/chat/sessions/s1/model", { value: "anthropic:claude-haiku-5-5", agent_id: "ag_2" }))
  })

  it("withholds the choices of its last opening while it checks again", async () => {
    await open()
    expect(await screen.findByText("GPT-6 Luna")).toBeInTheDocument()
    await userEvent.keyboard("{Escape}")
    let refuse: (why: Error) => void = () => {}
    vi.mocked(api.get).mockReturnValue(new Promise((_, no) => { refuse = no }) as never)
    await userEvent.click(screen.getByRole("button", { name: "Chat model" }))
    expect(await screen.findByRole("status", { name: "Loading" })).toBeInTheDocument()
    expect(screen.queryByText("GPT-6 Luna")).not.toBeInTheDocument()
    refuse(new Error("No agent is available to you. Ask an admin."))
    expect(await screen.findByText("No agent is available to you. Ask an admin.")).toBeInTheDocument()
    expect(screen.queryByText("GPT-6 Luna")).not.toBeInTheDocument()
  })

  it("says why a refused pick was not kept", async () => {
    vi.mocked(api.put).mockRejectedValue(new Error("Ask an admin."))
    await open()
    await userEvent.click(await screen.findByText("GPT-6 Luna"))
    await vi.waitFor(() => expect(toast.error, "the refusal line").toHaveBeenCalledWith("Ask an admin."))
  })
})
