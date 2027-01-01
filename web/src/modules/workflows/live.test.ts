import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { renderHook, waitFor } from "@testing-library/react"
import { createElement, type ReactNode } from "react"
import { afterEach, describe, expect, it, vi } from "vitest"

import type { Msg } from "@/modules/chat/types"
import { events, json } from "@/test/render"
import type { DraftEditor } from "./api"
import { changedNodes, EDIT_TOOL, editCount, useLiveDraft } from "./live"
import type { Spec, WorkflowChat } from "./types"

const spec = (nodes: Spec["nodes"]): Spec => ({ schema: "daimon.workflow/v1", name: "W", visibility: "private", start: "a", nodes })
const reply = (...steps: [string, "running" | "done"][]): Msg => ({
  id: "m", role: "assistant", content: "", created_at: "", steps: steps.map(([tool, status], i) => ({ id: String(i), label: tool, tool, status })),
})

describe("live draft", () => {
  it("counts only finished edits in the running reply", () => {
    expect(editCount([])).toBe(0)
    expect(editCount([reply(["read_workflow_draft", "done"], [EDIT_TOOL, "running"])])).toBe(0)
    expect(editCount([reply([EDIT_TOOL, "done"], [EDIT_TOOL, "done"], [EDIT_TOOL, "running"])])).toBe(2)
  })

  it("lists steps that were added or changed, not removed ones", () => {
    const base = spec({ a: { kind: "agent", next: "b" }, b: { kind: "finish" }, c: { kind: "finish" } })
    const next = spec({ a: { kind: "agent", next: "d", title: "A" }, b: { kind: "finish" }, d: { kind: "finish" } })
    expect(changedNodes(base, next)).toEqual(["a", "d"])
  })

  it("asks the agent the chat shows", async () => {
    const posted = vi.fn()
    vi.stubGlobal("fetch", vi.fn(async (_: string, init?: RequestInit) => {
      if (init?.method !== "POST") return json({ detail: "Not found" }, 404)
      posted(JSON.parse(String(init.body)))
      return events([{ type: "done", message: reply() }])
    }))
    const editor = { settle: async () => undefined, dirty: () => false, revision: () => 1, adopt: () => undefined, save: () => undefined } as unknown as DraftEditor
    const chat = { session_id: "s-ask", agent: { id: "ag_1", name: "Ann" } } as unknown as WorkflowChat
    const qc = new QueryClient()
    const wrapper = ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client: qc }, children)
    const { result } = renderHook(() => useLiveDraft("w", editor, spec({ a: { kind: "finish" } }), chat, null), { wrapper })
    result.current.ask("Add a step")
    await waitFor(() => expect(posted).toHaveBeenCalledWith(expect.objectContaining({ content: "Add a step", agent_id: "ag_1" })))
  })
})

afterEach(() => vi.unstubAllGlobals())
