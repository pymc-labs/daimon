import { describe, expect, it } from "vitest"

import { SPECS } from "@/mock/workflows-specs"
import type { Field, Node, Spec } from "./types"
import { diff, insertNode, keepRequired, outputFields, removeNode, renameField, ruleAt, safety, scopeText, setAnswer, setRule, validate } from "./spec"

const codes = (s: Parameters<typeof validate>[0]) => validate(s).errors.map((p) => `${p.code}:${p.node ?? ""}`)

describe("validate", () => {
  it("passes every seeded spec", () => {
    for (const [k, s] of Object.entries(SPECS)) expect(validate(s).errors, k).toEqual([])
  })

  it("finds unreachable steps, a missing Finish and unknown refs", () => {
    const s = structuredClone(SPECS.content)
    s.nodes.orphan = { kind: "agent", inputs: { x: "${{ steps.nope.output.x }}" }, next: "done" }
    s.nodes.write!.inputs = { ...s.nodes.write!.inputs, extra: "${{ inputs.missing }}" }
    expect(codes(s)).toEqual(expect.arrayContaining(["unreachable:orphan", "unknown_ref:orphan", "unknown_ref:write"]))
    for (const [id, n] of Object.entries(s.nodes)) if (n.kind === "finish") delete s.nodes[id]
    expect(codes(s)).toEqual(expect.arrayContaining(["no_finish:"]))
  })

  it("flags a loop without max visits and a dead end", () => {
    const s = structuredClone(SPECS.content)
    delete s.nodes.write!.max_visits
    expect(codes(s)).toContain("loop_limit:write")
    delete s.nodes.create_page!.next
    expect(codes(s)).toContain("dead_end:create_page")
  })

  it("keeps a spec valid when a step is inserted on an edge and removed again", () => {
    const t = insertNode(SPECS.content, { from: "approve", slot: "routes.approve", to: "create_page" }, "action")
    expect(t.spec.nodes.approve!.routes!.approve).toBe(t.id)
    expect(codes(removeNode(t.spec, t.id))).toEqual([])
  })

  it("inserts the Ask a person preset and keeps its way out when the answer changes", () => {
    const t = insertNode(SPECS.content, { from: "approve", slot: "routes.approve", to: "create_page" }, "approval", "ask")
    const n = t.spec.nodes[t.id]!
    expect(n).toMatchObject({ answer: "text", next: "create_page" })
    setAnswer(n, "choice")
    expect(n).toMatchObject({ answer: "choice", routes: { option_1: "create_page", option_2: "create_page" }, next: undefined })
    setAnswer(n, "approve")
    expect(n).toMatchObject({ answer: undefined, routes: { approve: "create_page", reject: "create_page" } })
  })

  it("taints the answer of an approval that takes data from someone who is not an owner or editor", () => {
    const s: Spec = {
      schema: "daimon.workflow/v1", name: "W", visibility: "private", start: "review",
      nodes: {
        review: { kind: "approval", approvers: ["owner"], form: { note: { type: "string" } }, routes: { approve: "send", reject: "done" } },
        send: { kind: "action", tool: "gmail/send_message", args: { body: "${{ steps.review.output.note }}" }, next: "done" },
        done: { kind: "finish" },
      },
    }
    const review = s.nodes.review!
    expect(safety(s).classes.send).not.toContain("U")
    review.approvers = ["person:p_1"]
    expect(safety(s).classes.send).toContain("U")
  })

  it("taints the answers of a For each that asks each item's people for data", () => {
    const ask: Node = { kind: "approval", approvers: ["${{ item }}"], answer: "text" }
    const s: Spec = {
      schema: "daimon.workflow/v1", name: "W", visibility: "private", start: "ask",
      nodes: {
        ask: { kind: "for_each", items: "${{ inputs.people }}", do: ask, next: "send" },
        send: { kind: "action", tool: "gmail/send_message", args: { body: "${{ steps.ask.output }}" }, next: "done" },
        done: { kind: "finish" },
      },
    }
    expect(safety(s).classes.send).toContain("U")
  })

  it("lists an item's choice answers from its options", () => {
    expect(outputFields({ kind: "approval", answer: "choice", options: ["yes", "no"] }).route).toEqual({ enum: ["yes", "no"] })
  })

  it("marks a changed workflow waiver", () => {
    const base = structuredClone(SPECS.content)
    expect(diff(base, { ...base, untrusted_waiver: "Replies only to the sender." })).toContainEqual(expect.objectContaining({ field: "untrusted_waiver" }))
  })
})

describe("loops and scoped grants", () => {
  const loop = (timeout?: { after: string; route: string }): Spec => ({
    schema: "daimon.workflow/v1", name: "loop", start: "work",
    nodes: {
      work: { kind: "agent", agent: "a", instructions: "Go", next: "ask" },
      ask: { kind: "approval", answer: "choice", routes: { again: "work", stop: "done" }, ...(timeout ? { timeout } : {}) },
      done: { kind: "finish" },
    },
  })

  it("counts an approval as a person gate unless its timeout route stays in the loop", () => {
    expect(codes(loop())).not.toContain("loop_limit:work")
    expect(codes(loop({ after: "1d", route: "stop" }))).not.toContain("loop_limit:work")
    expect(codes(loop({ after: "1d", route: "again" }))).toContain("loop_limit:work")
  })

  it("shows a scoped write's limits and free arguments in words", () => {
    expect(scopeText({ tool: "mail/send_reply", where: { to: { in: ["a@x.org"], domains: ["example.com"] } }, free: ["subject", "body"] })).toBe(
      "mail/send_reply: to is a@x.org or is an address at example.com. Any text in subject, body.",
    )
  })

  it("gives a scoped write grant the same words as the limits", () => {
    const scope = { tool: "mail/send_reply", where: { to: { domains: ["example.com"] } }, free: ["body"] }
    const s: Spec = {
      schema: "daimon.workflow/v1", name: "reply", start: "send",
      nodes: { send: { kind: "action", tool: "mail/send_reply", writes_to: [scope], next: "done" }, done: { kind: "finish" } },
    }
    expect(safety(s).grants).toContainEqual({ kind: "scoped_write", node: "send", detail: scopeText(scope) })
  })
})

describe("write rules per tool", () => {
  it("reads a tool's rule and keeps only the entries that differ from it", () => {
    const n: Node = { kind: "agent", writes: "propose", review: "auto" }
    expect(ruleAt(n, "gmail/send_message")).toBe("ask")
    setRule(n, "gmail/send_message", "allow")
    expect(n).toEqual({ kind: "agent", writes: { "*": "ask", "gmail/send_message": "allow" } })
    setRule(n, "gmail/send_message", "ask")
    setRule(n, "*", "refuse")
    expect(n.writes).toBeUndefined()
    expect(ruleAt({ kind: "agent", writes: "policy" }, "*")).toBe("")
  })

  it("leaves the server's policy only through the rule for every tool", () => {
    const n: Node = { kind: "agent", writes: "policy" }
    setRule(n, "gmail/send_message", "allow")
    expect(n.writes, "one tool cannot silently refuse all others").toBe("policy")
    setRule(n, "*", "ask")
    expect(n.writes).toEqual({ "*": "ask" })
  })

  it("names each tool the step may send unasked in its grant", () => {
    const s: Spec = {
      schema: "daimon.workflow/v1", name: "send", start: "a",
      nodes: { a: { kind: "agent", writes: { "gmail/send_message": "allow", "linear/create_issue": "ask" }, next: "done" }, done: { kind: "finish" } },
    }
    expect(safety(s).grants).toEqual([{ kind: "unattended_write", node: "a", detail: "gmail/send_message" }])
  })
})

describe("renameField", () => {
  const str = { type: "string" } as const
  it("renames in place and refuses a name already in use", () => {
    expect(Object.keys(renameField({ a: str, b: str, c: str }, "b", "x")!)).toEqual(["a", "x", "c"])
    expect(renameField({ a: str, b: { type: "number" } }, "b", "a")).toBeNull()
  })
})

describe("keepRequired", () => {
  const str: Field = { type: "string" }
  it("follows a renamed field and drops a removed one", () => {
    expect(keepRequired({ a: str, c: str }, ["b"], ["b", "c"])).toEqual(["c"])
    expect(keepRequired({ a: str }, ["a", "b"])).toEqual(["a"])
  })
  it("follows a rename that reorders the keys", () => {
    // An integer-like name sorts first, so "b" -> "1" moves it ahead of "a".
    const now = Object.fromEntries([["a", str], ["1", str]])
    expect(Object.keys(now)).toEqual(["1", "a"])
    expect(keepRequired(now, ["b"], ["b", "1"])).toEqual(["1"])
  })
  it("leaves every-field-required alone", () => {
    expect(keepRequired({ a: str }, undefined)).toBeUndefined()
  })
})
