import { describe, expect, it } from "vitest"

import { SPECS } from "@/mock/workflows-specs"
import { CATALOG, newGrants } from "@/mock/workflows"
import { lineDiff, reviewDiff, reviewCount, trimContext } from "./review"
import { clone } from "./spec"

describe("lineDiff", () => {
  it("marks added, removed and kept lines", () => {
    expect(lineDiff("a\nb\nc", "a\nx\nc\nd")).toEqual([
      { op: "keep", text: "a" }, { op: "del", text: "b" }, { op: "add", text: "x" }, { op: "keep", text: "c" }, { op: "add", text: "d" },
    ])
  })
  it("trims to the changes and one line around them", () => {
    const t = trimContext(lineDiff("1\n2\n3\n4\n5\n6", "1\n2\n3\n4\n5\n6!"))
    expect(t.map((l) => l.text)).toEqual(["5", "6", "6!"])
  })
})

describe("reviewDiff", () => {
  const live = SPECS.lead
  it("is empty for the same spec", () => expect(reviewCount(reviewDiff(live, clone(live)))).toBe(0))

  it("calls out instruction, route and added node changes", () => {
    const s = clone(live)
    s.nodes.research!.instructions = "Find the company.\nContact nobody.\n"
    s.nodes.research!.routes!.unqualified = { to: "tag_spam", when: "Spam" }
    s.nodes.tag_spam = { kind: "action", title: "Tag as spam", tool: "hubspot/tag_contact", args: { tag: "spam" } }
    const r = reviewDiff(live, s)
    const research = r.nodes.find((n) => n.id === "research")!
    expect(research.effect).toBe("changed")
    expect(research.instructions?.some((l) => l.op === "del")).toBe(true)
    expect(research.changes.find((c) => c.label === "Route unqualified")?.to).toBe("Tag as spam")
    const added = r.nodes.find((n) => n.id === "tag_spam")!
    expect(added.effect).toBe("added")
    expect(added.changes.map((c) => c.label)).toContain("Tool")
  })

  it("words agent and post fields as the inspector does", () => {
    const s = clone(live)
    s.nodes.research = { ...s.nodes.research!, agent: "mmm", at: "C0SALES", writes: "policy", memory: "personal", session: "fresh", builtins: "read", timeout: "15m", retry: { attempts: 3 }, budget_usd: 0.004 }
    s.limits = { ...s.limits, budget_usd: 2.5 }
    s.nodes.send = { kind: "post", to: "owner", as_agent: "sales", message: "Hi" }
    const r = reviewDiff(live, s, { catalog: CATALOG })
    const at = (id: string) => Object.fromEntries(r.nodes.find((n) => n.id === id)!.changes.map((c) => [c.label, c.to]))
    expect(at("research")).toMatchObject({ Agent: "MMM Analyst", "Works in": "#sales", Writes: "As the server allows", "Personal memory": "On", Session: "Fresh", "Built-ins": "Read", Timeout: "15m", Tries: "3", Budget: "<$0.01" })
    expect(r.access.find((c) => c.label === "Run budget")?.to).toBe("$2.50")
    expect(at("send")).toMatchObject({ "Post to": "Owner", "Post as": "Sales Desk" })
  })

  it("words a contained step, alone and in a For each", () => {
    const s = clone(live)
    s.nodes.research = { ...s.nodes.research!, contained: { profile: "closed" } }
    s.nodes.each = { kind: "for_each", items: "${{ inputs.things }}", do: { kind: "agent", instructions: "Look up.", contained: { profile: "lookup" } } }
    const r = reviewDiff(live, s)
    expect(r.nodes.find((n) => n.id === "research")!.changes).toEqual([{ label: "Contained", from: null, to: "Closed" }])
    expect(r.nodes.find((n) => n.id === "each")!.changes).toContainEqual({ label: "Each item contained", from: null, to: "Lookup" })
  })

  it.each([[{}, "{}"], ["closed", "closed"]])("words an unfinished contained field %j as text", (contained, to) => {
    const s = clone(live)
    s.nodes.research = { ...s.nodes.research!, contained } as unknown as (typeof s.nodes)[string]
    s.nodes.each = { kind: "for_each", items: "${{ inputs.things }}", do: { kind: "agent", instructions: "Look up.", contained } } as unknown as (typeof s.nodes)[string]
    const r = reviewDiff(live, s)
    expect(r.nodes.find((n) => n.id === "research")!.changes).toEqual([{ label: "Contained", from: null, to }])
    expect(r.nodes.find((n) => n.id === "each")!.changes).toContainEqual({ label: "Each item contained", from: null, to })
  })

  it("words a reaction on a post and on a finish", () => {
    const s = clone(live)
    s.nodes.react = { kind: "post", to: "origin", react: "🐢" }
    s.nodes.done = { kind: "finish", deliver: { to: "origin", react: "🏖️" } }
    const r = reviewDiff(live, s)
    const at = (id: string) => Object.fromEntries(r.nodes.find((n) => n.id === id)!.changes.map((c) => [c.label, c.to]))
    expect(at("react")).toMatchObject({ Reaction: "🐢" })
    expect(at("done")).toMatchObject({ Reaction: "🏖️" })
  })

  it("words a rule per write tool, who answers and where", () => {
    const s = clone(live)
    s.nodes.research = { ...s.nodes.research!, writes: { "gmail/send_message": "allow", "*": "ask" }, review: ["owner"], ask_in: "thread" }
    const at = Object.fromEntries(reviewDiff(live, s, { catalog: CATALOG }).nodes.find((n) => n.id === "research")!.changes.map((c) => [c.label, c.to]))
    expect(at).toMatchObject({ "Writes Send email": "Allow", "Writes other tools": "Ask", Approvers: "Owner", "Ask in": "Thread" })
  })

  it("words what other tools do, on a step and as the workflow's default", () => {
    const s = clone(live)
    s.defaults = { ...s.defaults, other_tools: "ask" }
    s.nodes.research = { ...s.nodes.research!, other_tools: "stop" }
    const r = reviewDiff(live, s)
    expect(r.nodes.find((n) => n.id === "research")!.changes).toContainEqual({ label: "Other tools", from: null, to: "Stop the step" })
    expect(r.access).toContainEqual({ label: "Other tools", from: null, to: "Ask whoever published it" })
  })

  it("reports removed nodes and trigger and access changes", () => {
    const s = clone(live)
    delete s.nodes.send
    s.triggers = [{ ...s.triggers![0]!, verify: "github" }]
    s.visibility = "private"
    const r = reviewDiff(live, s, { catalog: CATALOG })
    expect(r.nodes.find((n) => n.id === "send")?.effect).toBe("removed")
    expect(r.triggers[0]).toMatchObject({ effect: "changed", changes: [{ label: "Verification", to: "github" }] })
    expect(r.access).toEqual([{ label: "Visibility", from: "shared", to: "private" }])
  })
})

describe("newGrants", () => {
  it("is empty when nothing is added", () => expect(newGrants(SPECS.triage, clone(SPECS.triage))).toEqual([]))
  it("holds every grant of a first version", () => expect(newGrants(null, SPECS.triage).length).toBeGreaterThan(0))
  it("lists only grants the live version lacked", () => {
    const s = clone(SPECS.lead)
    s.nodes.tag_spam = { kind: "action", title: "Tag as spam", tool: "hubspot/tag_contact", args: { tag: "spam" } }
    s.nodes.research!.routes!.unqualified = "tag_spam"
    expect(newGrants(SPECS.lead, s)).toEqual([{ kind: "unattended_write", node: "tag_spam", detail: "hubspot/tag_contact" }])
  })
})
