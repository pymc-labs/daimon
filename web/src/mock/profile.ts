// Profile: the signed-in person's own memory, accounts, keys and deletion.
import { http, HttpResponse, type HttpHandler } from "msw"

import type { Me } from "@/lib/types"
import { PLATFORMS } from "@/modules/channels/lib"
import type { DeletePreview, Profile } from "@/pages/Profile"
import { unauthorized, wait } from "./util"
import { me, PEOPLE, WORKSPACES } from "./world"

const ago = (h: number) => new Date(Date.now() - h * 3_600_000).toISOString()
const ahead = (d: number) => new Date(Date.now() + d * 86_400_000).toISOString()
const GONE = () => HttpResponse.json({ detail: "That isn't here any more." }, { status: 404 })

const daimon = { id: "ag_default", name: "Daimon" }
const mmm = { id: "ag_mmm", name: "MMM Analyst" }

const state: Profile = {
  name: "",
  memory: [
    { agent: daimon, files: ["/style.md", "/projects/larkspur.md", "/people/team.md"] },
    { agent: mmm, files: ["/priors.md"] },
  ],
  connections: [
    { kind: "microsoft", label: "Microsoft 365", agent: null, key: "" },
    { kind: "mcp", label: "Linear", agent: daimon, key: "https://mcp.linear.app/sse" },
    { kind: "mcp", label: "Notion", agent: daimon, key: "https://mcp.notion.com/mcp" },
  ],
  sign_ins: [],
  chat_accounts: [{ platform: "discord", name: "maya.l" }],
  keys: [
    { id: "k1", agent: mmm, client: "claude-code", created_at: ago(30), expires_at: ahead(9), bound: false },
    { id: "k2", agent: daimon, client: "token", created_at: ago(200), expires_at: ahead(2), bound: true },
  ],
}

const preview: Pick<DeletePreview, "enabled" | "scope" | "held" | "kept"> = {
  enabled: true,
  scope: [
    "This deletes Daimon's records about you and tries to delete your conversations stored at Anthropic. It tries the same at OpenAI.",
    "Shared agents and their memory stay, and other people may keep using them.",
  ],
  held: ["1 linked account", "2 routines", "saved settings", "1 saved Microsoft account", "14 saved conversations"],
  kept: ["3 conversations shared with other people"],
}

function deleteAccountId(person: Me): string {
  const personIndex = PEOPLE.findIndex(({ id }) => id === person.id)
  const workspaceIndex = WORKSPACES.findIndex(({ id }) => id === person.workspace.id)
  const pair = personIndex * WORKSPACES.length + workspaceIndex + 1
  return `00000000-0000-0000-0000-${pair.toString(16).padStart(12, "0")}`
}

const placeLabels: Record<Me["workspace"]["platform"], string> = {
  discord: `${PLATFORMS.discord} server`,
  slack: `${PLATFORMS.slack} workspace`,
  teams: `${PLATFORMS.teams} organisation`,
  web: "web app",
}

function placeNameKey(name: string): string {
  const clean = name
    .replace(/[\p{White_Space}\u001c-\u001f]/gu, " ")
    .replace(/[\p{Cc}\p{Cf}\u034f\p{Variation_Selector}]/gu, "")
    .normalize("NFKC")
    .replace(/ +/g, " ")
    .trim()

  return Array.from(clean, (c) => {
    if (c === "\u0131") return c
    if (/\p{Script=Cherokee}/u.test(c)) return c.toUpperCase()
    return c.toLowerCase().toUpperCase().toLowerCase()
  }).join("")
}

function deletePreview(person: Me): DeletePreview {
  const w = person.workspace
  const name = w.name.replace(
    /^[\p{White_Space}\u001c-\u001f]+|[\p{White_Space}\u001c-\u001f]+$/gu,
    "",
  )
  const label = placeLabels[w.platform]
  const key = placeNameKey(w.name)
  const repeated = person.workspaces.some(
    (other) =>
      other.id !== w.id &&
      placeLabels[other.platform] === label &&
      placeNameKey(other.name) === key,
  )
  const reference = `#${w.id.replaceAll("-", "").slice(0, 8)}`
  return {
    ...preview,
    account_id: deleteAccountId(person),
    workspace_name: !key ? reference : repeated ? `${name} ${reference}` : name,
    place_label: label,
    display_name: person.name,
  }
}

const uuid = "[0-9A-Fa-f]{8}(?:-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}"
const accountIdFormat = new RegExp(`^(?:${uuid}|\\{${uuid}\\}|urn:uuid:${uuid}|[0-9A-Fa-f]{32})$`)

export const profileHandlers: HttpHandler[] = [
  http.get("/api/profile", async () => {
    await wait()
    const user = me()
    return HttpResponse.json({
      ...state,
      name: user?.name ?? "",
      sign_ins: (user?.identities ?? []).map((i, n) => ({ id: `i${n}`, provider: i.provider, label: i.label })),
    })
  }),
  http.post("/api/profile/memory/:id/forget", async ({ params }) => {
    await wait(300)
    const i = state.memory.findIndex((m) => m.agent.id === params.id)
    if (i < 0) return GONE()
    const [gone] = state.memory.splice(i, 1)
    return HttpResponse.json({ removed: gone!.files.length })
  }),
  http.post("/api/profile/connections/disconnect", async ({ request }) => {
    await wait(300)
    const b = (await request.json()) as { kind: string; agent_id?: string; key?: string }
    const i = state.connections.findIndex((c) => c.kind === b.kind && (c.agent?.id ?? undefined) === (b.agent_id ?? undefined) && c.key === (b.key ?? ""))
    if (i < 0) return GONE()
    state.connections.splice(i, 1)
    return HttpResponse.json({ ok: true })
  }),
  http.delete("/api/profile/sign-ins/:id", async () => {
    await wait(200)
    return HttpResponse.json({ detail: "This is your only sign-in. Add another before removing it." }, { status: 409 })
  }),
  http.delete("/api/profile/keys/:id", async ({ params }) => {
    await wait(200)
    const i = state.keys.findIndex((k) => k.id === params.id)
    if (i < 0) return GONE()
    state.keys.splice(i, 1)
    return HttpResponse.json({ ok: true })
  }),
  http.get("/api/profile/delete", async () => {
    await wait()
    const person = me()
    if (!person) return unauthorized("Sign in to continue.")
    return HttpResponse.json(deletePreview(person))
  }),
  http.post("/api/profile/delete", async ({ request }) => {
    await wait(500)
    const person = me()
    if (!person) return unauthorized("Sign in to continue.")
    const b = (await request.json()) as { confirm: string; account_id?: unknown }
    if (typeof b.account_id !== "string" || !accountIdFormat.test(b.account_id)) {
      return HttpResponse.json({
        detail: "This page is out of date. Nothing was deleted. Reload the page and try again.",
      }, { status: 422 })
    }
    if (!preview.enabled) {
      return HttpResponse.json({ detail: "Deleting your data is paused. Ask an admin." }, { status: 403 })
    }
    const accountId = b.account_id.replace(/^urn:uuid:|[{}-]/g, "").toLowerCase()
    if (accountId !== deleteAccountId(person).replaceAll("-", "")) {
      return HttpResponse.json({ detail: "That isn't here any more." }, {
        status: 403,
        headers: { "X-Daimon-Error": "stale_delete_preview" },
      })
    }
    if (b.confirm.trim().toLowerCase() !== person.name.trim().toLowerCase()) {
      return HttpResponse.json({ detail: "Type your name exactly to confirm." }, { status: 422 })
    }
    return HttpResponse.json({ ok: true, receiver_cleanup_queued: false, warnings: [] })
  }),
]
