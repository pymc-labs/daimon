import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query"

import { api } from "@/lib/api"

import type { Connection, ConnectionRequest, ConnectionStatus, ConnectionTool, Level, MessageSettings, RequestKind, Share, SignIn, SkillsMode, ToolKind } from "./types"

export const BASE = "/api/integrations/connections"
export const KEY = ["integrations", "connections"]

export const SIGN_IN: Record<SignIn, string> = {
  none: "None", key: "Shared key", person: "Each person signs in", signed: "Automatic",
}
export const LEVEL: Record<Level, string> = { none: "No access", ask: "Ask first", full: "Full access" }
export const KIND: Record<ToolKind, string> = { read: "Reads", change: "Changes things" }
export const SKILLS: Record<SkillsMode, string> = { review: "Wait for review", free: "Flow freely" }
export const STATUS: Record<ConnectionStatus, string> = { ready: "Ready", needs_key: "Needs a key", waiting: "Waiting", review: "Needs review", paused: "Paused", withdrawn: "Not set up any more" }
export const REQUEST_KIND: Record<RequestKind, string> = { share: "Share", tools: "New tools", skills: "New skills" }

/** A level never goes above what a tool may have: one that always asks a person stops at ask. */
export const cap = (t: ConnectionTool, k: Level): Level => (t.highest === "ask" && k === "full" ? "ask" : k)
export type Picked = Record<string, Level>
/** What an approval gives each waiting tool: the level the admin picked, else the suggested one. */
export const proposedLevels = (c: Connection, picked: Picked): Picked =>
  Object.fromEntries(c.tools.filter((t) => t.level === null).map((t) => [t.name, cap(t, picked[t.name] ?? t.suggested ?? "ask")]))
/** The digest of every wording shown: what a write may cover. */
export const seenTools = (c: Connection) => c.tools.map((t) => t.digest)
/** The digest of every tool wording and skill the panel shows: what an Approve in it may cover. */
export const seenPanel = (c: Connection) => [...seenTools(c), ...c.skill_list.map((s) => s.digest)]

/** Who a share is for, in words. */
export const who = (s: Share) => (s.audience === "everyone" ? "Everyone" : (s.person ?? s.space)!.name)
/** Who an approved share reaches, in a few words. */
export const sharedWith = (shares: Share[]) => shares.filter((s) => s.state === "approved").map(who).join(", ") || null

/** Refetch the list, the open connection and the requests after a write. */
export function useRefresh() {
  const qc = useQueryClient()
  return () => qc.invalidateQueries({ queryKey: KEY })
}

/** A write that refreshes the screen, also when it fails: a list that changed shows as it stands. `done` says what happened. `inline` keeps a failure out of the toasts, for a form that shows it. */
export function useWrite<V = void, R = unknown>(fn: (v: V) => Promise<R>, done?: (r: R) => void, inline?: boolean) {
  const refresh = useRefresh()
  return useMutation({ mutationFn: fn, onSuccess: (r) => { void refresh(); done?.(r) }, onError: () => { void refresh() }, meta: { inline } })
}

/** Opens a tab for a link that is still being made: inside the click, so a pop-up blocker allows it. */
export function linkTab() {
  const tab = window.open("", "_blank")
  return (link: string | null) => {
    if (!link) tab?.close()
    else if (tab) { tab.opener = null; tab.location.href = link } else window.location.assign(link)
  }
}

/** The requests waiting for an admin; only an admin may read them. */
export const useRequests = (enabled = true) => useQuery({ queryKey: [...KEY, "requests"], queryFn: () => api.get<ConnectionRequest[]>(`${BASE}/requests`), enabled })

/** The private messages a person gets, and for an admin who gets the rest. */
export const useMessages = () => useQuery({ queryKey: [...KEY, "messages"], queryFn: () => api.get<MessageSettings>(`${BASE}/messages`), retry: false })
