export type InstallStatus = "connected" | "pending" | "failed" | "archived" | "disconnected"
export type Install = {
  platform: "discord" | "slack" | "teams"
  name: string
  status: InstallStatus
  problem: boolean
  teams: { id: string; name: string | null }[]
}
export type Workspaces = { workspaces: Install[] }

export type Access = "read" | "write"
export type GithubRepo = { name: string; access: Access; shared: boolean; status: "active" | "suspended" | "revoked"; working: boolean }
export type Github = {
  configured: boolean
  installations: { id: string; account: string; selection: string | null; repos: number; state: "active" | "suspended" | "removed"; refreshed_at: string | null }[]
  agents: { id: string; name: string; repos: GithubRepo[] }[]
  requests: { id: string; agent: string; agent_id: string | null; repos: string[]; access: Access; requester: string; requester_id: string | null; created_at: string; expires_at: string; waiting_github: boolean }[]
  trouble: { kind: "push" | "installation"; subject: string; attempts: number; error: string; at: string }[]
}

export type Scope = { id: string; label: string }
export type ApiToken = { id: string; label: string | null; scopes: string[]; created_at: string; expires_at: string | null }
export type Tokens = { configured: boolean; scopes: Scope[]; days: number; tokens: ApiToken[] }
export type Minted = { token: string; id: string; scopes: string[]; expires_at: string }

// Connections: outside servers of tools, skills and knowledge linked to the workspace. Paths live under `/api/integrations/connections`.
export type SignIn = "none" | "key" | "person" | "signed"
/** What a tool may do. `ask` asks a person before each use. */
export type Level = "none" | "ask" | "full"
export type Audience = "person" | "everyone" | "space"
/** What the Status pill says: paused, not set up any more, or ready to use. */
export type ConnectionStatus = "ready" | "needs_key" | "paused" | "withdrawn"
export type ToolKind = "read" | "change"

export type Ref = { id: string; name: string }
/** `person` or `space` names who the share is for; both are null for everyone. */
export type Share = { id: string; audience: Audience; person: Ref | null; space: Ref | null }
/** A tool, or the server's instructions (`instructions`). `default` is whether its level is what it has with nothing set. */
export type ConnectionTool = {
  name: string; description: string; kind: ToolKind; level: Level; default: boolean; instructions: boolean
  /** The most an admin may give it: `ask` for a tool that always asks a person. */
  highest: Level
  /** It never runs from a person's own app. */
  chat_only: boolean
}
export type ConnectionSkill = { uri: string; name: string }

/** One row of the list. `shares` is sent only to whoever manages the connection. */
export type ConnectionRow = {
  id: string
  name: string
  /** Where it lives, as everyone who reaches it reads it. */
  host: string
  sign_in: SignIn
  paused: boolean
  /** An admin lets everyone use it without being asked. */
  preapproved: boolean
  status: ConnectionStatus
  shares: Share[]
  /** Only a Space can have it, never everyone or one person. */
  spaces_only: boolean
  /** Who has it, among what the reader may know: every share for who manages it, else those that give it to them. */
  everyone: boolean
  spaces: Ref[]
  /** Null for a server the operator set up. */
  added_by: Ref | null
  mine: boolean
  /** The reader has yet to say yes to it. */
  needs_yes: boolean
  /** Who added it, while the reader has yet to say yes; else empty. */
  shared_by: string
}
export type Connections = {
  connections: ConnectionRow[]
  /** What to add to a coding tool to use these connections there; null where that is not set up. */
  hub_address: string | null
}

/** `GET /{id}`. Before the reader's yes it has no tools, skills or knowledge. */
export type Connection = ConnectionRow & {
  /** The whole address; null unless the reader manages the connection, and for an operator's signed server. */
  url: string | null
  created_at: string
  /** The shared key is saved; never the key itself. */
  has_key: boolean
  /** The reader's own sign-in, for "Each person signs in". */
  signed_in: boolean
  /** People from outside use it where they read. */
  outside: boolean
  /** The channels it works in, null for anywhere; only who rules it sees them. An empty list is no channel. */
  only_in: Ref[] | null
  tools: ConnectionTool[]
  skill_list: ConnectionSkill[]
  knowledge: { uri: string; name: string }[]
  /** `admin`: set tool levels and whether anybody is asked first. `stop`: the reader's own yes can be taken back. `outside`: the reader may switch it for people from outside and choose its channels: an admin, and whoever added it; never for a connection kept to Spaces. */
  can: { edit: boolean; resume: boolean; stop: boolean; outside: boolean; admin: boolean; remove: boolean }
  /** Why what is shown may be out of date, in plain words. */
  note: string | null
}
export type NewConnection = { name: string; url: string }

/** `GET /asked/{id}`: the reader's own request from a chat, as it stands. No button once it is settled. */
/** One answer to a request; `choice` is null where there is only one. */
export type AskedButton = { label: string; choice: string | null }
export type Asked = { headline: string; facts: string[]; buttons: AskedButton[]; needs: "key" | "sign_in" | null; chat: string | null }

export type ShareBody = { audience: Audience; person_id?: string; space_id?: string }
/** `GET /audience?q=`: who a share can name. `everyone` is false for a guest, who may name people only. */
export type AudienceOptions = { people: Ref[]; spaces: Ref[]; everyone: boolean }

export type ConnectionCall = { id: string; at: string; person: Ref | null; agent: { id: string; name: string; avatar: string | null } | null; tool: string; outcome: "ran" | "refused"; reason: string | null }

/** `GET /api/agents/{id}/shares`: who an agent is shared with, or why it cannot be. */
export type AgentShares = { shares: Share[]; refusal: string | null }

// Messages: which private messages about tasks and publish requests a person gets, and who gets the ones admins pick. `GET /messages`.
export type MessageKind = "ownerless" | "publish" | "routines"
export type MessageSettings = {
  /** False where the workspace allows no private messages: nothing to show. */
  available: boolean
  /** A kind the person can switch; `shown` is false for an admin kind they are not picked for. */
  mine: { kind: MessageKind; label: string; on: boolean; shown: boolean }[]
  /** Who gets each admin kind: only an admin sees it. `off` is a person who turned it off. */
  who: { kind: MessageKind; label: string; people: { id: string; name: string; off: boolean }[] }[] | null
}
