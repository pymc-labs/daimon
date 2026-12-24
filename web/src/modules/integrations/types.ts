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

export type McpServer = {
  id: string
  name: string
  url: string
  agents: { id: string; name: string; shared: boolean; signed_in: number }[]
  signed_in: number
}
export type Mcp = { servers: McpServer[] }
export type McpExpiry = { complete: boolean; servers: { id: string; expired: number; people: string[] }[] }

export type Scope = { id: string; label: string }
export type ApiToken = { id: string; label: string | null; scopes: string[]; created_at: string; expires_at: string | null }
export type Tokens = { configured: boolean; scopes: Scope[]; days: number; tokens: ApiToken[] }
export type Minted = { token: string; id: string; scopes: string[]; expires_at: string }

// Connections: outside servers of tools, skills and knowledge linked to the workspace. Paths live under `/api/integrations/connections`.
export type SignIn = "none" | "key" | "person" | "signed"
export type Changes = "reads" | "ask" | "allowed"
export type SkillsMode = "review" | "free"
export type Audience = "person" | "everyone" | "space"
/** What the Status pill says: paused, or ready to use; for who manages the connection also a share that waits or something new to review. */
export type ConnectionStatus = "ready" | "waiting" | "review" | "paused"
export type ToolKind = "read" | "change"

export type Ref = { id: string; name: string }
/** `person` or `space` names who the share is for; both are null for everyone. */
export type Share = { id: string; audience: Audience; person: Ref | null; space: Ref | null; state: "pending" | "approved" }
/** One wording of a tool, or the server's instructions (`instructions`), which have no kind. */
export type ConnectionTool = { name: string; description: string; suggested: ToolKind | null; kind: ToolKind | null; state: "waiting" | "approved" | "off"; instructions: boolean }
export type ConnectionSkill = { uri: string; name: string; state: "waiting" | "approved" }

/** One row of the list. `shares` holds approved and waiting shares; `waiting` counts what an admin still has to review. */
export type ConnectionRow = {
  id: string
  name: string
  /** Where it lives, as everyone who reaches it reads it. */
  host: string
  sign_in: SignIn
  changes: Changes
  paused: boolean
  status: ConnectionStatus
  shares: Share[]
  added_by: Ref | null
  mine: boolean
}
export type Connections = {
  connections: ConnectionRow[]
  /** Open requests; 0 unless the reader reviews them. */
  pending: number
  /** The operator's signed servers, offered to admins adding a Signed connection. */
  signed_servers: string[]
  /** What to add to a coding tool to use these connections there; null where that is not set up. */
  hub_address: string | null
}

/** `GET /{id}`. Tools a person may not see are left out; the adder sees all of them while testing. */
export type Connection = ConnectionRow & {
  /** The whole address; null unless the reader manages the connection, and for an operator's signed server. */
  url: string | null
  signed_server: string | null
  skills: SkillsMode
  created_at: string
  /** A looser Changes setting waiting for an admin. */
  requested_changes: Changes | null
  /** The shared key is saved; never the key itself. */
  has_key: boolean
  /** The reader's own sign-in, for "Each person signs in". */
  signed_in: boolean
  tools: ConnectionTool[]
  skill_list: ConnectionSkill[]
  knowledge: { uri: string; name: string }[]
  agents: { id: string; name: string; avatar: string | null }[]
  can: { edit: boolean; resume: boolean; review: boolean }
  /** Why what is shown may be out of date, in plain words. */
  note: string | null
}
/** `url` is left out for the signed kinds: they take the operator's server address. */
export type NewConnection = { name: string; url?: string; sign_in: SignIn; signed_server?: string }
export type ConnectionPatch = { changes?: Changes; skills?: SkillsMode }

/** `GET /asked/{id}`: the reader's own request from a chat, as it stands. No button once it is settled or waits for an admin. */
export type Asked = { headline: string; facts: string[]; button: string | null; needs: "key" | "sign_in" | null; chat: string | null }

export type ShareBody = { audience: Audience; person_id?: string; space_id?: string }
/** `GET /audience?q=`: who a share can name. */
export type AudienceOptions = { people: Ref[]; spaces: Ref[] }

export type RequestKind = "share" | "changes" | "tools" | "skills" | "agent"
export type ConnectionRequest = {
  id: string
  kind: RequestKind
  /** Null for a request to share an agent; `agent` names it then, and is null for the rest. */
  connection: { id: string; name: string; host: string } | null
  agent: Ref | null
  /** Null when Daimon raised it: new tools and skills. */
  requested_by: Ref | null
  created_at: string
  /** What is asked, in a few words: who it is shared with, the new setting, tool or skill names. */
  detail: string
  /** The first approved share also sets the skills mode. */
  first_share: boolean
}
export type Decision = { approve: boolean; skills?: SkillsMode }

export type ConnectionCall = { id: string; at: string; person: Ref | null; agent: { id: string; name: string; avatar: string | null } | null; tool: string; outcome: "ran" | "refused"; reason: string | null }

/** `GET /api/agents/{id}/shares`: who an agent is shared with, or why it cannot be. */
export type AgentShares = { shares: Share[]; refusal: string | null }
