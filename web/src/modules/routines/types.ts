
export type Choice = { id: string; name: string }
/** Where a routine posts; a thread gets no "#". */
export type Destination = Choice & { kind?: "channel" | "thread" }
export type CatchUp = "skip" | "run-once"

export type Routine = {
  id: string
  /** The name it was given, if any. */
  name: string | null
  /** `name`, else the first line of the prompt. */
  title: string
  agent: Choice
  cron: string
  timezone: string
  /** The schedule in words, from the server. */
  schedule: string
  message: string
  enabled: boolean
  catch_up: CatchUp
  destination: Destination | null
  /** Delivered to the owner by direct message. */
  dm: boolean
  sandbox_tools: boolean
  next_run: string | null
  last_run: string | null
  failed: boolean
  last_output: string | null
  /** Made by the signed-in person; admins also see everyone else's. */
  mine: boolean
  owner: string | null
  became_shared_because_owner_changed?: boolean
  /** The workflow it runs as since an admin moved it; it changes there. */
  workflow: Choice | null
}

/** What the editor may pick from. Only an admin picks an agent: a member's routine gets the one of the place it posts to. */
export type Choices = {
  /** Absent from a server older than this page (after a rollback), where everyone picks the agent. */
  can_pick_agent?: boolean
  agents: Choice[]
  destinations: Destination[]
  can_create: boolean
  can_dm: boolean
  platform: string
}

export type NewRoutine = { name?: string; agent_id?: string; cron: string; timezone: string; message: string; catch_up: CatchUp; destination: string | null; dm?: boolean }
export type RoutineChange = Partial<Omit<NewRoutine, "destination">> & { destination?: string | null; clear_destination?: boolean }
