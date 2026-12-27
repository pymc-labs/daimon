// `/api/features*` shapes: the schema describes every key, a place's features say what is set where.
export type Tier = "deployment" | "workspace" | "agent" | "channel" | "thread" | "routine"

export type FeatureSchema = {
  key: string
  name: string
  category: string
  categoryName: string
  values: { value: string; label: string }[]
  default: string
  /** Above 0, the feature also takes a name of up to this many characters. */
  maxLength?: number
  tiers: Tier[]
  lockable: Tier[]
  platforms: string[]
  threadAnyone: boolean
  native: boolean
  doc: string
}

/** One tier's own value; `text` is `default`, `<value>` or `<value>:locked`, the value `expected` carries back. */
export type TierValue = { tier: Tier; value: string; locked: boolean; text: string }

export type FeatureView = {
  key: string
  tiers: TierValue[]
  value: string
  source: Tier | "default"
  locked: boolean
  unavailable: string | null
  summary: string
  /** `backend` when Dynamic is set but runs as On, the model provider being unable to load skills on demand. */
  fallback?: "backend"
}

/** `server_admin`: whether the caller may set a value only a server admin may pick, such as On for an agent's connections. */
export type FeaturesDoc = { platform: string; features: FeatureView[]; server_admin?: boolean }

/** Where to read or change: nothing is the workspace; an agent, a channel or a thread of a channel. */
export type FeaturePlace = { agent?: string; channel?: string; thread?: string }
