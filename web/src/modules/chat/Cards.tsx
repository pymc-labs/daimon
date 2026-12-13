import { Check, CircleAlert, KeyRound, ShieldCheck, ShieldQuestion, ShieldX, UserRound, type LucideIcon } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { cn } from "@/lib/utils"
import type { Card, CardAnswer } from "./types"

type Props = { card: Card; busy: boolean; onAnswer: (a: CardAnswer) => void; onSwitchBack?: () => Promise<string> }

function Icon({ icon: I, className }: { icon: LucideIcon; className?: string }) {
  return (
    <span className={cn("grid size-8 shrink-0 place-items-center rounded-lg bg-muted text-muted-foreground", className)}>
      <I className="size-4" />
    </span>
  )
}

/** An answered card shrinks to one line. */
function Settled({ icon, label, children, tone }: { icon: LucideIcon; label: string; children: React.ReactNode; tone?: "ok" | "no" }) {
  const I = icon
  return (
    <div className="flex min-h-10 items-center gap-2.5 rounded-xl border px-3 py-2 text-sm">
      <I className={cn("size-4 shrink-0", tone === "no" ? "text-muted-foreground" : "text-success")} />
      <span className="font-medium">{label}</span>
      <span className="min-w-0 truncate text-muted-foreground">{children}</span>
    </div>
  )
}

const frame = "rounded-xl border bg-background p-4"

/** A built-in integration's facts, each shown exactly as written: spaces, tabs and line
 * breaks kept. A fact's label ends at its first colon before a space or a line break. */
function LiteralFacts({ card }: { card: Extract<Card, { kind: "approval" }> }) {
  return (
    <>
      {card.consequence && <p className="mt-0.5 whitespace-pre-wrap text-sm text-muted-foreground">{card.consequence}</p>}
      <dl className="mt-3 space-y-1.5 rounded-lg bg-muted px-3 py-2.5 text-xs">
        {card.details.map((d) => {
          const found = /^([^\n]*?):( |\n)/.exec(d)
          const [label, value] = found ? [found[1], d.slice(found[0].length)] : ["", d]
          return (
            <div key={d} className="flex gap-3">
              <dt className="w-14 shrink-0 leading-5 text-muted-foreground">{label}</dt>
              <dd className="min-w-0 whitespace-pre-wrap break-words leading-5">{value}</dd>
            </div>
          )
        })}
      </dl>
    </>
  )
}

function Approval({ card, busy, onAnswer }: Props & { card: Extract<Card, { kind: "approval" }> }) {
  if (card.state !== "pending") {
    const [label, icon] = card.state === "denied" ? ["Denied", ShieldX] as const : card.state === "always" ? ["Always allowed", ShieldCheck] as const : ["Approved once", ShieldCheck] as const
    return <Settled icon={icon} label={label} tone={card.state === "denied" ? "no" : "ok"}>{card.title.replace(/\?$/, "")}</Settled>
  }
  return (
    <div className={frame}>
      <div className="flex gap-3">
        <Icon icon={ShieldQuestion} />
        <div className="min-w-0 flex-1">
          <div className="text-sm font-medium">{card.title}</div>
          {card.literal ? <LiteralFacts card={card} /> : (
            <>
              {card.consequence && <p className="mt-0.5 text-sm text-muted-foreground">{card.consequence}</p>}
              <dl className="mt-3 space-y-1.5 rounded-lg bg-muted px-3 py-2.5 text-xs">
                {card.details.map((d) => {
                  const i = d.indexOf(": ")
                  return (
                    <div key={d} className="flex gap-3">
                      <dt className="w-14 shrink-0 leading-5 text-muted-foreground">{d.slice(0, i)}</dt>
                      <dd className="min-w-0 leading-5">{d.slice(i + 2)}</dd>
                    </div>
                  )
                })}
              </dl>
            </>
          )}
          <div className="mt-3 flex flex-wrap gap-2">
            <Button size="sm" disabled={busy} onClick={() => onAnswer({ answer: "approve" })}>{card.always_allowed ? "Approve once" : "Approve"}</Button>
            {card.always_allowed && <Button size="sm" variant="outline" disabled={busy} onClick={() => onAnswer({ answer: "always" })}>Always allow</Button>}
            <Button size="sm" variant="ghost" disabled={busy} onClick={() => onAnswer({ answer: "deny" })}>Deny</Button>
          </div>
        </div>
      </div>
    </div>
  )
}

function Credential({ card, busy, onAnswer }: Props & { card: Extract<Card, { kind: "credential" }> }) {
  const [value, setValue] = useState("")
  const [space, setSpace] = useState("")
  const choices = card.choices ?? []
  // A choice the card no longer offers (its Space went) is no choice; no choices, no Space sent.
  const picked = choices.some((c) => c.space === space) ? space : ""
  const ready = value.trim() !== "" && (!choices.length || picked !== "")
  if (card.state !== "pending") {
    return card.state === "saved"
      ? <Settled icon={Check} label="Saved" tone="ok"><span className="font-mono text-[12.5px]">{card.key}</span></Settled>
      : <Settled icon={Check} label="Skipped" tone="no"><span className="font-mono text-[12.5px]">{card.key}</span></Settled>
  }
  return (
    <form className={frame} onSubmit={(e) => { e.preventDefault(); if (ready) { onAnswer({ answer: "save", value: value.trim(), ...(picked && { space: picked }) }); setValue("") } }}>
      <div className="flex gap-3">
        <Icon icon={KeyRound} />
        <div className="min-w-0 flex-1">
          <div className="text-sm font-medium">{card.headline}</div>
          <p className="mt-0.5 text-sm text-muted-foreground">{card.fact}</p>
          <label className="mt-3 block font-mono text-xs text-muted-foreground" htmlFor={card.id}>{card.key}</label>
          <Input id={card.id} type="password" autoComplete="off" value={value} onChange={(e) => setValue(e.target.value)} className="mt-1 h-8 font-mono" placeholder="Paste the token" />
          {choices.length > 0 && (
            <>
              <label className="mt-3 block text-xs text-muted-foreground" htmlFor={`${card.id}-space`}>Who can use this key</label>
              <Select value={picked} onValueChange={setSpace}>
                <SelectTrigger id={`${card.id}-space`} className="mt-1 h-8 w-full"><SelectValue placeholder="Choose" /></SelectTrigger>
                <SelectContent>{choices.map((c) => <SelectItem key={c.space} value={c.space}>{c.label}</SelectItem>)}</SelectContent>
              </Select>
            </>
          )}
          <div className="mt-3 flex gap-2">
            <Button size="sm" type="submit" disabled={busy || !ready}>Save</Button>
            <Button size="sm" type="button" variant="ghost" disabled={busy} onClick={() => onAnswer({ answer: "skip" })}>Skip</Button>
          </div>
        </div>
      </div>
    </form>
  )
}

/** A reply that did not start: it says what happened and who can help. An admin may be offered the way back to Claude. */
function Refusal({ card, onSwitchBack }: { card: Extract<Card, { kind: "refusal" }>; onSwitchBack?: () => Promise<string> }) {
  const [back, setBack] = useState<{ pending: boolean; line: string | null }>({ pending: false, line: null })
  const go = async () => {
    setBack({ pending: true, line: null })
    try { setBack({ pending: false, line: await onSwitchBack!() }) } catch (e) {
      setBack({ pending: false, line: null })
      toast.error(e instanceof Error ? e.message : "Couldn't switch back.")
    }
  }
  return (
    <div className="rounded-xl border border-destructive/30 bg-destructive/5 p-4">
      <div className="flex gap-3">
        <Icon icon={CircleAlert} className="bg-destructive/10 text-destructive" />
        <div className="min-w-0 flex-1">
          <div className="text-sm font-medium">{card.title}</div>
          <p className="mt-0.5 text-sm text-muted-foreground">{card.body}</p>
          {card.help && <p className="mt-2.5 flex items-center gap-1.5 text-sm font-medium"><UserRound className="size-4 text-muted-foreground" />{card.help}</p>}
          {card.action === "switch_back_to_claude" && onSwitchBack && (
            back.line ? <p className="mt-3 text-sm">{back.line}</p> : (
              <div className="mt-3 flex justify-end max-sm:[&>button]:flex-1">
                <Button size="sm" disabled={back.pending} onClick={() => void go()}>Switch back to Claude</Button>
              </div>
            )
          )}
        </div>
      </div>
    </div>
  )
}

export function CardView(p: Props) {
  const c = p.card
  return c.kind === "approval" ? <Approval {...p} card={c} />
    : c.kind === "credential" ? <Credential {...p} card={c} />
      : <Refusal card={c} onSwitchBack={p.onSwitchBack} />
}
export { Refusal }
