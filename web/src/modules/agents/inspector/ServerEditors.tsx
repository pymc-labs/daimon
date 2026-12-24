import { plural } from "@/lib/format"
import { Mono } from "@/components/common"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import { cn } from "@/lib/utils"
import { Dot, Locked, NotSupported } from "../bits"
import { NOTHING } from "../unsupported"
import { RULE } from "../lib"
import type { McpServer, ToolRule } from "../types"
import { Section, type Props } from "./parts"

/** A server in the agent's definition: its address to read, and the rule of each of its tools. */
export function ServerEditor({ agent, ro, update, server: s, changed, unsupported = NOTHING }: Props & { server: McpServer }) {
  const set = (fn: (x: McpServer) => void) => update((c) => fn(c.mcp_servers.find((x) => x.key === s.key)!), 0)
  const writes = s.tools.filter((t) => t.effect === "write")
  return (
    <>
      <div className="flex items-center gap-3 px-5 py-4">
        <span className="flex size-9 items-center justify-center rounded-lg border bg-muted">
          <span className="text-sm font-semibold text-muted-foreground">{s.name[0]}</span>
        </span>
        <div className="min-w-0">
          <div className="flex items-center gap-2 text-base font-semibold">{s.name}{(unsupported.servers.has(s.key) || unsupported.servers.has(s.name)) && <NotSupported />}</div>
          <div className="text-xs text-muted-foreground">{s.listed === false ? "Not listed" : `${plural(s.tools.length, "tool")}, ${writes.length} change data`}</div>
        </div>
      </div>
      <Section title="Address">
        {agent.can_view_details ? <Mono className="break-all">{s.url}</Mono> : <Locked who={agent.owner.name} />}
      </Section>
      <Section
        title="Tool rules"
        action={!ro && writes.length > 1 && (
          <Select value="" onValueChange={(v) => set((x) => { for (const t of x.tools) if (t.effect === "write") t.rule = v as ToolRule })}>
            <SelectTrigger size="sm" className="h-7 text-xs"><SelectValue placeholder="All writes" /></SelectTrigger>
            <SelectContent>{(["allow", "ask", "deny"] as const).map((r) => <SelectItem key={r} value={r}>{RULE[r].label}</SelectItem>)}</SelectContent>
          </Select>
        )}
        flush
      >
        <div className="divide-y border-t">
          {s.tools.map((t) => (
            <div key={t.name} className="flex items-center gap-3 px-5 py-2">
              <div className="min-w-0 flex-1">
                <div className="flex items-center gap-1.5">
                  <Mono className="font-medium">{t.name}</Mono>
                  <span className={cn("rounded px-1 text-[10.5px] font-medium", t.effect === "write" ? "bg-warning/10 text-warning" : "bg-muted text-muted-foreground")}>
                    {t.effect === "write" ? "Write" : "Read"}
                  </span>
                  {changed.has(`mcp:${s.key}/${t.name}`) && <Dot />}
                </div>
                <div className="truncate text-xs text-muted-foreground">{t.description}</div>
              </div>
              <ToggleGroup type="single" value={t.rule} disabled={ro} variant="segmented" size="sm"
                onValueChange={(v) => v && set((x) => { x.tools.find((y) => y.name === t.name)!.rule = v as ToolRule })}>
                {(["allow", "ask", "deny"] as const).map((r) => (
                  <ToggleGroupItem key={r} value={r} className={cn("h-6 px-2 text-[11px]", t.rule === r && r === "ask" && "!text-warning", t.rule === r && r === "deny" && "!text-destructive")}>
                    {RULE[r].label}
                  </ToggleGroupItem>
                ))}
              </ToggleGroup>
            </div>
          ))}
        </div>
      </Section>
    </>
  )
}
