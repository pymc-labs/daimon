import { plural } from "@/lib/format"
import { Mono } from "@/components/common"
import { cn } from "@/lib/utils"
import { Locked, NotSupported, RuleChip } from "../bits"
import { NOTHING } from "../unsupported"
import type { McpServer } from "../types"
import { Section, type Props } from "./parts"

/** A server still in the agent's definition, to read: its address and its tools with their rules. */
export function ServerEditor({ agent, server: s, unsupported = NOTHING }: Props & { server: McpServer }) {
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
      <Section title="Tool rules" flush>
        <div className="divide-y border-t">
          {s.tools.map((t) => (
            <div key={t.name} className="flex items-center gap-3 px-5 py-2">
              <div className="min-w-0 flex-1">
                <div className="flex items-center gap-1.5">
                  <Mono className="font-medium">{t.name}</Mono>
                  <span className={cn("rounded px-1 text-[10.5px] font-medium", t.effect === "write" ? "bg-warning/10 text-warning" : "bg-muted text-muted-foreground")}>
                    {t.effect === "write" ? "Write" : "Read"}
                  </span>
                </div>
                <div className="truncate text-xs text-muted-foreground">{t.description}</div>
              </div>
              <RuleChip rule={t.rule} />
            </div>
          ))}
        </div>
      </Section>
    </>
  )
}
