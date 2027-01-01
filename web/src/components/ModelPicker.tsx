import { Check } from "lucide-react"
import { useState } from "react"

import { Command, CommandEmpty, CommandGroup, CommandInput, CommandItem, CommandList } from "@/components/ui/command"
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover"
import { byProvider } from "@/lib/providers"

/** One pick. Options without a `group` come first, ungrouped; `hint` is a price line. */
export type ModelOption = { value: string; label: string; group?: string; hint?: string | null }

/**
 * Every offered model under its provider, behind a search box that filters on the label,
 * the provider and the id. `trigger` is the element that opens it.
 */
export function ModelPicker({ options, current, onPick, trigger, disabled, align = "start", empty = "No match", onOpenChange }: {
  options: ModelOption[]; current?: string | null; onPick: (value: string) => void
  trigger: React.ReactNode; disabled?: boolean; align?: "start" | "end"; /** Shown when nothing can be picked. */ empty?: React.ReactNode; onOpenChange?: (open: boolean) => void
}) {
  const [open, setOpen] = useState(false)
  const item = (o: ModelOption) => (
    <CommandItem key={o.value} value={`${o.label} ${o.group ?? ""} ${o.value}`} onSelect={() => { setOpen(false); onOpenChange?.(false); onPick(o.value) }}>
      <span className="truncate">{o.label}</span>
      {o.hint && <span className="ml-auto pl-4 text-xs text-muted-foreground tabular">{o.hint}</span>}
      <Check className={current === o.value ? (o.hint ? "" : "ml-auto") : "invisible"} />
    </CommandItem>
  )
  const loose = options.filter((o) => !o.group)
  return (
    <Popover open={open} onOpenChange={(o) => { setOpen(o); onOpenChange?.(o) }}>
      <PopoverTrigger asChild disabled={disabled}>{trigger}</PopoverTrigger>
      <PopoverContent className="w-80 p-0" align={align}>
        <Command>
          <CommandInput placeholder="Search models" />
          <CommandList className="max-h-72">
            <CommandEmpty>{empty}</CommandEmpty>
            {loose.length > 0 && <CommandGroup>{loose.map(item)}</CommandGroup>}
            {byProvider(options.filter((o) => o.group), (o) => o.group!).map((g) => (
              <CommandGroup key={g.provider} heading={g.name}>{g.models.map(item)}</CommandGroup>
            ))}
          </CommandList>
        </Command>
      </PopoverContent>
    </Popover>
  )
}
