import { Check, ChevronDown, Plus, X } from "lucide-react"
import { useState } from "react"

import { Button } from "@/components/ui/button"
import { Command, CommandEmpty, CommandGroup, CommandInput, CommandItem, CommandList } from "@/components/ui/command"
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover"
import { cn } from "@/lib/utils"

/** `node` replaces the icon and label in a chip, e.g. a link. */
export type PickItem = { id: string; label: string; icon?: React.ReactNode; node?: React.ReactNode }

/** One item from a list too long for a select: it looks like one, and the list can be searched. */
export function Picker({ items, value, onPick, label, placeholder = "Search", disabled, className }: {
  items: PickItem[]; value: string; onPick: (id: string) => void
  /** Names the field, and stands in it while nothing is picked. */
  label: string
  placeholder?: string; disabled?: boolean; className?: string
}) {
  const [open, setOpen] = useState(false)
  const picked = items.find((i) => i.id === value)
  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <Button variant="outline" size="sm" role="combobox" aria-expanded={open} aria-label={label} disabled={disabled} className={cn("w-full justify-between px-2.5 font-normal", !picked && "text-muted-foreground", className)}>
          <span className="truncate">{picked?.label ?? label}</span><ChevronDown className="size-4 text-muted-foreground" />
        </Button>
      </PopoverTrigger>
      <PopoverContent className="w-(--radix-popover-trigger-width) min-w-64 p-0" align="start">
        <Command>
          <CommandInput placeholder={placeholder} />
          <CommandList className="max-h-64">
            <CommandEmpty>No match</CommandEmpty>
            <CommandGroup>
              {items.map((i) => (
                <CommandItem key={i.id} value={`${i.label} ${i.id}`} onSelect={() => { onPick(i.id); setOpen(false) }}>
                  {i.icon}
                  <span className="truncate">{i.label}</span>
                  <Check className={cn("ml-auto", i.id !== value && "invisible")} />
                </CommandItem>
              ))}
            </CommandGroup>
          </CommandList>
        </Command>
      </PopoverContent>
    </Popover>
  )
}

/**
 * Picked items as removable chips, then `+ Add`: a searchable list where picking an item toggles it.
 * Chips render in `value` order; ids missing from `items` are labelled with `unknown`.
 */
export function MultiPicker({ items, value, onAdd, onRemove, onSearch, locked = [], placeholder = "Search", unknown = "Unknown", addLabel = "Add", disabled, className }: {
  items: PickItem[]; value: string[]; onAdd: (id: string) => void; onRemove: (id: string) => void
  /** Searching is the caller's: `items` are then the results for the typed text, and only the picked are filtered here. */
  onSearch?: (text: string) => void
  /** Chips that cannot be removed: their X is disabled. */
  locked?: string[]
  placeholder?: string; unknown?: string; addLabel?: string; disabled?: boolean; className?: string
}) {
  const [open, setOpen] = useState(false)
  const [text, setText] = useState("")
  const search = (t: string) => { setText(t); onSearch?.(t) }
  const byId = new Map(items.map((i) => [i.id, i]))
  /** With `onSearch`, a caller keeps the picked in `items` for their chips: only those that match are listed. */
  const listed = onSearch ? items.filter((i) => !value.includes(i.id) || i.label.toLowerCase().includes(text.trim().toLowerCase())) : items
  return (
    <div className={cn("flex min-w-0 flex-wrap items-center gap-1.5", className)}>
      {value.map((id) => {
        const item = byId.get(id)
        return (
          <span key={id} className="inline-flex h-7 max-w-full items-center gap-1.5 rounded-md border pr-1 pl-1.5 text-xs">
            {item?.node ?? <>{item?.icon}<span className="truncate">{item?.label ?? unknown}</span></>}
            <button
              type="button" aria-label={`Remove ${item?.label ?? unknown}`} disabled={disabled || locked.includes(id)}
              className="rounded p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground disabled:pointer-events-none disabled:opacity-40" onClick={() => onRemove(id)}
            ><X className="size-3" /></button>
          </span>
        )
      })}
      <Popover open={open} onOpenChange={(o) => { setOpen(o); if (!o && onSearch) search("") }}>
        <PopoverTrigger asChild>
          <Button variant="ghost" size="sm" className="h-7 px-2 text-xs text-muted-foreground" disabled={disabled}><Plus className="size-3.5" />{addLabel}</Button>
        </PopoverTrigger>
        <PopoverContent className="w-64 p-0" align="start" collisionPadding={8}>
          <Command shouldFilter={!onSearch}>
            <CommandInput placeholder={placeholder} value={onSearch ? text : undefined} onValueChange={onSearch ? search : undefined} />
            <CommandList className="max-h-64">
              <CommandEmpty>No match</CommandEmpty>
              <CommandGroup>
                {listed.map((i) => {
                  const picked = value.includes(i.id)
                  return (
                    <CommandItem key={i.id} value={`${i.label} ${i.id}`} disabled={disabled} onSelect={() => (picked ? onRemove(i.id) : onAdd(i.id))}>
                      {i.icon}
                      <span className="truncate">{i.label}</span>
                      <Check className={cn("ml-auto", !picked && "invisible")} />
                    </CommandItem>
                  )
                })}
              </CommandGroup>
            </CommandList>
          </Command>
        </PopoverContent>
      </Popover>
    </div>
  )
}
