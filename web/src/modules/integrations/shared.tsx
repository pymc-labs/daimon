import { cn } from "@/lib/utils"

/** A titled block of a page: the h2, an aside at its right, then the content. */
export function Section({ title, aside, children, className }: { title: string; aside?: React.ReactNode; children: React.ReactNode; className?: string }) {
  return (
    <section className={cn("mt-8 first:mt-0", className)}>
      <div className="mb-2 flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1">
        <h2 className="text-sm font-semibold">{title}</h2>
        {aside && <span className="min-w-0 text-xs text-muted-foreground">{aside}</span>}
      </div>
      {children}
    </section>
  )
}
