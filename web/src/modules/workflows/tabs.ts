import type { Tab } from "@/components/shell/crumbs"
import { useAttention } from "./api"

/** The Workflows page's tabs: the list, every run, and what needs attention. */
export function useWorkflowTabs(): Tab[] {
  const n = useAttention().data?.length ?? 0
  return [
    { label: "Workflows", to: "/workflows", end: true },
    { label: "Runs", to: "/workflows/runs", end: true },
    { label: n ? `Needs attention ${n}` : "Needs attention", to: "/workflows/runs/attention" },
  ]
}
