import { Inbox, Plus, Workflow } from "lucide-react"
import { Navigate, Route } from "react-router"

import { lazyPage } from "../lazy"
import type { ModuleDef } from "../types"
import { InboxBadge } from "./InboxBadge"

const WorkflowList = lazyPage(() => import("./List"), "WorkflowList")
const NewWorkflow = lazyPage(() => import("./New"), "NewWorkflow")
const WorkflowPage = lazyPage(() => import("./WorkflowPage"), "WorkflowPage")
const RunsPage = lazyPage(() => import("./run/RunsTable"), "RunsPage")
const InboxPage = lazyPage(() => import("./Inbox"), "InboxPage")
const RunPage = lazyPage(() => import("./run/RunPage"), "RunPage")

export const workflows: ModuleDef = {
  key: "workflows",
  nav: [
    { to: "/workflows", label: "Workflows", icon: Workflow, cap: "workflows.view", g: "w" },
    { to: "/inbox", label: "Inbox", icon: Inbox, cap: "workflows.view", g: "n", badge: InboxBadge },
  ],
  routes: (
    <>
      <Route path="/workflows" element={<WorkflowList />} />
      <Route path="/inbox" element={<InboxPage />} />
      <Route path="/runs" element={<Navigate to="/workflows/runs" replace />} />
      <Route path="/runs/attention" element={<Navigate to="/workflows/runs/attention" replace />} />
      <Route path="/workflows/runs" element={<RunsPage />} />
      <Route path="/workflows/runs/attention" element={<RunsPage />} />
      <Route path="/workflows/new" element={<NewWorkflow />} />
      <Route path="/workflows/:id/runs/:n" element={<RunPage />} />
      <Route path="/workflows/:id/*" element={<WorkflowPage />} />
    </>
  ),
  gates: [{ to: "/workflows/new", cap: "workflows.run" }],
  actions: [{ label: "New workflow", to: "/workflows/new", icon: Plus, cap: "workflows.run" }],
}
