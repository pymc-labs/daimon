import { Plus } from "lucide-react"
import { Navigate, Route, Routes, useLocation } from "react-router"
import { Page } from "@/components/shell/Page"
import { Button } from "@/components/ui/button"
import { useParam } from "@/lib/filters"
import { useCan } from "@/lib/hooks"
import { Connections } from "./Connections"
import { Github } from "./Github"
import { Mcp } from "./Mcp"
import { Tokens } from "./Tokens"
import { WorkspacesTab } from "./Workspaces"

const TABS = [
  { label: "Chat apps", to: "/integrations", end: true }, { label: "GitHub", to: "/integrations/github" },
  { label: "Tool servers", to: "/integrations/mcp" }, { label: "API tokens", to: "/integrations/tokens" },
]
const CONNECTIONS = "/integrations/mcp"

export function Integrations() {
  const can = useCan()
  const { pathname } = useLocation()
  const [, open] = useParam("connection")
  const view = can("integrations.view")
  const connections = can("connections.use")
  // With the feature on the same tab holds Connections; members see only that tab.
  const tabs = (view ? TABS : TABS.filter((t) => t.to === CONNECTIONS)).map((t) => (connections && t.to === CONNECTIONS ? { ...t, label: "Connections" } : t))
  return (
    <Page
      crumbs={[{ label: "Integrations", to: "/integrations" }]} tabs={tabs}
      actions={connections && pathname === CONNECTIONS && <Button size="sm" onClick={() => open("new")}><Plus />Add connection</Button>}
    >
      <div className="mx-auto max-w-[1040px]">
        <Routes>
          {view && <Route index element={<WorkspacesTab />} />}
          {view && <Route path="github" element={<Github />} />}
          <Route path="mcp" element={connections ? <Connections /> : <Mcp />} />
          {view && <Route path="tokens" element={<Tokens />} />}
          <Route path="*" element={<Navigate to={view ? "/integrations" : CONNECTIONS} replace />} />
        </Routes>
      </div>
    </Page>
  )
}
