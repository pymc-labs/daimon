import { Plus } from "lucide-react"
import { Navigate, Route, Routes, useLocation } from "react-router"
import { Page } from "@/components/shell/Page"
import { Button } from "@/components/ui/button"
import { useParam } from "@/lib/filters"
import { useCan } from "@/lib/hooks"
import { Connections } from "./Connections"
import { Github } from "./Github"
import { Tokens } from "./Tokens"
import { WorkspacesTab } from "./Workspaces"

const CONNECTIONS = "/integrations/connections"
const TABS = [
  { label: "Chat apps", to: "/integrations", end: true }, { label: "GitHub", to: "/integrations/github" },
  { label: "Connections", to: CONNECTIONS }, { label: "API tokens", to: "/integrations/tokens" },
]

/** The old tab address: the same page, with its search (a request or a connection to open) kept. */
function Moved() {
  const { search } = useLocation()
  return <Navigate to={{ pathname: CONNECTIONS, search }} replace />
}

export function Integrations() {
  const can = useCan()
  const { pathname } = useLocation()
  const [, open] = useParam("connection")
  const view = can("integrations.view")
  const connections = can("connections.use")
  // Members see only the Connections tab; the other tabs need `integrations.view`.
  const tabs = TABS.filter((t) => (t.to === CONNECTIONS ? connections : view))
  return (
    <Page
      crumbs={[{ label: "Integrations", to: "/integrations" }]} tabs={tabs}
      actions={connections && pathname === CONNECTIONS && <Button size="sm" onClick={() => open("new")}><Plus />Add connection</Button>}
    >
      <div className="mx-auto max-w-[1040px]">
        <Routes>
          {view && <Route index element={<WorkspacesTab />} />}
          {view && <Route path="github" element={<Github />} />}
          <Route path="connections" element={<Connections />} />
          <Route path="mcp" element={<Moved />} />
          {view && <Route path="tokens" element={<Tokens />} />}
          <Route path="*" element={<Navigate to={view ? "/integrations" : CONNECTIONS} replace />} />
        </Routes>
      </div>
    </Page>
  )
}
