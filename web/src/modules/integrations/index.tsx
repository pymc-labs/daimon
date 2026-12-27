import { Plug } from "lucide-react"
import { Route } from "react-router"

import { lazyPage } from "../lazy"
import type { ModuleDef } from "../types"

const Integrations = lazyPage(() => import("./Integrations"), "Integrations")

export const integrations: ModuleDef = {
  key: "integrations",
  // Members reach the page only through Connections; the other tabs stay behind `integrations.view`.
  nav: [{ to: "/integrations", label: "Integrations", icon: Plug, g: "i", show: (me) => me.capabilities.includes("integrations.view") || me.capabilities.includes("connections.use") }],
  gates: [
    { to: "/integrations/github", cap: "integrations.view" }, { to: "/integrations/tokens", cap: "integrations.view" },
    { to: "/integrations/connections", cap: "connections.use" }, { to: "/integrations/mcp", cap: "connections.use" },
  ],
  routes: <Route path="/integrations/*" element={<Integrations />} />,
}
