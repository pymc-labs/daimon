import { useEffect, useState } from "react"
import { Link, useLocation, useNavigate } from "react-router"

import { Button } from "@/components/ui/button"
import { Card } from "./Card"
import type { DeleteReceipt } from "./Profile"

export function SignedOut() {
  const { state } = useLocation()
  const navigate = useNavigate()
  const receipt = state as Partial<DeleteReceipt> | null
  const incoming = receipt?.receiver_cleanup_queued
  const [queued] = useState(() => typeof incoming === "boolean" ? incoming : undefined)
  const [warnings] = useState(() => receipt?.warnings ?? [])
  useEffect(() => {
    if (typeof incoming === "boolean") {
      void navigate("/signed-out", { replace: true, state: null })
    }
  }, [incoming, navigate])

  return (
    <Card>
      <h1 className="mt-5 text-lg font-semibold">Signed out</h1>
      {queued !== undefined && <p className="mt-3 text-sm">Your account was deleted from this workspace.</p>}
      {warnings.map((line) => <p key={line} className="mt-3 text-sm">{line}</p>)}
      {queued && <p className="mt-3 text-sm">Requests to delete your account records on connected servers were saved. This receipt confirms local deletion only. You don't need to submit the request again.</p>}
      <Button asChild variant="outline" size="lg" className="mt-6 w-full"><Link to="/signin">Sign in again</Link></Button>
    </Card>
  )
}

export function NotFound() {
  return (
    <div className="flex flex-1 flex-col items-center justify-center gap-3 p-6">
      <div className="text-sm font-medium">Page not found</div>
      <Button asChild variant="outline"><Link to="/chat">Go to chat</Link></Button>
    </div>
  )
}
