- **Connector sign-ins survive cancelled token refreshes.** Daimon saves a
  refreshed credential even when the requesting turn is cancelled. Turns
  waiting for a refresh receive a fresh token or a refresh error.
