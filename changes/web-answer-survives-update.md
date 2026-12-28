- **An answer in the web app survives an update of Daimon.** An update used to
  cut off an answer that was still being written if you had closed its page.
  With the page open the answer finished, but the web app was unreachable
  until then, and one open workflow run page could keep it unreachable for 80
  seconds. Now the app stays reachable while running answers finish, for about
  a minute at most. A new message gets "Restarting. Try again in a moment."
  until the update is done, and an open run page connects again by itself.
