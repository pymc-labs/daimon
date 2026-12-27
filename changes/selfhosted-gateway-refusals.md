- **A self-hosted agent says why its model gateway refused.** A gateway that
  answers "forbidden" (403) now gets "Daimon's AI service couldn't accept the
  request", and one that is down or overloaded (503, 529) gets "Daimon's AI
  service is busy", instead of the general "AI service failed".
