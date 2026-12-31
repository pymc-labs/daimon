# Live probes

One file asks one question of a real platform. These never run in a pull request's CI.

Probes in `read/` run every night, once switched on with `NIGHTLY_PROBES=true`.
Run probes that create or change anything by hand, with a test account, and delete what they create.

A probe checks shapes, statuses and published constants only. It prints those facts and
ends in `answer.compare(__file__, seen)`, which compares them with the JSON object beside
the probe. When an endpoint does not return the status needed to read the body, compare its status only.
Redirects count as answers and the probe never follows them. Each fact is a JSON line
with `fact`, `same` (a boolean) and `seen`. An unavailable probe prints a single JSON
line with `cannot_ask` and the reason.

| Exit status | Meaning |
| --- | --- |
| 0 | All facts match. |
| 2 | The probe could not ask. Examples include a missing key, no response, a cut response, an oversized or invalid JSON response on HTTP 200, or HTTP 407, 408, 429 or 5xx. |
| 3 | A fact changed. |
| Any other status, including 1 | The probe itself is broken, or its cleanup failed: `Not cleaned up:` names each step. |

When a fact changed on purpose, change the JSON file and what depends on it in one pull request.
