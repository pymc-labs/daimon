# Away status

Daimon keeps an away status for each person: when they are away, and whether they
can still be reached. When a message in an internal Discord room mentions someone who is
away, Daimon adds a reaction to it, so the sender knows to wait or ask someone else. No
agent turn runs for the reaction.

A status is either **away** or **limited** (limited availability). It has a start and an
end, and it ends by itself at its end time.

## Set your own status

Run `/away` in a server. Everyone can use it; there is nothing to set up.

| Option | Meaning |
| --- | --- |
| `until` | Your last day away. Required. |
| `from` | Your first day away. Default: when you run the command. |
| `limited` | Set to true if you can still be reached for urgent things. |

Daimon reads these words for a day:

| You write | Day it means |
| --- | --- |
| `2026-12-24` | That date. |
| `Dec 24` or `24 Dec` | The next 24 December, today included. |
| `friday` | The next Friday, today included. |
| `today`, `tomorrow` | Today, tomorrow. |
| `3d`, `2w` | Three days or two weeks from today (from the `from` day, when you give one). |

Daimon does not know your time zone, so a day means the whole day everywhere. `until`
ends when that day has ended in every zone, and `from` starts when that day has begun in
every zone. The reply shows the exact start and end as Discord times, which each reader
sees in their own zone. An end more than a year away, or before the start, is refused.

You have one status of your own: a new `/away` replaces it. Run `/back` to end it early.
`/back` also stops a status from a feed that has already started. A status from the feed
that starts later still applies.

## The reaction

When a new message mentions someone who is away, Daimon adds one reaction to it. A reply
that pings its author counts as a mention. Edits do not. A [message trigger](workflows-advanced.md#messages)
lets a workflow react to the same messages in its own way.

| Reaction | Means |
| --- | --- |
| 🏖️ | Someone mentioned is away. |
| 🐢 | Nobody is away, but someone mentioned has limited availability. |

Daimon reacts only in rooms that people without an internal role cannot view. A room that
an outsider can view, and a room whose audience Daimon does not know yet, get no reaction.
Rooms are sorted as described in [Rooms with outside people](outside-people.md), which
needs the server's internal roles named. The reaction does not depend on the mode of that
feature.

Direct messages, bots and webhooks get none, and nobody is checked for mentioning
themselves. A QA driver bot listed in `DAIMON_DISCORD__QA_BOT_USER_IDS` counts as a
person here, as it does for starting a turn, so the reaction can be tested without one.

## Turn it on

The reaction is off by default. An admin turns on **Away reactions** (`away_reaction`) with
`/settings` for the server or one channel, or from the CLI:

```bash
daimon features set away_reaction on --tier workspace
```

`/away` and `/back` work whether or not it is on. The switch only decides whether Daimon
reacts. See [Features](features.md#away-reactions) for its levels.

## Send statuses from another system

A deployment can push statuses from a shared leave calendar, people's own calendar entries
or an HR tool. Daimon does not read calendars itself. The feed sends its statuses with the
`replace_away_statuses` tool, which needs an operator API token with the `away:write`
permission (see [Operator tokens](operator-tokens.md)). Add `token:renew` to that token so the feed
can [renew it](operator-tokens.md#renew-a-token) before it expires, without a person.

A workflow published by an admin can send them too, with no token: its Action step calls the
same tool with the same source and statuses. See [Steps for admins](workflows-advanced.md#steps-for-admins).

Each push names a source and gives all of that source's statuses. It replaces what the
source sent before, in one step, so sending the same list again changes nothing, and an
empty list clears the source. Statuses that have already ended are left out. Other sources
and people's own `/away` statuses are not touched.

```json
{
  "source": "leave-calendar",
  "statuses": [
    {
      "platform_user_id": "123456789012345678",
      "kind": "away",
      "starts_at": "2026-12-24T00:00:00+08:00",
      "ends_at": "2026-12-31T23:59:59+08:00"
    },
    {
      "platform_user_id": "234567890123456789",
      "kind": "limited",
      "starts_at": "2026-12-28T00:00:00+08:00",
      "ends_at": "2027-01-02T23:59:59+08:00"
    }
  ]
}
```

`platform_user_id` is the Discord user id. Times need a time zone. One push holds at most
5000 statuses. When both an away and a limited status cover the same moment, away wins.

## Your data

A person's statuses, from every source, and their `/back` time are part of what Daimon
erases when they delete their data with `/privacy`. Statuses that ended more than 30 days
ago are deleted the next time any status in the workspace is written.
