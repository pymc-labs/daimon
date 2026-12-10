- **Operators can link a person to their account at an outside tool.**
  `daimon identity link`, `unlink` and `list` record that a person's account in a
  workspace is also an account such as `notes::u-alice`, for add-ons to read once
  Server history is on. An outside account belongs to one person in a workspace, and
  deleting a person's data removes their links, counted on the privacy panel as
  "accounts at other tools". The upgrade adds the `account_identities` table.
