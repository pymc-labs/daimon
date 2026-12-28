- **Private jobs can search their owner's whole Drive.** `daimon-door` 0.8.0 accepts
  `owner_read` on read tools. Daimon signs `google_workspace_read` with that operation
  only for a proven private job in its owner's private chat; other reads keep `read`.
  Update data servers to `daimon-door` 0.8.0 or later and admit `owner_read` for Drive
  search before upgrading Daimon. Older servers refuse the operation.
