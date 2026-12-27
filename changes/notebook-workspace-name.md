- **Notebooks named with a `_workspace` ending survive a restart.** The
  notebook host used to delete any notebook whose name ended in `_workspace`,
  with its source and attachments, each time it started or was deployed. It
  now removes only the scratch folders left over from the old file layout.
