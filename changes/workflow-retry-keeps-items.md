- **Retrying a failed For each keeps its items.** Retry from failure runs the
  items that did not succeed, from the list that visit started with, even when
  the list has changed since. Before, an item could be skipped or its work
  could land in another item's conversation. To build the list again, start a
  new run from the step that makes it; every item runs, writes included.
