- **A file can't overwrite a report reader.** `daimon agents update` refuses the
  agent that answers a published report, and `daimon defaults apply` keeps it as
  it is and says so. Before, both could overwrite the reader's prompt and add
  Daimon's tools when its public server URL was configured.
