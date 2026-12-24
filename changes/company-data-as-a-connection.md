- **Company data answers as a connection.** A company data server is now used like any
  other connection, once an admin reviewed its tools: `what_can_i_use`, `find_tools` and
  `use_tool` replace `find_company_data` and `read_company_data` in a conversation started
  from a coding tool, and a coding tool can read it directly. Which agents its entry lists
  no longer counts there: the Spaces of the person who asks, the agent's setting and the
  room do. Turn `connections` on in each workspace that reads company data from coding
  tools, and review the server's tools, or those conversations find none. After a read,
  such a conversation can only read more company data and use Daimon's read tools. While a
  connection's tool runs, the chat shows the title its server gave it.
- **Company data changes through its connection.** In chat, `make_change` on a tool of a
  company data server shows the server's own card and sends exactly what was pressed. A tool
  an admin gave Full access runs without a card, and one that needs a person or edits a file
  always asks. From a coding tool, `make_change` makes the change in one step, and the app is
  what asks the person. Where `connections` is on, agents no longer get the server's tools as
  their own: a new conversation uses the connection, and one that already has them keeps them
  until its next update, with the levels an admin set. Such agents need Daimon's own tools.
