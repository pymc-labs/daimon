- **Company data changes through its connection.** In chat, `make_change` on a tool of a
  company data server shows the server's own card and sends exactly what was pressed. A tool
  an admin gave Full access runs without a card, and one that needs a person or edits a file
  always asks. From a coding tool, `make_change` makes the change in one step, and the app is
  what asks the person. Where `connections` is on, agents no longer get the server's tools as
  their own: a new conversation uses the connection, and one that already has them keeps them
  until its next update, with the levels an admin set. Such agents need Daimon's own tools.
