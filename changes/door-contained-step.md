- **A company data server can hold what one workflow step decides.** The
  `daimon-door` package reads audience document version 3, which names a
  contained workflow step. A server declares the tools only such a step may call
  in `step_tools`, and answers how a step ended with `door.step_question`. Daimon
  does not send version 3 yet.
