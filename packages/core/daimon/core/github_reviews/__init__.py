"""Pull request reviews and questions asked on GitHub with `@<app slug>`.

The model that reads GitHub text holds nothing worth stealing and never writes to GitHub:

- `asks` reads a comment event into an ask. The webhook only stores it.
- `runner` claims an ask, checks the person's push right with GitHub, reserves the money,
  runs a locked worker (`workers`) and posts the result.
- `publish` turns the worker's answer into what GitHub shows. It is the only place that
  decides what the model's text may do there.
- `stores.github_asks` keeps each ask and each model run it paid for, so cost can be
  added up by repository, person, model or month.
"""
