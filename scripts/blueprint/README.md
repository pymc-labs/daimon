# Daimon Blueprint

A zoomable map of the code, by concept and by folder. The
[map of main](https://pymc-labs.github.io/daimon/blueprint/) is on the docs site, and each
pull request gets a comment with a map of its changes.

It is drawn from the code, so there is nothing to keep in step. When a new file or folder
does not explain itself, the check names the one line to add:

- **Where a file belongs:** a docstring line `Concept: billing`. Put it in a folder's
  `__init__.py` to cover the folder. Most paths already match a word in `blueprint.toml`.
- **What it is:** the first sentence of its docstring.
- **A new concept:** three lines in `blueprint.toml`.

**Design first:** a file with only a docstring and empty definitions is drawn as planned.

Links come from imports and names. Calls through an object or between services are not seen.

```bash
python3 scripts/blueprint/build.py --base main   # writes site/blueprint/index.html
python3 -m unittest discover scripts/blueprint
```

It needs Python 3.12 and Node. Nothing depends on it: to remove it, delete this folder and
`.github/workflows/blueprint.yml`, then the lines `git grep -i blueprint` finds. `Concept:`
lines are plain text and can stay.
