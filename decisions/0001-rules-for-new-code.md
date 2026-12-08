# 0001: Rules for new code

Every new module, function and test follows these rules, and so does code a change
moves or ports. They exist so that a reader, a reviewer or an agent can tell from a
signature which id, which code and which shape it holds, and so that the code that
exists can be split up without breaking. Write new code this way from its first commit.
If a rule cannot be followed, stop and say so in the pull request.

`uv run daimon-check` runs the checks named below on what a branch changes before a
push, and CI runs the same tools on a pull request. In CI the ratchet and the test type
check are warnings: they report a finding and do not fail the pull request. The ratchet
reads only the files a change touches, and measures each definition in them against its
version at the base.

## The rules

### 1. Where a new file goes

Put a new file in the subpackage of its area, an existing one such as `core/stores` or
`core/turn`. If no area fits, start a new subpackage. Never add a module directly in
`daimon/core/` unless its path is in `scripts/core_module_allow.json`; the pull request
that adds such a module adds its line. The ratchet fails a new module directly in
`daimon/core/` that the list does not name.
A new subpackage adds its entry to `architecture.toml` and commits the guide that
`scripts/generate_architecture.py` writes into it.

### 2. Imports go downward

The layers run from `ids` and `errors` up through `config`, models and stores, domain
services, `turn` and `workflows`, to entry points. A package outside core may import
core; core reaches it only through a Protocol wired at start. Do not import inside a
function to dodge a cycle. A function-level import is allowed for an optional heavy
dependency, with a comment naming it, and for a port whose default looks the old
function up at call time (rule on string patches, below).

Each new package gets import-linter contracts in `pyproject.toml` when it is created,
with no ignores: a `layers` line that places it, and a `protected` line for each of its
internal modules. A contract never names a package that does not exist yet. Core's
existing modules share one large import cycle, so `config`, `stores`, `turn` and
`workflows` are in no `layers` contract while it stands, and a change is not asked to
break it. `tests/test_import_contracts.py` shows both shapes on a made-up package pair,
with `daimon.testing.import_contracts` for a new package's own planted-import test.
import-linter checks the contracts in `pyproject.toml`; nothing checks an import that no
contract covers.

### 3. Public API

Import another subpackage only through the names in its `__init__.__all__`. A name that
starts with `_` is private to its module and is never imported elsewhere. A helper shared
inside a package gets a public name in a module the package does not export.

### 4. Ids

Every id has a type from `core/ids.py`: `TenantId` (a workspace), `AccountId`,
`SourceId`, `AgentId` (Daimon's) against `ProviderAgentId` (the model provider's),
`SessionId`, `RoomKey`, `ThreadKey`, `MessageKey` and `IdentityRef`. A raw `str`, `int`
or `UUID` id exists only on the line that parses input, and is wrapped there.

`core/ids.py` is open to additions: a change that needs a new id adds it there as a
`NewType`. An existing id never changes and is never removed. The ratchet fails a change
to, or the removal of, any top-level name the file binds, so the file keeps no `__all__`
or other list that grows. It reads each `NewType` there as the type of the parameter
named after it (`TenantId` for `tenant_id`), and fails a new signature, or a parameter a
change adds, that is named after an id and not typed with it. Nothing checks where a raw
id is wrapped.

### 5. Closed sets

A value from a fixed set is a `Literal` alias, or a `StrEnum` if it is stored or
iterated. It is defined once, in the subpackage that owns it; there is no central codes
file. Never write `platform: str`, `reason: str`, `kind: str` or `origin: str`; the
platforms are `core.ids.Platform`. Branch with `match` and end with `assert_never`. The
ratchet fails a new signature, or a parameter a change adds, that types `platform`,
`origin`, `reason` or `kind` as `str` or `str | None`; other names are a review rule.

### 6. Shapes

- Pydantic v2 for anything parsed from outside: HTTP bodies, webhooks, SDK responses at
  the boundary, JSON columns, the workspace file and settings. Also for store rows.
- A frozen `@dataclass(slots=True)` for values passed inside the code.
- `TypedDict` only for a third party's payload handed back verbatim.
- A `dict[str, Any]` or `dict[str, object]` never leaves the function that parsed it.
  The ratchet fails a source file that has more of them, anywhere in it, than at its
  base; a new file may have none.

### 7. SDK types stop at the edge

The SDKs are `anthropic`, `openai`, `google`, `discord`, `slack_sdk` and
`microsoft_teams`. A provider SDK is imported only in its `mux.drivers.*` package. An
adapter may name its own platform's SDK types anywhere inside that adapter: `discord`
in the Discord adapter, `slack_sdk` in the Slack adapter and `microsoft_teams` in the
Teams adapter. Core and shared code take and return Daimon types. Never import an SDK's
private module.

The ratchet fails a new signature, or a parameter a change adds, that names an SDK type
outside mux, outside the adapter for that SDK's platform, and outside the SDK-client
ports below. It reads parameter and return annotations only. It also fails a source file
that has more `anthropic` imports than at its base, anywhere in the file and not counting
those a moved definition carries, outside mux and the two port files. Rules 4, 5 and 7 bind every signature of a new definition, and the
parameters a change adds to an old one.

The ratchet exempts exactly two paths for the SDK-client ports of the turn's test seam,
which are added separately: `packages/core/daimon/core/turn/sdk_ports.py` for the ports
and `packages/testing/daimon/testing/turn/sdk_fakes.py` for their fakes. It names the
ports: `AgentResolution` (agent and environment resolution), `SessionCreation` (session
creation) and `ModelCall` (the model call). In those files a port's class, or a fake
whose class name holds the port's, may name SDK types, and the files' `anthropic`
imports are not counted. A port method whose signature repeats the old function it
stands over is not judged on that signature. A fake may take more parameters than the
limit, and records its calls in a typed record, not a loose dict.

### 8. Types are complete

basedpyright runs in strict mode on all source code; tests run in standard mode (rule
11). A new subpackage gets an `executionEnvironments` entry in `pyproject.toml` that
adds `reportAny` and `reportExplicitAny`, and turns `reportDeprecated` and
`reportPrivateImportUsage` back on; those two are off for the code that exists.
`tests/test_type_checker_config.py` fails an entry that lacks one of the four. Add no
`# type: ignore` or `# pyright: ignore`. A gap in a library gets a stub in `typings/` or
a typed wrapper in the boundary module.

The ratchet fails a new definition with an `Any` in an annotation, a `cast(` or one of
those two comments. It fails an old definition with more of any of the three than at its
base, and a source file whose code outside any function has more than at its base. It
does not count `# noqa`, which ruff's `RUF100` polices.

### 9. Errors and tasks

- Raise a Daimon exception: a subclass of `daimon.core.errors.DaimonError` whose `code`
  is a `Literal` attribute.
- Catch `Exception` only at an entry point: a request handler, a task supervisor or a
  loop step. Log it with structlog.
- Start tasks inside a task group owned by an entry point. No bare
  `asyncio.create_task`.

### 10. Size

- A new source file stays under 600 lines and fails over 800. A file that already
  exists is never failed on its length.
- A function stays under 60 lines and fails over 80. Its complexity is ruff's C901 at
  the limit in `[tool.ruff.lint.mccabe] max-complexity` (15), aiming for 12, with no
  second measure. It takes 6 parameters or fewer; beyond that, pass a request dataclass.
- Each limit is one number, and a value over it fails: 80 lines, complexity 15, 6
  parameters, 800 lines for a new file. 600, 60 and 12 are targets for a reviewer.
- A new function over a limit fails. An old function fails when it crosses a limit it
  was under. An old function already over the length or complexity limit fails when its
  complexity grows at all or its length grows by more than 5 lines; one already over the
  parameter limit may still gain parameters. A nested function counts toward the
  function it is in. A file the change does not touch is never read.

The ratchet checks these numbers; the targets are for a reviewer.

### 11. Tests go through the seams

- Use the turn pipeline's ports and fakes, the fake providers and platforms, the
  database fixtures and the conformance kits.
- Never `mock.patch("daimon...")` or `monkeypatch.setattr(<daimon module>, ...)` in a
  new test. The ratchet fails a file with more string patches of `daimon.*` than at its
  base (`patch("daimon...")`, `monkeypatch.setattr("daimon...", ...)`); patching a module
  object is a review rule.
- No real waits: inject the clock and short timeouts. A new test file runs under 5 s in
  CI or says why in its docstring.
- A new test file passes standard-mode type checking (`pyrightconfig.tests.json`), and a
  test file never gains errors. `scripts/type_ratchet.py` runs the checker on the base
  and on the head, with no baseline file; CI and `daimon-check` run it on the test files
  a change adds or changes.

### 12. One name per concept, and no hand-kept lists

- Use one code name per concept: `tenant` in code and "workspace" in what a person
  reads; `account` for a person in a workspace; `identity` for an account on a platform;
  `room`; `TurnOrigin`.
- Never add a hand-kept list of tools, tables, packages, routes or pages. Declare at the
  source and compute. If a list cannot be avoided, it lives in one place with a test that
  finds its members from the code.
- A decision that rules out an alternative gets a record in `decisions/`.

## Moved code and ported code

A change that splits a module moves code it did not write. These rules say what the
ratchet holds it to.

- A definition is measured against its version at the base. The ratchet finds that
  version by qualified name (`f`, `Class.method`) in the same file, then through a move
  map, then as a definition of the same name gone from another file. A name defined more
  than once is one definition per variant: `C.x (setter)`, `f (overload 2)`, or `f (2)`
  for a second plain one.
- A move map is a JSON file in `scripts/codemods/moves/` that the change adds or edits:
  `{"new name": "old name"}`, either side written `name` or `path::name`. A rename needs
  one. An unqualified entry that could mean more than one definition is a finding.
- A pure move passes unchanged, even over a limit. It fails if it grows under rule 10 or
  gains an `Any`, a `cast(` or a suppression. The typed-id, closed-set and SDK rules bind
  only the parameters a change adds.
- A moved definition brings its loose dicts and `anthropic` imports with it, so its new
  file does not count them again. A new file is excused a module-level `anthropic` import
  only when a definition moved into it through a move-map entry came from a file with
  that same import. String patches count where they are, and a move does not carry them.
- A block carved out of a larger function into a new one is measured against the
  function it came from, through the move map. When that function was over a limit, each
  part is held to the rules for an old function. The parts together may hold no more
  lines than it plus 3 for each extra part and 5 more. Their complexities added up, less
  1 for each extra part, may be no more than its.
- Code ported from a prototype or from another branch is new code. It is rewritten to
  these rules as it is ported (typed ids and codes, no `Any`, no `cast(`, frozen results,
  functions within the limits), no move map names it, and the ratchet measures it as new.
- Existing string patches keep working. A port that stands in front of a function the
  tests patch by name always has a value, and its default looks the old name up in its
  old module at call time, so a patch of the old name still takes effect. A split
  rewrites every string patch and module-object patch of a name it moves to the module
  that now looks it up. Re-exports stay for imports only. A split adds no patch.
- A switch kept as a module constant becomes a field of a frozen, slotted rules object
  that its caller passes in, with today's value as the default. A test passes a
  different object instead of patching the constant.

## Why

Types help most where they add structure: ids, closed codes, SDK types stopped at the
edge, and one contract with the web app generated from the code. Driving `Any` to zero in
old code is not the goal. Most of the old code's suppressions come from two habits:
handlers registered from closures, and package helpers named private and imported by
siblings. `packages/core` is several hundred flat modules with one import cycle across
most of them, and more than 1,700 string patches in the tests pin internals. The hottest
files cannot be split until the tests have a seam.

## Alternatives not taken

- Splitting core into many uv packages. Each package adds an entry to hand-kept lists:
  root dependencies, `[tool.uv.workspace]`, `[tool.uv.sources]`, the checker's
  `include`, pytest's `testpaths` and the tests' type-check settings, the adapters'
  independence contract, and `scripts/ci/plan.py`. Import-linter contracts give the same
  boundaries for free.
- A dependency-injection framework. Explicit deps objects (`TurnDeps`, `McpRuntime`) read
  better to agents and reviewers; split them into small ports instead.
- Result types or msgspec. Either adds a second error model beside exceptions, or a
  second validation library beside Pydantic, and speed is not a measured problem. Typed
  exceptions with `Literal` codes do the job.
- A second type checker, such as mypy, or ty as a gate. Two checkers mean two sets of
  suppressions, and ty is in beta. basedpyright is the one checker.
- Absolute complexity limits. Ruff's C901 would fail many times over on the code that
  exists, so it stays out of ruff's `select` and the ratchet blocks growth instead.
- Renaming `tenant` to `workspace` across the code. It touches thousands of identifiers
  and columns and conflicts with every open branch. `tenant` stays in code and
  "workspace" in text.
- Gating CI on vulture or deptry. Vulture reports many false findings (handlers
  registered by decorator look unused), and deptry's findings in core are mostly false.
- Rewriting the backend in TypeScript, whole or in part. The data and modelling side
  stays Python, so the result would still be two languages. The web app stays TypeScript
  and gets its types from the Python API's OpenAPI document. Tool authors outside Python
  write an MCP server.
