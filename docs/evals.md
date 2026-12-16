# Evals

Evals check how well an agent handles real work. A suite holds cases: a
conversation, the world the agent can reach, and what a good answer does.
Suites and their results travel between deployments as bundles.

## Suites and cases

A suite has an id, a name and the cases it pins. Each change to a suite saves
a new version, so results always name the version they ran.

A case is one JSON document in the bundle format. Saving a case again adds a
revision; saving the suite pins it in a new version. Its hash covers every field, so
any edit shows. Files a case uses come into the suite with a bundle import.

Check a case before you save it:

```bash
daimon evals cases validate case.json
```

## The world a case runs in

A running case never reaches real services. Each call it makes, over HTTP, git
or an MCP tool, is answered by a fake world built from the case:

1. A response the case recorded for that request.
2. What the case's earlier calls changed, so a read sees an earlier write.
3. A simulated answer, checked against the service's API and kept for reuse.

When nothing can answer, or the case's call limits run out, the call is refused.
Every call is logged with the effects it would have had, such as a created issue.
Pushes go to a private copy of the repository for that item only. Set the
simulator with [`DAIMON_EVALS__SIMULATOR_MODEL`](configuration.md#daimon_evals__simulator_model).

## Who can do what

| Person | Can |
| --- | --- |
| Workspace owner or admin | Everything, on every suite |
| Suite owner | Everything on their suite, including sharing it |
| Editor | Change cases and export bundles |
| Reviewer | See the suite and review results |
| Viewer | See the suite |
| Visitor | Nothing |

Members create suites and own what they create. Owners share a suite with people
or groups. Group membership is checked live. When the platform cannot say, access is denied.

## Bundles

A bundle is a zip with a `bundle.json` manifest, suites, runs and blobs. The
manifest lists every file with its sha256, so accidental damage shows. Only a
signature from a trusted key proves who wrote a bundle.

Validate a bundle folder, zip or encrypted file. This works offline, with no
database:

```bash
daimon evals bundle validate path/to/bundle.zip
```

It prints a JSON report and exits with 1 on any problem. Set
`DAIMON_EVAL_PASSPHRASE` or pass `--passphrase` for an encrypted bundle.

Export and import from the command line:

```bash
daimon evals bundle export --suite support-basics --out support.zip
daimon evals bundle import support.zip
```

Import also takes a bundle folder. Export replaces people with neutral labels.
Only an admin can keep identities.

Imported runs are records: unfinished ones arrive cancelled and never run here.
File contents live in the [artifact store](configuration.md#daimon_artifacts__backend)
when one is set up, otherwise in the database.

### Signatures and encryption

Set [`DAIMON_EVALS__SIGNING_KEY`](configuration.md#daimon_evals__signing_key) to sign
exported bundles. With
[`DAIMON_EVALS__TRUSTED_KEYS`](configuration.md#daimon_evals__trusted_keys) set,
import takes only bundles signed by those keys or this deployment's key. A bad
signature from a trusted key is always refused.

A passphrase encrypts the bundle with AES-256-GCM and a scrypt key. Share the
passphrase another way than the file. Export and import encrypted bundles from the
command line.
<!-- knowledge: web -->
The web app can do both too.
<!-- /knowledge -->

## Where to use it

Evals live in the operator `daimon evals` commands. Chat does not offer them.

<!-- knowledge: web -->
They also live in the evals section of the [web app](web.md), under `/api/evals`.
The section is on by default. A workspace admin can hide it under **Admin** >
**Settings**, and a deployment that sets
[`DAIMON_WEB__MODULES`](configuration.md#daimon_web__modules) has to list `evals`
to keep it.
<!-- /knowledge -->

The same rules apply on both.
