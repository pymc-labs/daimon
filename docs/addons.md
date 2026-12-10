# Add-ons

An add-on is product code. The operator installs it when they build Daimon's image, never a
workspace, and it is reviewed and pinned like the rest of Daimon. It runs inside Daimon's
process and can reach everything that process can: both database addresses, the token
signing secret, every workspace's rows through Daimon's own database login, and any module.
Install only an add-on you would merge into Daimon itself.

An add-on adds a read-only tool family: tools that read one outside tool for the person who
asks. The product image carries none. Daimon finds an installed add-on by its entry point,
checks it, and refuses a broken one with a reason while the server still starts.

## Write an add-on

### The interface

An add-on imports nothing of Daimon's but `daimon.core.extend`. That package re-exports what
an add-on needs from elsewhere: `TenantId` and Pydantic's `BaseModel`. A family is one
`FamilyDecl`:

```python
from daimon.core.extend import BaseModel, FamilyDecl, ReadTool

FAMILY = FamilyDecl(
    key="notes",                # a workspace turns the family on by this key
    title="notes",              # the person's word for the outside tool
    provider="notes",           # whose accounts an item's owner names
    api_version=(1, 0),         # the interface version you built against
    tools=(ReadTool("find_notes", "Find the notes the person asking may read.", NotesSearch),),
    labels=frozenset({"deals"}),
    make_adapter=NotesAdapter,  # built once per call, from the binding Daimon chose
    settings=NotesSettings,     # what an operator gives one binding; never a secret
)
```

Each tool's `args` is a Pydantic model. Daimon checks a call's arguments against it before
the adapter is built, and the tool's schema comes from it.

The adapter gets a `Binding` that Daimon chose for the verified workspace. It holds the
connection, the provider's namespace and the operator's settings. Read the endpoint from the
binding's settings, never from the environment. The add-on never picks a workspace, a
connection or an endpoint.

The `settings` model is flat: `check_family` refuses any other field by its name. A field has
no alias. A setting's type is `str`, `int`, `float`, `bool`, `HttpUrl`, `AnyUrl`, a `Literal`
of text, numbers or true or false, or `Optional` of one of these.

### Whose an item is

Each `Item` an adapter returns names exactly one of these:

- `owner`: the account at the outside tool that the outside record names as its owner. Take
  it from the record, never from who asked (`ReadCall.subject`).
- `shared`: one of the family's declared labels, for a result shared beyond one account.

An add-on never names a group: it cannot know an organisation's groups. Daimon turns a label
into readers, and a label no workspace maps is read by nobody.

### Limits

An item past a limit on its own fields is dropped and counted before anyone reads it. Daimon
then keeps the items the asker may read, and only then applies the limits on what is shown. So
items a person may not read never push out the ones they may.

A result of more than `MAX_FETCHED_ITEMS` items is refused whole, never cut short. The call
fails, and nothing from it is shown.

| Limit | Value |
| --- | --- |
| Items one call may return (`MAX_FETCHED_ITEMS`) | 500 |
| Items one call shows (`MAX_ITEMS`) | 50 |
| Characters in a reference (`MAX_REF`) | 200 |
| Characters in a title (`MAX_TITLE`) | 200 |
| Characters in a text (`MAX_TEXT`) | 4,000 |
| Bytes of the items one call shows (`MAX_RESULT_BYTES`) | 65,536 |
| Seconds for one call (`CALL_SECONDS`) | 10 |

### The entry point

Name the family under the `daimon.addons` group in the package's `pyproject.toml`:

```toml
[project.entry-points."daimon.addons"]
notes = "daimon_addon_notes:FAMILY"
```

Write `api_version` as the numbers of the `API_VERSION` you built against, never the name
itself: the name always matches the Daimon that runs it. Daimon refuses another major version,
and a newer minor version than its own.

### Test it

Run `daimon.core.extend.conformance` in the add-on's own tests, against a stand-in for the
outside tool:

- `check_family(FAMILY)` lists every rule the declaration breaks, the same list Daimon
  refuses a family by.
- `check_items(FAMILY, items)` lists every way a result breaks its shape, labels or limits.
- `EXAMPLES` holds what an owner and a label mean, as cases. Test that a record owned by
  someone else keeps that person as its owner.

## Install an add-on

### Build an image with it

Build an image from Daimon's, and install the add-on into its environment:

```dockerfile
ARG BASE=ghcr.io/pymc-labs/daimon:0.3.0
FROM ${BASE}
COPY --chown=daimon:daimon notes /tmp/addon-notes
RUN uv pip install --python /app/.venv/bin/python --no-cache /tmp/addon-notes
```

Pin the add-on's version, and run the same image for every service, so every process finds
the same families.

### Check what the image declares

Run this in the image you built:

```bash
daimon addons check
```

It prints each family the image declares, then each refused add-on with its reason. It exits
1 when any add-on is refused.

| Reason | What to do |
| --- | --- |
| `did not import` | The package or one of its dependencies is broken or missing. |
| `not a FamilyDecl` | The entry point names something other than the family. |
| `interface X.Y; this Daimon has A.B` | Install a version of the add-on built for this Daimon. |
| `another add-on claims ...` or `another add-on has the key ...` | Two add-ons want one tool name or key. Remove one; neither loads until then. |
| Any other reason | The declaration breaks a rule; `check_family` names the same one. |

The MCP server also leaves out a family whose tool takes a tool name Daimon uses. `check`
cannot see the server's tools, so the server logs it as `addon_family_refused`, naming the
tool.

### Bind a workspace's connection

A family reads through a connection the workspace names. The operator binds that connection,
in each workspace, to the family and its settings, such as the outside tool's address. Two
workspaces that name one connection get a binding each, so they never share data by a name.

```bash
daimon addons bind notes discord 123456789012345678 notes-demo --set endpoint=notes://demo
daimon addons bindings discord 123456789012345678
daimon addons unbind discord 123456789012345678 notes-demo
```

`bind` takes the family's key, the chat app and its id for the workspace, the connection, and
one `--set name=value` for each setting. It refuses a family that is not installed, a setting
the family does not declare, and a value its model refuses. It stores the values the model
read. `bindings` shows a setting's value only while its family is installed. Binding a
connection again replaces its binding. Deleting a workspace deletes its bindings.

### Turn a family on in a workspace

A family's tools are offered in Demo chat, in a workspace, once all of these hold:

1. [Demo chat](features-capabilities.md#demo-chat) is on there.
2. The workspace's file has a `tool_families` line for the family
   ([the workspace's file](workspace-file.md)).
3. The connection that line names is bound to the family, as above.

A family whose connection has no binding, or is bound to another family, is not offered in
that workspace. A call by its tool's name gets the same answer as a name no tool has: that
tool isn't available here. Nothing shows that the family is installed.

Connect each person to their own account at the outside tool. Until then they see only
shared results, and the agent tells them to ask an admin:

```bash
daimon identity link discord 123456789012345678 alice notes::u-alice
daimon identity list discord 123456789012345678
daimon identity unlink discord 123456789012345678 alice notes:
```

`link` takes the chat app and its id for the workspace, the person, and their account as
`<provider>:<namespace>:<subject>`. The provider is the family's `provider`, and the
namespace is the one the file's line names, or empty.

Turns on OpenAI, Gemini or the self-hosted harness are not offered add-on tools. A person
asking in a Discord room or direct message gets them; every other place reads nothing.
