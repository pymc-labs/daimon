"""The inputs of a description's revision, as one short hash.

Everything the page of rules for a revision names: each part's name, op and rule; the tool's
op, rule and owner feature; every fact of `today`; and what `pick` and `old_names` answer for
each sample.
"""

import hashlib
from dataclasses import asdict

from daimon.core.described.shape import Described


def fingerprint(description: Described) -> str:
    """A hash that moves whenever an input of the description's revision does."""
    pick, old_names = description.pick, description.old_names
    inputs = (
        asdict(description.tool.op),
        description.rule,
        description.owner_feature,
        sorted(asdict(description.today).items()),
        [(part.name, asdict(part.op), part.rule) for part in description.parts],
        [
            (
                sorted(sample.items(), key=repr),
                None if pick is None else pick(sample),
                None if old_names is None else sorted(old_names(sample)),
            )
            for sample in description.samples
        ],
    )
    return hashlib.sha256(repr(inputs).encode()).hexdigest()[:16]
