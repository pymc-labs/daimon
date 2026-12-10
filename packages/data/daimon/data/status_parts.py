"""Every part of a source's status, in the order of `daimon.data.status.SLOTS`: the one list
`daimon sources status` reads. A new kind of line is a `Part` in its owner's module and one
entry here, in its slot's place.
"""

from __future__ import annotations

from typing import Final

from daimon.data.beats import WorkerPart
from daimon.data.sources.erased import ErasedPart
from daimon.data.sources.parts import (
    CredentialPart,
    HeadPart,
    HiddenPart,
    LatePart,
    PlacePart,
    ProgressPart,
    RefusedPart,
    ReviewPart,
)
from daimon.data.sources.permissions import PermissionsPart
from daimon.data.sources.word_handling import SearchPart
from daimon.data.status import Part

PARTS: Final[tuple[Part, ...]] = (
    PermissionsPart(),
    HeadPart(),
    ProgressPart(),
    HiddenPart(),
    RefusedPart(),
    CredentialPart(),
    ReviewPart(),
    ErasedPart(),
    PlacePart(),
    LatePart(),
    WorkerPart(),
    SearchPart(),
)
