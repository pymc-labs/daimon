"""The workspace-grants lock key has one owner in product code."""

from pathlib import Path

PRODUCT = Path(__file__).resolve().parents[2]
LOCK_MODULE = PRODUCT / "core/daimon/core/stores/github_lock_order.py"
KEY = "github-tenant-grants:"


def test_workspace_grants_lock_key_is_owned_by_the_helper() -> None:
    found = sorted(
        path.relative_to(PRODUCT).as_posix()
        for path in PRODUCT.rglob("*.py")
        if "tests" not in path.parts and KEY in path.read_text()
    )
    assert found == [LOCK_MODULE.relative_to(PRODUCT).as_posix()]
