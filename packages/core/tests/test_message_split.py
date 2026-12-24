import re

import pytest
from daimon.core.message_split import UnbreakableTextError, split_fenced

_LINK = re.compile(r"\[[^\]]+\]\(<https://[^>]+>\)")


@pytest.mark.parametrize("prefix", ["  ", "- ", "paragraph\n  ", "paragraph\n- ", "1. ", " · "])
def test_split_does_not_send_whitespace_or_a_bullet_before_a_link(prefix: str):
    link = "[Link](<https://example.com/>)"
    with pytest.raises(UnbreakableTextError):
        split_fenced(prefix + link, len(link), keep_together=_LINK)


def test_word_boundary_can_move_forward_to_the_end_of_a_link():
    link = f"[{'x' * 50} label](<https://example.com/>)"
    text = link + "x" * 100
    chunks = split_fenced(text, len(link) + 4, word_boundary=True, keep_together=_LINK)
    assert chunks[0] == link
    assert "".join(chunks) == text
