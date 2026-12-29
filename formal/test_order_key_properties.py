"""Property: cells keep the order asked for, and only the cells that must get a new key.

``order_keys.reassign`` gives keys to the cells of a wanted order that need one (SYSTEMS
14). The oracle is Python's string order over the keys it leaves, and a brute-force search
for how many of the keys given could have stayed.
"""

from __future__ import annotations

import os
from itertools import combinations, pairwise

from hypothesis import given, settings
from hypothesis import strategies as st

from strata.notebook.order_keys import is_valid, reassign, sequential

EXAMPLES = int(os.environ.get("ORDER_KEY_EXAMPLES", "2000"))

# Heads at the ends of the integer range and beside its middle, and few digits, so keys
# meet on a prefix, on adjacent digits and at the smallest and largest integers.
_DIGITS = st.sampled_from("01yzAZ")
_LENGTHS = {"A": 26, "B": 25, "Y": 2, "Z": 1, "a": 1, "b": 2, "y": 25, "z": 26}


@st.composite
def _keys(draw: st.DrawFn) -> str:
    head = draw(st.sampled_from(sorted(_LENGTHS)))
    length = _LENGTHS[head]
    fill = draw(_DIGITS)
    integer = head + fill * (length - 1) + draw(_DIGITS)
    return integer + draw(st.text(_DIGITS, max_size=4)).rstrip("0")


# What a hand-edited or badly merged entry can hold.
_BROKEN = st.sampled_from(["", "a", "a0V0", "!", "b1", "A" + "0" * 26])
_WANTED = st.lists(st.one_of(_keys(), st.none(), _BROKEN), max_size=8)


def _most_kept(keys: list[str | None]) -> int:
    valid = [key for key in keys if is_valid(key)]
    return max(
        size
        for size in range(len(valid) + 1)
        for kept in combinations(valid, size)
        if all(a < b for a, b in pairwise(kept))
    )


@settings(max_examples=EXAMPLES, deadline=None)
@given(_WANTED)
def test_reassigned_keys_sort_as_asked_and_most_stay(wanted):
    assigned = reassign(wanted)
    keys = [assigned.get(position, key) for position, key in enumerate(wanted)]

    assert all(is_valid(key) for key in keys)
    assert all(a < b for a, b in pairwise(keys))
    assert len(wanted) - len(assigned) == _most_kept(wanted)


@settings(max_examples=EXAMPLES, deadline=None)
@given(st.integers(0, 6), st.data())
def test_two_branches_that_each_place_a_cell_merge_in_order(count, data):
    base = sequential(count)
    branches = []
    for _ in range(2):
        at = data.draw(st.integers(0, count))
        placed = reassign([*base[:at], None, *base[at:]])
        assert set(placed) == {at}  # only the new cell is written
        branches.append((at, placed[at]))

    merged = sorted([*base, *(key for _, key in branches)])
    assert len(set(merged)) == len(merged)
    for at, key in branches:
        assert [k for k in merged if k in base and k < key] == base[:at]
