"""Fractional order keys for cells: strings that sort in display order.

A key is an integer part, whose first character gives its length, then a fraction in
base 62 that never ends in ``0`` (the scheme of David Greenspan's "Implementing
Fractional Indexing"). There is a key between any two, so a cell placed or moved
rewrites only its own key. A placed key ends in random digits, so two people adding a
cell at the same place on two branches get distinct keys and both cells keep a place
after the merge.
"""

from __future__ import annotations

import bisect
import secrets
from collections.abc import Sequence

DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_ZERO = DIGITS[0]
_SMALLEST_INTEGER = "A" + _ZERO * 26
# Random digits after a placed key's own: 62**6, about 36 bits.
_TAIL_DIGITS = 6


def _integer_length(head: str) -> int:
    if "a" <= head <= "z":
        return ord(head) - ord("a") + 2
    if "A" <= head <= "Z":
        return ord("Z") - ord(head) + 2
    raise ValueError(f"invalid order key head: {head!r}")


def _split(key: str) -> tuple[str, str]:
    integer = key[: _integer_length(key[0])]
    return integer, key[len(integer) :]


def is_valid(key: object) -> bool:
    """A key this module could have made."""
    if not isinstance(key, str) or not key or key == _SMALLEST_INTEGER:
        return False
    if any(ch not in DIGITS for ch in key):
        return False
    try:
        integer, fraction = _split(key)
    except ValueError:
        return False
    return len(integer) == _integer_length(key[0]) and not fraction.endswith(_ZERO)


def _midpoint(a: str, b: str | None) -> str:
    """A fraction strictly between fractions *a* and *b* (``None``: one)."""
    if b is not None:
        n = 0
        while (a[n] if n < len(a) else _ZERO) == b[n]:
            n += 1
        if n > 0:
            return b[:n] + _midpoint(a[n:], b[n:])
    low = DIGITS.index(a[0]) if a else 0
    high = DIGITS.index(b[0]) if b is not None else len(DIGITS)
    if high - low > 1:
        return DIGITS[round(0.5 * (low + high))]
    if b is not None and len(b) > 1:
        return b[:1]
    return DIGITS[low] + _midpoint(a[1:], None)


def _random_between(a: str, b: str | None) -> str:
    """A fraction strictly between *a* and *b* (``None``: one) ending in random digits."""
    prefix = ""
    if b is not None:
        n = 0
        while (a[n] if n < len(a) else _ZERO) == b[n]:
            n += 1
        prefix, a, b = b[:n], a[n:], b[n:]
    low = DIGITS.index(a[0]) if a else 0
    high = DIGITS.index(b[0]) if b is not None else len(DIGITS)
    if high - low > 1:
        digit = DIGITS[low + 1 + secrets.randbelow(high - low - 1)]
        tail = "".join(secrets.choice(DIGITS) for _ in range(_TAIL_DIGITS - 1))
        return prefix + digit + tail + secrets.choice(DIGITS[1:])
    # Adjacent digits: keep the lower one, and anything after it stays below *b*.
    return prefix + DIGITS[low] + _random_between(a[1:], None)


def _increment(integer: str) -> str | None:
    head, digits = integer[0], list(integer[1:])
    for i in reversed(range(len(digits))):
        value = DIGITS.index(digits[i]) + 1
        if value < len(DIGITS):
            digits[i] = DIGITS[value]
            return head + "".join(digits)
        digits[i] = _ZERO
    if head == "Z":
        return "a" + _ZERO
    if head == "z":
        return None
    head = chr(ord(head) + 1)
    if head > "a":
        digits.append(_ZERO)
    else:
        digits.pop()
    return head + "".join(digits)


def _decrement(integer: str) -> str | None:
    head, digits = integer[0], list(integer[1:])
    for i in reversed(range(len(digits))):
        value = DIGITS.index(digits[i]) - 1
        if value >= 0:
            digits[i] = DIGITS[value]
            return head + "".join(digits)
        digits[i] = DIGITS[-1]
    if head == "a":
        return "Z" + DIGITS[-1]
    if head == "A":
        return None
    head = chr(ord(head) - 1)
    if head < "Z":
        digits.append(DIGITS[-1])
    else:
        digits.pop()
    return head + "".join(digits)


def key_between(a: str | None, b: str | None) -> str:
    """The shortest-tending key strictly between *a* and *b* (``None``: no bound)."""
    if a is not None and b is not None and a >= b:
        raise ValueError(f"order keys out of order: {a!r} >= {b!r}")
    if a is None:
        if b is None:
            return "a" + _ZERO
        integer, fraction = _split(b)
        if integer == _SMALLEST_INTEGER:
            return integer + _midpoint("", fraction)
        if integer < b:
            return integer
        lower = _decrement(integer)
        if lower is None:
            raise ValueError("no order key below the smallest")
        return lower
    integer, fraction = _split(a)
    if b is None:
        higher = _increment(integer)
        return integer + _midpoint(fraction, None) if higher is None else higher
    b_integer, b_fraction = _split(b)
    if integer == b_integer:
        return integer + _midpoint(fraction, b_fraction)
    higher = _increment(integer)
    if higher is not None and higher < b:
        return higher
    return integer + _midpoint(fraction, None)


def placed_between(a: str | None, b: str | None) -> str:
    """A key strictly between *a* and *b* that ends in random digits."""
    if a is None and b is not None and _split(b)[0] != _SMALLEST_INTEGER:
        # Below *b*'s integer part, or every cell placed first halves the fraction.
        b = _split(b)[0]
    key = key_between(a, b)
    integer, fraction = _split(key)
    if b is not None and _split(b)[0] == integer:
        return integer + _random_between(fraction, _split(b)[1])
    # Any fraction keeps *key*'s integer part below *b*'s.
    return integer + _random_between(fraction, None)


def sequential(count: int) -> list[str]:
    """*count* increasing keys with nothing random in them: the same on every machine."""
    keys: list[str] = []
    for _ in range(count):
        keys.append(key_between(keys[-1] if keys else None, None))
    return keys


def reassign(current: Sequence[str | None]) -> dict[int, str]:
    """New keys for the positions of *current* (the keys in wanted order) that need one.

    The longest strictly increasing run of valid keys stays; every other position (a
    new cell, ``None``; a moved one; one tied with or invalid beside its neighbours)
    gets a placed key between the kept keys either side. Returns ``{position: key}``.
    """
    kept = _longest_increasing(current)
    assigned: dict[int, str] = {}
    below: str | None = None
    for position, key in enumerate(current):
        if position in kept:
            below = key
            continue
        above = next(
            (current[later] for later in range(position + 1, len(current)) if later in kept),
            None,
        )
        below = placed_between(below, above)
        assigned[position] = below
    return assigned


def _longest_increasing(keys: Sequence[str | None]) -> set[int]:
    """Positions of a longest strictly increasing run of valid keys."""
    tails: list[str] = []  # smallest last key of a run of each length
    tail_positions: list[int] = []
    previous: dict[int, int | None] = {}
    for position, key in enumerate(keys):
        if not is_valid(key):
            continue
        assert key is not None
        length = bisect.bisect_left(tails, key)
        previous[position] = tail_positions[length - 1] if length else None
        if length == len(tails):
            tails.append(key)
            tail_positions.append(position)
        else:
            tails[length] = key
            tail_positions[length] = position
    kept: set[int] = set()
    at = tail_positions[-1] if tail_positions else None
    while at is not None:
        kept.add(at)
        at = previous[at]
    return kept
