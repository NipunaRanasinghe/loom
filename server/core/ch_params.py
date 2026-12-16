"""A list parameter cut to what one ClickHouse form field carries.

A bound parameter travels as one HTTP form field (clickhouse-connect moves any longer
than 4 KiB into the request body), and ClickHouse refuses a field longer than its
`http_max_field_value_size`, 128 KiB by default: "Field value too long". A statement
that binds a list whole (keys to read, groups to order last) takes it in chunks that
each fit, measured as the driver renders them.

A parameter is sent only when UTF-8 can encode every string it holds (`encodes`).
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence

from clickhouse_connect.driver.binding import format_bind_value

from server.core.hashing import valid_unicode

# Half the server's default field limit: room for the driver's quoting and for a
# server configured lower.
FIELD_BYTES = 64 * 1024  # not a setting: follows ClickHouse's default field limit


def rendered_width(value: object) -> int:
    """The bytes `value` adds to a bound list parameter: its rendering, and the `, `
    that separates it from its neighbour. Bytes, as the field is measured: a CJK
    character is three of them."""
    return len(format_bind_value(value, top_level=False).encode()) + 2


def chunks_multi[T](
    values: Sequence[T], *, widths: Callable[[T], Sequence[int]], limit: int = FIELD_BYTES
) -> Iterator[list[T]]:
    """`values` in order, in lists where the rendering of EVERY parameter they feed is
    at most `limit` bytes. `widths(value)` gives, in the order the statement binds its
    parameters, the bytes the value adds to each (see `rendered_width`); the brackets
    count once a list is opened. A value wider than `limit` on one parameter is a chunk
    alone — no cut of the list makes it fit — so it meets the bound's error itself
    instead of taking a neighbour with it."""
    chunk: list[T] = []
    sizes: list[int] = []
    for value in values:
        added = list(widths(value))
        if sizes and any(s + a > limit for s, a in zip(sizes, added, strict=True)):
            yield chunk
            chunk, sizes = [], []
        if not sizes:
            sizes = [2] * len(added)  # the brackets
        chunk.append(value)
        sizes = [s + a for s, a in zip(sizes, added, strict=True)]
    if chunk:
        yield chunk


def pair_widths(pair: tuple[object, object]) -> tuple[int, int]:
    """The `widths` of a pair whose two halves feed two list parameters, such as a key
    and its version."""
    return rendered_width(pair[0]), rendered_width(pair[1])


def chunks[T](values: Sequence[T], *, limit: int = FIELD_BYTES) -> Iterator[list[T]]:
    """`values` in order, in lists whose rendered parameter (`[v1, v2, ...]`) is at
    most `limit` bytes of UTF-8; a value longer than `limit` on its own is a chunk
    alone."""
    return chunks_multi(values, widths=lambda value: (rendered_width(value),), limit=limit)


def fitting[T](values: Sequence[T], *, limit: int = FIELD_BYTES) -> list[T]:
    """The leading values of `values` that one parameter of at most `limit` bytes
    carries (all of them when they fit)."""
    return next(chunks(values, limit=limit), [])


def fits[T](values: Sequence[T], *, limit: int = FIELD_BYTES) -> bool:
    """Whether one parameter of at most `limit` bytes carries all of `values`."""
    return len(format_bind_value(list(values)).encode()) <= limit


def encodes(value: object) -> bool:
    """Whether UTF-8 can encode every string a bound parameter holds: the value itself,
    the items of a list or tuple, the keys and values of a map, at any depth. Bytes,
    numbers, dates and None hold none.

    A lone surrogate (half of a UTF-16 pair, which JSON can carry) is the string it
    cannot. The driver fails to plan a read that binds one, an internal error for what is
    a client's input, and sends a command's parameters in the URL, where the surrogate is
    dropped and the statement carries another string."""
    if isinstance(value, str):
        return value.isascii() or valid_unicode(value)
    if isinstance(value, (list, tuple)):
        # A loop with the string case inline: a key list is thousands of strings, and a
        # call for each costs more than the check.
        for item in value:
            if isinstance(item, str):
                if not (item.isascii() or valid_unicode(item)):
                    return False
            elif not encodes(item):
                return False
        return True
    if isinstance(value, dict):
        return all(encodes(key) and encodes(item) for key, item in value.items())
    return True
