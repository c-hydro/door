"""Provider-independent request-planning helpers."""

from __future__ import annotations

from collections.abc import Callable, Iterable


def ordered_dependencies[T](
    selections: Iterable[str],
    dependencies: Callable[[str], Iterable[T]],
) -> tuple[T, ...]:
    """Return the ordered union of dependencies for selected public values.

    Args:
        selections: Public values in request order.
        dependencies: Function returning dependencies for one public value.

    Returns:
        Dependencies in first-use order without duplicates.
    """
    return tuple(
        dict.fromkeys(
            dependency
            for selection in selections
            for dependency in dependencies(selection)
        )
    )
