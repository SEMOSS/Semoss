"""Return a long list of estimate lines in pages, and say when a page is not all of them.

A reply that quietly stopped at its first lines let a service whose lines came later in the
window look as if it had none. Every list now reports how many lines exist, how many are in
this reply and where the next ones start. Totals are always computed from all the lines."""

from collections.abc import Sequence

from pydantic import Field

from semoss_cost.models import Model
from semoss_cost.semoss_usage import SyncWindow

LINE_LIMIT = 500


class LinesRequest(SyncWindow):
    """A window plus the first line wanted, for reading past the first page."""

    offset: int = Field(default=0, ge=0, le=1_000_000)


def page_lines(
    lines: Sequence[Model], offset: int = 0, limit: int = LINE_LIMIT
) -> dict[str, object]:
    """One page of ``lines`` with the fields that say what is missing from it."""
    page = lines[offset : offset + limit]
    end = offset + len(page)
    more = end < len(lines)
    note = None
    if more or offset:
        shown = f"lines {offset + 1}-{end}" if page else "no lines"
        note = (
            f"This reply shows {shown} of {len(lines)}; the totals above count all "
            f"{len(lines)}."
            + (
                f" Send offset {end} for the next lines, or ask for a shorter window."
                if more
                else ""
            )
        )
    return {
        "lines": [line.model_dump(mode="json") for line in page],
        "total_lines": len(lines),
        "returned_lines": len(page),
        "offset": offset,
        "truncated": more,
        "next_offset": end if more else None,
        "page_note": note,
    }
