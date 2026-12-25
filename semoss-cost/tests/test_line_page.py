from datetime import date

import pytest
from pydantic import ValidationError

from semoss_cost.line_page import LINE_LIMIT, LinesRequest, page_lines
from semoss_cost.models import Model


class Item(Model):
    n: int


def items(count: int) -> list[Item]:
    return [Item(n=n) for n in range(count)]


def test_a_list_that_fits_is_returned_whole_with_no_note() -> None:
    page = page_lines(items(3))
    assert page["returned_lines"] == 3 and page["total_lines"] == 3
    assert (page["truncated"], page["next_offset"], page["page_note"]) == (False, None, None)


def test_a_list_exactly_at_the_limit_is_not_cut() -> None:
    page = page_lines(items(LINE_LIMIT))
    assert page["truncated"] is False and page["returned_lines"] == LINE_LIMIT


def test_one_over_the_limit_is_cut_and_says_where_to_continue() -> None:
    page = page_lines(items(LINE_LIMIT + 1))
    assert page["truncated"] is True and page["next_offset"] == LINE_LIMIT
    assert f"lines 1-{LINE_LIMIT} of {LINE_LIMIT + 1}" in str(page["page_note"])
    assert f"offset {LINE_LIMIT}" in str(page["page_note"])
    assert page["lines"][-1] == {"n": LINE_LIMIT - 1}  # type: ignore[index]


def test_a_later_page_names_its_place_and_an_offset_past_the_end_is_empty() -> None:
    last = page_lines(items(7), offset=5, limit=5)
    assert last["lines"] == [{"n": 5}, {"n": 6}] and last["truncated"] is False
    assert "lines 6-7 of 7" in str(last["page_note"]) and "offset" not in str(last["page_note"])
    past = page_lines(items(7), offset=50)
    assert past["lines"] == [] and "no lines of 7" in str(past["page_note"]).replace(
        "shows no lines", "no lines"
    )


def test_the_request_is_a_window_with_a_bounded_offset() -> None:
    assert LinesRequest(start=date(2026, 12, 1), end=date(2026, 12, 2)).offset == 0
    with pytest.raises(ValidationError):
        LinesRequest(start=date(2026, 12, 1), end=date(2026, 12, 2), offset=-1)
    with pytest.raises(ValidationError):
        LinesRequest(start=date(2026, 12, 1), end=date(2026, 12, 2), offset=1_000_001)
