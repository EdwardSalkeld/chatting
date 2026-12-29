import random

import pytest

from app.worker.speculative_quota import WEEK_SECONDS, Job, choose_pair, eligible


NOW = 1_000_000


def snapshot(used=89, reset=NOW + 100):
    return {
        "ordinary_usage_allowed": True,
        "windows": [
            {"duration_minutes": 10080, "used_percent": used, "resets_at": reset}
        ],
    }


def test_only_fresh_weekly_reading_in_window_is_eligible():
    assert eligible(snapshot(), NOW, NOW)
    assert not eligible(snapshot(used=90), NOW, NOW)
    assert not eligible(snapshot(reset=NOW), NOW, NOW)
    assert not eligible(snapshot(reset=NOW + 6 * 3600), NOW, NOW)
    assert not eligible(snapshot(), NOW - 181, NOW)
    assert not eligible(snapshot(), NOW + 1, NOW)
    assert not eligible(
        {"ordinary_usage_allowed": False, "windows": snapshot()["windows"]}, NOW, NOW
    )
    assert not eligible(
        {"ordinary_usage_allowed": None, "windows": snapshot()["windows"]}, NOW, NOW
    )
    assert not eligible({"ordinary_usage_allowed": True, "windows": []}, NOW, NOW)
    assert not eligible(snapshot(used=float("nan")), NOW, NOW)


def test_prefers_untried_pairs_then_oldest():
    jobs = [Job("security", "audit", "high"), Job("cleanup", "clean", "high")]
    assert (
        choose_pair(jobs, ["a"], [("security", "a")], rng=random.Random(1))[0].name
        == "cleanup"
    )
    assert (
        choose_pair(
            jobs, ["a"], [("security", "a"), ("cleanup", "a")], rng=random.Random(1)
        )[0].name
        == "security"
    )
    with pytest.raises(ValueError):
        choose_pair([], ["a"], [], rng=random.Random(1))


def test_weekly_pacing_and_final_six_hour_reserve():
    # Empty usage stays idle until 10% of the seven-day period has passed.
    assert not eligible(snapshot(used=0, reset=NOW + WEEK_SECONDS), NOW, NOW)
    assert not eligible(snapshot(used=0, reset=NOW + WEEK_SECONDS * 0.9), NOW, NOW)
    assert eligible(snapshot(used=0, reset=NOW + WEEK_SECONDS * 0.9 - 1), NOW, NOW)
    # At half a week, the target is 60% remaining, and equality does not start.
    assert not eligible(snapshot(used=40, reset=NOW + WEEK_SECONDS / 2), NOW, NOW)
    assert eligible(snapshot(used=39, reset=NOW + WEEK_SECONDS / 2), NOW, NOW)
    assert not eligible(snapshot(used=41, reset=NOW + WEEK_SECONDS / 2), NOW, NOW)
    # The prior final-six-hours rule spends surplus down to the 10% reserve.
    assert not eligible(snapshot(used=89, reset=NOW + 6 * 3600), NOW, NOW)
    assert eligible(snapshot(used=89, reset=NOW + 6 * 3600 - 1), NOW, NOW)
    assert not eligible(snapshot(used=90, reset=NOW + 1), NOW, NOW)
    assert not eligible(snapshot(used=0, reset=NOW + WEEK_SECONDS + 1), NOW, NOW)
    assert not eligible(snapshot(used=0, reset=NOW), NOW, NOW)
