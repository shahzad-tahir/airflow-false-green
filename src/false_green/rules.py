"""Trigger rules, ported from TriggerRuleDep in Airflow 2.9 to 3.4.

tests/test_against_airflow.py compares this module with the installed Airflow.
"""

from __future__ import annotations

from dataclasses import dataclass

RUN = "run"
WAIT = "wait"
SUCCESS = "success"
FAILED = "failed"
SKIPPED = "skipped"
UPSTREAM_FAILED = "upstream_failed"

ALIASES = {"dummy": "always", "none_failed_or_skipped": "none_failed_min_one_success"}

RULES = frozenset(
    {
        "all_success",
        "all_failed",
        "all_done",
        "all_done_min_one_success",
        "all_done_setup_success",
        "always",
        "all_skipped",
        "none_failed",
        "none_failed_min_one_success",
        "none_skipped",
        "one_done",
        "one_failed",
        "one_success",
    }
)


@dataclass
class Parents:
    """States of the direct parents that have finished, out of ``total``."""

    total: int
    success: int = 0
    failed: int = 0
    skipped: int = 0
    upstream_failed: int = 0
    setups: int = 0
    setups_success: int = 0
    setups_skipped: int = 0

    def add(self, state: str, *, is_setup: bool = False) -> None:
        setattr(self, state, getattr(self, state) + 1)
        if is_setup and state == SUCCESS:
            self.setups_success += 1
        if is_setup and state == SKIPPED:
            self.setups_skipped += 1


def decide(rule: str, p: Parents) -> str:
    """What the scheduler does with a task now: RUN, WAIT, SKIPPED or UPSTREAM_FAILED.

    The scheduler asks this again whenever a parent finishes, so some rules settle
    before all parents are done. That is why the order of events matters.
    """
    if p.total == 0 or rule == "always":
        return RUN

    bad = p.failed + p.upstream_failed
    done = p.success + p.skipped + bad >= p.total

    if rule == "all_success":
        if bad:
            return UPSTREAM_FAILED
        if p.skipped:
            return SKIPPED
        return RUN if done else WAIT

    if rule == "all_failed":
        if p.success or p.skipped:
            return SKIPPED
        return RUN if done else WAIT

    if rule == "all_done":
        return RUN if done else WAIT

    if rule == "all_done_min_one_success":
        if p.skipped:
            return SKIPPED
        if not done:
            return WAIT
        return RUN if p.success else UPSTREAM_FAILED

    if rule == "all_done_setup_success":
        if not done:
            return WAIT
        if p.setups and p.setups_skipped >= p.setups:
            return SKIPPED
        if p.setups and not p.setups_success:
            return UPSTREAM_FAILED
        return RUN

    if rule == "all_skipped":
        if p.success or bad:
            return SKIPPED
        return RUN if done else WAIT

    if rule == "none_failed":
        if bad:
            return UPSTREAM_FAILED
        return RUN if done else WAIT

    if rule == "none_failed_min_one_success":
        if bad:
            return UPSTREAM_FAILED
        if p.skipped == p.total:
            return SKIPPED
        return RUN if done else WAIT

    if rule == "none_skipped":
        if p.skipped:
            return SKIPPED
        return RUN if done else WAIT

    if rule == "one_success":
        if p.success:
            return RUN
        if not done:
            return WAIT
        return SKIPPED if p.skipped == p.total else UPSTREAM_FAILED

    if rule == "one_failed":
        if bad:
            return RUN
        return SKIPPED if done else WAIT

    if rule == "one_done":
        if p.success or p.failed:
            return RUN
        return SKIPPED if done else WAIT

    raise ValueError(f"Unknown trigger rule: {rule}")
