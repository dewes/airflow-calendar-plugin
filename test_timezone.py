"""Cron events must be emitted at the DAG's real UTC instant, not its local wall time."""
import pytest

pytest.importorskip("airflow")
pytest.importorskip("croniter")

from datetime import datetime
from zoneinfo import ZoneInfo

from airflow_calendar.utils import _add_cron_events


def starts(tz, schedule="0 8 * * *", start=datetime(2024, 6, 10), end=datetime(2024, 6, 13)):
    events = []
    _add_cron_events(events, _Dag(), schedule, tz, start, end,
                     run_history={}, avg_seconds=60, bg_color="#fff",
                     task_count=0, history_data=[])
    return [e["start"] for e in events]


class _Dag:
    dag_id = "test_dag"


def test_dag_timezone_is_converted_to_utc():
    assert starts(ZoneInfo("America/Sao_Paulo")) == [
        "2024-06-10T11:00:00Z", "2024-06-11T11:00:00Z", "2024-06-12T11:00:00Z"]


def test_utc_dag_is_unchanged():
    assert starts(ZoneInfo("UTC")) == [
        "2024-06-10T08:00:00Z", "2024-06-11T08:00:00Z", "2024-06-12T08:00:00Z"]


def test_status_matches_run_history_key():
    """The key format used by build_calendar_events must line up with the emitted tick."""
    events = []
    _add_cron_events(events, _Dag(), "0 8 * * *", ZoneInfo("America/Sao_Paulo"),
                     datetime(2024, 6, 10), datetime(2024, 6, 11),
                     run_history={"2024-06-10T11:00:00": "success"},
                     avg_seconds=60, bg_color="#fff", task_count=0, history_data=[])
    assert events[0]["extendedProps"]["status"] == "success"


def test_dst_crossing_is_monotonic_and_unique():
    # US DST starts 2024-03-10; a daily 02:30 tick must not repeat or go backwards.
    ticks = starts(ZoneInfo("America/New_York"), "30 2 * * *",
                   datetime(2024, 3, 8), datetime(2024, 3, 14))
    assert ticks == sorted(ticks)
    assert len(ticks) == len(set(ticks))
