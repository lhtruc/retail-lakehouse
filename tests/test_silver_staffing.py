import calendar
import datetime
import math
import sys
import unittest
from collections import defaultdict
from pathlib import Path

JOBS_DIR = Path(__file__).resolve().parents[1] / "jobs"
if str(JOBS_DIR) not in sys.path:
    sys.path.insert(0, str(JOBS_DIR))


def resolve_store_day_holiday(store_city: str, store_state: str, events: list) -> dict:
    """Pure-Python mirror of jobs/silver/store_calendar.py rules for unit testing."""
    applicable = [
        e for e in events
        if e["locale"] == "National"
        or (e["locale"] == "Regional" and e["locale_name"] == store_state)
        or (e["locale"] == "Local" and e["locale_name"] == store_city)
    ]
    effective_types = {"Holiday", "Transfer", "Additional", "Bridge"}
    eff = [e for e in applicable if e["type"] in effective_types and not e["transferred"]]
    return {
        "is_holiday": len(eff) > 0,
        "is_national_holiday": any(e["locale"] == "National" for e in eff),
        "is_regional_holiday": any(e["locale"] == "Regional" for e in eff),
        "is_local_holiday": any(e["locale"] == "Local" for e in eff),
        "is_transferred_day": any(e["transferred"] for e in applicable),
        "is_work_day": any(e["type"] == "Work Day" for e in applicable),
        "is_event": any(e["type"] == "Event" for e in applicable),
        "descriptions": sorted({e["description"] for e in applicable if e["description"]}),
    }


def is_payday(d: datetime.date) -> bool:
    last_dom = calendar.monthrange(d.year, d.month)[1]
    return d.day == 15 or d.day == last_dom


def compute_staff_needed(expected_visits: float, expected_units: float, cashier_prod: float = 33.0, floor_prod: float = 210.0) -> tuple:
    cashiers = max(1, math.ceil(expected_visits / cashier_prod))
    floor_staff = max(1, math.ceil(expected_units / floor_prod))
    return cashiers, floor_staff


def compute_shift_counts_ref(day_group: str, hour_needs: dict) -> list:
    """Mirrors jobs/staffing/shift_schedule.py compute_shift_counts."""
    m_cnt = max(hour_needs.get(h, 0) for h in (9, 10, 11))
    e_hours = (18, 19) if day_group == "Sun" else (18, 19, 20)
    e_cnt = max(hour_needs.get(h, 0) for h in e_hours)
    p_cnt = max(
        0,
        max(hour_needs.get(h, 0) for h in (12, 13, 14)) - m_cnt,
        max(hour_needs.get(h, 0) for h in (15, 16, 17)) - e_cnt,
    )
    e_end = 20 if day_group == "Sun" else 21
    return [
        ("M", 9, 15, 6, m_cnt),
        ("P", 12, 18, 6, p_cnt),
        ("E", 15, e_end, e_end - 15, e_cnt),
    ]


class TestStoreCalendarRules(unittest.TestCase):
    def test_transferred_holiday_and_transfer_day(self):
        new_year_orig = [{
            "type": "Holiday", "locale": "National", "locale_name": "Ecuador",
            "description": "Primer dia del ano", "transferred": True,
        }]
        new_year_moved = [{
            "type": "Transfer", "locale": "National", "locale_name": "Ecuador",
            "description": "Traslado Primer dia del ano", "transferred": False,
        }]
        r1 = resolve_store_day_holiday("Quito", "Pichincha", new_year_orig)
        r2 = resolve_store_day_holiday("Quito", "Pichincha", new_year_moved)
        self.assertFalse(r1["is_holiday"])
        self.assertTrue(r1["is_transferred_day"])
        self.assertTrue(r2["is_holiday"])
        self.assertTrue(r2["is_national_holiday"])

    def test_multi_event_day_scoping_no_duplication(self):
        events_2014_06_25 = [
            {"type": "Holiday", "locale": "Local", "locale_name": "Machala", "description": "Fundacion de Machala", "transferred": False},
            {"type": "Holiday", "locale": "Local", "locale_name": "Latacunga", "description": "Cantonizacion de Latacunga", "transferred": False},
            {"type": "Event", "locale": "National", "locale_name": "Ecuador", "description": "Mundial de futbol Brasil", "transferred": False},
        ]
        machala = resolve_store_day_holiday("Machala", "El Oro", events_2014_06_25)
        quito = resolve_store_day_holiday("Quito", "Pichincha", events_2014_06_25)
        self.assertTrue(machala["is_holiday"])
        self.assertTrue(machala["is_local_holiday"])
        self.assertTrue(machala["is_event"])
        self.assertEqual(len(machala["descriptions"]), 2)
        self.assertFalse(quito["is_holiday"])
        self.assertTrue(quito["is_event"])

    def test_payday_including_leap_year(self):
        self.assertTrue(is_payday(datetime.date(2016, 2, 15)))
        self.assertTrue(is_payday(datetime.date(2016, 2, 29)))
        self.assertFalse(is_payday(datetime.date(2016, 2, 28)))
        self.assertTrue(is_payday(datetime.date(2017, 2, 28)))
        self.assertTrue(is_payday(datetime.date(2016, 7, 31)))


class TestStaffingAndSchedulingRules(unittest.TestCase):
    def test_staff_needed_rounding_and_minimum_one(self):
        self.assertEqual(compute_staff_needed(0.0, 0.0), (1, 1))
        self.assertEqual(compute_staff_needed(138.81, 1193.71), (5, 6))
        self.assertEqual(compute_staff_needed(33.0, 210.0), (1, 1))
        self.assertEqual(compute_staff_needed(33.01, 210.01), (2, 2))

    def test_overlapping_shifts_cover_all_hours_sat_and_sun(self):
        sat_needs = {9: 2, 10: 2, 11: 3, 12: 4, 13: 5, 14: 5, 15: 4, 16: 4, 17: 5, 18: 5, 19: 4, 20: 2}
        shifts_sat = compute_shift_counts_ref("Sat", sat_needs)
        coverage = defaultdict(int)
        for _, s, e, _, cnt in shifts_sat:
            for h in range(s, e):
                coverage[h] += cnt
        for h, req in sat_needs.items():
            self.assertGreaterEqual(coverage[h], req, f"Sat hour {h} under-covered: {coverage[h]} < {req}")

        sun_needs = {9: 1, 10: 2, 11: 2, 12: 3, 13: 3, 14: 3, 15: 3, 16: 3, 17: 4, 18: 4, 19: 2}
        shifts_sun = compute_shift_counts_ref("Sun", sun_needs)
        sun_cov = defaultdict(int)
        for _, s, e, hrs, cnt in shifts_sun:
            if hrs > 0:
                for h in range(s, e):
                    sun_cov[h] += cnt
        for h, req in sun_needs.items():
            self.assertGreaterEqual(sun_cov[h], req, f"Sun hour {h} under-covered: {sun_cov[h]} < {req}")
        self.assertEqual(dict((code, e) for code, _, e, _, _ in shifts_sun)["E"], 20)

    def test_greedy_assignment_no_double_booking_no_overtime(self):
        pool = [{"id": f"E{i}", "max_h": 12} for i in range(4)]
        used = defaultdict(int)
        assigned = []
        for day in range(3):
            today = set()
            for code, hrs, cnt in [("M", 6, 1), ("E", 6, 1)]:
                for _ in range(cnt):
                    elig = [e for e in pool if e["id"] not in today and used[e["id"]] + hrs <= e["max_h"]]
                    if not elig:
                        continue
                    elig.sort(key=lambda e: (used[e["id"]], e["id"]))
                    pick = elig[0]
                    used[pick["id"]] += hrs
                    today.add(pick["id"])
                    assigned.append((day, code, pick["id"], hrs))
        self.assertEqual(len({(d, eid) for d, _, eid, _ in assigned}), len(assigned))
        for e in pool:
            self.assertLessEqual(used[e["id"]], e["max_h"])


if __name__ == "__main__":
    unittest.main()
