import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from common.spark_utils import get_spark

SCHEDULE_SCHEMA = StructType([
    StructField("store_nbr", IntegerType(), False),
    StructField("date", DateType(), False),
    StructField("shift_code", StringType(), False),
    StructField("shift_start_hour", IntegerType(), False),
    StructField("shift_end_hour", IntegerType(), False),
    StructField("shift_hours", IntegerType(), False),
    StructField("role", StringType(), False),
    StructField("employee_id", StringType(), False),
    StructField("estimated_labor_cost", DoubleType(), False),
])


def compute_shift_counts(day_group: str, hour_needs: dict) -> list:
    """Return [(shift_code, start_hr, end_hr, hours, count)] covering all hours."""
    m_cnt = max(hour_needs.get(h, 0) for h in (9, 10, 11))
    e_hours = (18, 19) if day_group == "Sun" else (18, 19, 20)
    e_cnt = max(hour_needs.get(h, 0) for h in e_hours)
    p_cnt = max(
        0,
        max(hour_needs.get(h, 0) for h in (12, 13, 14)) - m_cnt,
        max(hour_needs.get(h, 0) for h in (15, 16, 17)) - e_cnt,
    )
    e_end = 20 if day_group == "Sun" else 21
    e_len = e_end - 15
    return [
        ("M", 9, 15, 6, m_cnt),
        ("P", 12, 18, 6, p_cnt),
        ("E", 15, e_end, e_len, e_cnt),
    ]


def main() -> None:
    spark = get_spark("staffing-shift-schedule", databases=("silver", "gold"))

    # Strict PII separation: never read full_name, phone, or birth_date
    employees_rows = (
        spark.table("silver.employees")
        .filter(F.col("status") == "active")
        .select("employee_id", "store_nbr", "role", "max_hours_week", "hourly_wage")
        .orderBy("store_nbr", "role", "employee_id")
        .collect()
    )
    emp_pool = defaultdict(list)
    emp_max_hours = {}
    for r in employees_rows:
        emp_pool[(int(r["store_nbr"]), r["role"])].append({
            "employee_id": r["employee_id"],
            "max_hours_week": int(r["max_hours_week"]),
            "hourly_wage": float(r["hourly_wage"]),
        })
        emp_max_hours[r["employee_id"]] = int(r["max_hours_week"])

    need_rows = (
        spark.table("gold.staffing_need")
        .select("store_nbr", "date", "day_group", "hour", "cashiers_needed", "floor_staff_needed")
        .orderBy("store_nbr", "date", "hour")
        .collect()
    )

    needs_by_store_day = defaultdict(lambda: {"day_group": "", "cashier": {}, "floor_staff": {}})
    for r in need_rows:
        key = (int(r["store_nbr"]), r["date"])
        needs_by_store_day[key]["day_group"] = r["day_group"]
        needs_by_store_day[key]["cashier"][int(r["hour"])] = int(r["cashiers_needed"])
        needs_by_store_day[key]["floor_staff"][int(r["hour"])] = int(r["floor_staff_needed"])

    used_hours = defaultdict(int)
    scheduled_rows = []
    total_required_shifts = 0
    total_filled_shifts = 0
    unfilled_shifts = 0
    total_required_staff_hours = 0
    covered_staff_hours = 0

    for (store_nbr, date_val) in sorted(needs_by_store_day.keys()):
        info = needs_by_store_day[(store_nbr, date_val)]
        day_group = info["day_group"]

        for role in ("cashier", "floor_staff"):
            hour_needs = info[role]
            total_required_staff_hours += sum(hour_needs.values())
            shifts = compute_shift_counts(day_group, hour_needs)
            pool = emp_pool[(store_nbr, role)]
            assigned_today = set()
            actual_cov = defaultdict(int)

            for code, start_hr, end_hr, shift_hrs, count in shifts:
                total_required_shifts += count
                for _ in range(count):
                    eligible = [
                        e for e in pool
                        if e["employee_id"] not in assigned_today
                        and used_hours[e["employee_id"]] + shift_hrs <= e["max_hours_week"]
                    ]
                    if not eligible:
                        unfilled_shifts += 1
                        continue
                    # Fair greedy balance: pick employee with fewest hours used so far
                    eligible.sort(key=lambda e: (used_hours[e["employee_id"]], e["employee_id"]))
                    chosen = eligible[0]
                    emp_id = chosen["employee_id"]
                    used_hours[emp_id] += shift_hrs
                    assigned_today.add(emp_id)
                    total_filled_shifts += 1
                    for h in range(start_hr, end_hr):
                        actual_cov[h] += 1
                    scheduled_rows.append((
                        store_nbr,
                        date_val,
                        code,
                        start_hr,
                        end_hr,
                        shift_hrs,
                        role,
                        emp_id,
                        round(shift_hrs * chosen["hourly_wage"], 2),
                    ))

            for h, need_val in hour_needs.items():
                covered_staff_hours += min(need_val, actual_cov.get(h, 0))

    df = spark.createDataFrame(scheduled_rows, schema=SCHEDULE_SCHEMA).cache()

    # Strict validation: zero PII, zero double-bookings, zero overtime violations
    pii_cols = {"full_name", "phone", "birth_date", "gender"}
    assert pii_cols.isdisjoint(set(df.columns)), f"PII leak detected in gold.shift_schedule: {df.columns}"

    double_booked = (
        df.groupBy("employee_id", "date").count().filter(F.col("count") > 1).count()
    )
    assert double_booked == 0, f"Double-booked employee-days found: {double_booked}"

    emp_hours_df = df.groupBy("employee_id").agg(F.sum("shift_hours").alias("total_hours")).collect()
    overtime_violations = sum(
        1 for r in emp_hours_df if int(r["total_hours"]) > emp_max_hours[r["employee_id"]]
    )
    assert overtime_violations == 0, f"Overtime violations found: {overtime_violations}"

    total_cost = sum(r[8] for r in scheduled_rows)
    coverage_pct = (covered_staff_hours / total_required_staff_hours * 100.0) if total_required_staff_hours else 0.0

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("gold.shift_schedule")
    )

    print(
        f"[DONE] gold.shift_schedule written ({len(scheduled_rows)} shifts, "
        f"filled={total_filled_shifts}/{total_required_shifts}, unfilled={unfilled_shifts}, "
        f"coverage={coverage_pct:.2f}%, total_cost=${total_cost:,.2f}, "
        f"double_booked={double_booked}, overtime={overtime_violations})"
    )
    print("=== SAMPLE ROSTER: Store 5, Saturday (employee_id only, no PII) ===")
    sat_dates = sorted({r[1] for r in scheduled_rows if r[0] == 5 and r[1].weekday() == 5})
    if sat_dates:
        df.filter((F.col("store_nbr") == 5) & (F.col("date") == F.lit(sat_dates[0]))).orderBy(
            "role", "shift_code", "employee_id"
        ).show(30, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
