import datetime
import random
import sys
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

SEED = 42

FIRST_NAMES_M = [
    "Carlos", "Luis", "Jorge", "Diego", "Andres", "Mateo", "Daniel", "Juan",
    "Jose", "Miguel", "David", "Fernando", "Ricardo", "Gabriel", "Santiago", "Alejandro",
]
FIRST_NAMES_F = [
    "Maria", "Ana", "Camila", "Sofia", "Valentina", "Daniela", "Gabriela", "Lucia",
    "Paula", "Andrea", "Fernanda", "Carolina", "Natalia", "Isabela", "Valeria", "Elena",
]
LAST_NAMES = [
    "Garcia", "Rodriguez", "Martinez", "Lopez", "Gonzalez", "Perez", "Sanchez", "Ramirez",
    "Torres", "Flores", "Rivera", "Gomez", "Diaz", "Reyes", "Morales", "Cruz",
    "Ortiz", "Vargas", "Castillo", "Mendoza", "Chavez", "Ruiz", "Alvarez", "Romero",
]

EMPLOYEE_SCHEMA = StructType([
    StructField("employee_id", StringType(), False),
    StructField("store_nbr", IntegerType(), False),
    StructField("full_name", StringType(), False),
    StructField("gender", StringType(), False),
    StructField("birth_date", DateType(), False),
    StructField("phone", StringType(), False),
    StructField("role", StringType(), False),
    StructField("productivity", DoubleType(), False),
    StructField("hourly_wage", DoubleType(), False),
    StructField("max_hours_week", IntegerType(), False),
    StructField("hire_date", DateType(), False),
    StructField("status", StringType(), False),
])


def generate_employees(store_stats) -> list:
    rng = random.Random(SEED)
    rows = []
    emp_seq = 1
    birth_start = datetime.date(1975, 1, 1)
    birth_span = (datetime.date(1998, 12, 31) - birth_start).days
    hire_start = datetime.date(2012, 1, 1)
    hire_span = (datetime.date(2016, 7, 1) - hire_start).days

    for row in store_stats:
        store_nbr = int(row["store_nbr"])
        avg_tx = float(row["avg_tx"])

        n_cashiers = max(6, min(30, round(avg_tx / 180.0)))
        n_floor = max(4, round(n_cashiers * 0.7))

        role_plan = [("cashier", n_cashiers), ("floor_staff", n_floor)]
        for role, count in role_plan:
            for _ in range(count):
                emp_id = f"E{emp_seq:04d}"
                emp_seq += 1

                gender = "F" if rng.random() < 0.55 else "M"
                first = rng.choice(FIRST_NAMES_F if gender == "F" else FIRST_NAMES_M)
                last = f"{rng.choice(LAST_NAMES)} {rng.choice(LAST_NAMES)}"
                full_name = f"{first} {last}"

                birth_date = birth_start + datetime.timedelta(days=rng.randint(0, birth_span))
                hire_date = hire_start + datetime.timedelta(days=rng.randint(0, hire_span))
                phone = f"+593-9{rng.randint(10000000, 99999999)}"

                if role == "cashier":
                    productivity = round(rng.uniform(30.0, 35.0), 1)  # customers/hour (Antczak & Weron 2019)
                    hourly_wage = round(rng.uniform(3.5, 4.5), 2)
                else:
                    productivity = round(rng.uniform(180.0, 240.0), 1)  # units/hour (configurable assumption)
                    hourly_wage = round(rng.uniform(3.8, 5.0), 2)

                max_hours_week = 40 if rng.random() < 0.75 else 24
                status = "active" if rng.random() < 0.95 else "inactive"

                rows.append((
                    emp_id,
                    store_nbr,
                    full_name,
                    gender,
                    birth_date,
                    phone,
                    role,
                    productivity,
                    hourly_wage,
                    max_hours_week,
                    hire_date,
                    status,
                ))
    return rows


def main() -> None:
    spark = get_spark("staffing-employees")

    stores = spark.table("silver.stores").select("store_nbr")
    tx_avg = spark.table("silver.transactions").groupBy("store_nbr").agg(
        F.avg("transactions").alias("avg_tx")
    )
    store_stats = (
        stores.join(tx_avg, on="store_nbr", how="left")
        .fillna({"avg_tx": 1000.0})
        .orderBy("store_nbr")
        .collect()
    )

    rows = generate_employees(store_stats)
    df = spark.createDataFrame(rows, schema=EMPLOYEE_SCHEMA).cache()

    total_cnt = df.count()
    distinct_ids = df.select("employee_id").distinct().count()
    distinct_stores = df.select("store_nbr").distinct().count()
    assert total_cnt == distinct_ids, f"Duplicate employee_id found: {distinct_ids} != {total_cnt}"
    assert distinct_stores == len(store_stats), f"Store coverage mismatch: {distinct_stores} != {len(store_stats)}"

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("silver.employees")
    )
    print(
        f"[DONE] silver.employees written ({total_cnt} employees across "
        f"{distinct_stores} stores, seed={SEED})"
    )
    spark.stop()


if __name__ == "__main__":
    main()
