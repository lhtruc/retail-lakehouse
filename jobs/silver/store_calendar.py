import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import Window, functions as F
from common.spark_utils import (
    CALENDAR_END,
    CALENDAR_START,
    get_spark,
    verify_reconciliation,
    write_quarantine,
)


def main() -> None:
    spark = get_spark("silver-store-calendar")

    stores = spark.table("silver.stores").select("store_nbr", "city", "state").cache()
    stores_cnt = stores.count()
    assert stores_cnt > 0, "silver.stores is empty; run stores.py first."

    raw = spark.table("bronze.holidays_events").cache()
    bronze_cnt = raw.count()

    parsed = raw.select(
        F.to_date(F.trim(F.col("date")), "yyyy-MM-dd").alias("date"),
        F.trim(F.col("type")).alias("type"),
        F.trim(F.col("locale")).alias("locale"),
        F.trim(F.col("locale_name")).alias("locale_name"),
        F.trim(F.col("description")).alias("description"),
        F.lower(F.trim(F.col("transferred"))).alias("transferred_str"),
        F.col("ingested_at"),
        F.to_json(F.struct(*[F.col(c) for c in raw.columns])).alias("raw_record"),
    )

    reason_expr = (
        F.when(F.col("date").isNull(), F.lit("invalid_date"))
        .when(F.col("type").isNull() | (F.col("type") == ""), F.lit("missing_type"))
        .when(F.col("locale").isNull() | (F.col("locale") == ""), F.lit("missing_locale"))
        .when(
            F.col("locale_name").isNull() | (F.col("locale_name") == ""),
            F.lit("missing_locale_name"),
        )
        .when(
            ~F.col("transferred_str").isin("true", "false"),
            F.lit("invalid_transferred"),
        )
    )
    flagged = parsed.withColumn("reason", reason_expr).cache()

    bad_df = flagged.filter(F.col("reason").isNotNull())
    valid_df = flagged.filter(F.col("reason").isNull())
    quarantine_cnt = write_quarantine(spark, "holidays_events", bad_df)

    w_dedup = Window.partitionBy(
        "date", "type", "locale", "locale_name", "description", "transferred_str"
    ).orderBy(F.col("ingested_at").desc_nulls_last())
    valid_cnt = valid_df.count()
    clean_h = (
        valid_df.withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .select(
            "date",
            "type",
            "locale",
            "locale_name",
            "description",
            (F.col("transferred_str") == "true").alias("transferred"),
        )
        .cache()
    )
    clean_h_cnt = clean_h.count()
    dedup_cnt = valid_cnt - clean_h_cnt

    verify_reconciliation("holidays_events", bronze_cnt, clean_h_cnt, quarantine_cnt, dedup_cnt)

    date_spine = spark.sql(
        f"""
        SELECT explode(sequence(to_date('{CALENDAR_START}'), to_date('{CALENDAR_END}'), interval 1 day)) AS date
        """
    ).cache()
    days_cnt = date_spine.count()

    grid = stores.crossJoin(date_spine)
    joined = grid.alias("g").join(
        clean_h.alias("h"),
        (F.col("g.date") == F.col("h.date"))
        & (
            (F.col("h.locale") == "National")
            | ((F.col("h.locale") == "Regional") & (F.col("g.state") == F.col("h.locale_name")))
            | ((F.col("h.locale") == "Local") & (F.col("g.city") == F.col("h.locale_name")))
        ),
        how="left",
    )

    effective_holiday = (
        F.col("h.type").isin("Holiday", "Transfer", "Additional", "Bridge")
        & (~F.col("h.transferred"))
    )

    calendar = (
        joined.groupBy(F.col("g.store_nbr").alias("store_nbr"), F.col("g.date").alias("date"))
        .agg(
            (F.max(F.when(effective_holiday, F.lit(1)).otherwise(F.lit(0))) == 1).alias("is_holiday"),
            (
                F.max(
                    F.when(effective_holiday & (F.col("h.locale") == "National"), F.lit(1)).otherwise(
                        F.lit(0)
                    )
                )
                == 1
            ).alias("is_national_holiday"),
            (
                F.max(
                    F.when(effective_holiday & (F.col("h.locale") == "Regional"), F.lit(1)).otherwise(
                        F.lit(0)
                    )
                )
                == 1
            ).alias("is_regional_holiday"),
            (
                F.max(
                    F.when(effective_holiday & (F.col("h.locale") == "Local"), F.lit(1)).otherwise(
                        F.lit(0)
                    )
                )
                == 1
            ).alias("is_local_holiday"),
            (F.max(F.when(F.col("h.transferred") == True, F.lit(1)).otherwise(F.lit(0))) == 1).alias(
                "is_transferred_day"
            ),
            (F.max(F.when(F.col("h.type") == "Work Day", F.lit(1)).otherwise(F.lit(0))) == 1).alias(
                "is_work_day"
            ),
            (F.max(F.when(F.col("h.type") == "Event", F.lit(1)).otherwise(F.lit(0))) == 1).alias(
                "is_event"
            ),
            F.collect_set(
                F.when(
                    F.col("h.description").isNotNull() & (F.col("h.description") != ""),
                    F.col("h.description"),
                )
            ).alias("_descs"),
        )
        .withColumn(
            "holiday_description",
            F.when(F.size(F.col("_descs")) > 0, F.concat_ws("; ", F.array_sort(F.col("_descs")))),
        )
        .drop("_descs")
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .withColumn("day_of_month", F.dayofmonth("date"))
        .withColumn("day_of_week", ((F.dayofweek("date") + 5) % 7) + 1)
        .withColumn("is_weekend", F.col("day_of_week") >= 6)
        .withColumn(
            "is_payday",
            (F.col("day_of_month") == 15) | (F.col("date") == F.last_day("date")),
        )
        .orderBy("store_nbr", "date")
        .cache()
    )

    final_cnt = calendar.count()
    distinct_cnt = calendar.select("store_nbr", "date").distinct().count()
    expected_cnt = stores_cnt * days_cnt
    assert final_cnt == expected_cnt, f"Expected {expected_cnt} rows, got {final_cnt}"
    assert distinct_cnt == final_cnt, f"Duplicate (store_nbr, date): {distinct_cnt} != {final_cnt}"

    (
        calendar.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("silver.store_calendar")
    )
    print(f"[DONE] silver.store_calendar written ({final_cnt} rows = {stores_cnt} stores x {days_cnt} days)")
    spark.stop()


if __name__ == "__main__":
    main()
