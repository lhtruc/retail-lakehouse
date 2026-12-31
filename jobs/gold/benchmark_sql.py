"""Paired Spark SQL and Trino benchmark; safe Delta visibility demo."""
import argparse
import csv
import datetime
import json
import math
import re
import statistics
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F
from common.spark_utils import get_spark

TRINO = "http://trino:8080"
DEMO_TABLE = "test.gold_visibility_demo"


def trino_query(sql):
    headers = {"X-Trino-User": "admin", "Content-Type": "text/plain"}
    request = Request(TRINO + "/v1/statement", data=sql.encode(), headers=headers, method="POST")
    rows = []
    deadline = time.monotonic() + 240
    while True:
        with urlopen(request, timeout=45) as response:
            result = json.load(response)
        if result.get("error"):
            raise RuntimeError(result["error"]["message"])
        rows.extend(result.get("data", []))
        url = result.get("nextUri")
        if not url:
            if result.get("stats", {}).get("state") != "FINISHED":
                raise RuntimeError(f"Trino incomplete: {result.get('stats')}")
            return rows
        uri = urlsplit(url)
        if uri.hostname != "trino" or uri.port != 8080 or uri.scheme != "http":
            raise RuntimeError("Unexpected Trino continuation URL")
        if time.monotonic() > deadline:
            raise TimeoutError("Trino query timed out")
        request = Request(url, headers=headers, method="GET")


def equivalent(left, right):
    if len(left) != len(right):
        return False
    for lrow, rrow in zip(left, right):
        if len(lrow) != len(rrow):
            return False
        for lval, rval in zip(lrow, rrow):
            if isinstance(lval, int) and isinstance(rval, int):
                if lval != rval:
                    return False
            elif isinstance(lval, (int, float)) and isinstance(rval, (int, float)):
                if not math.isclose(lval, rval, rel_tol=1e-9, abs_tol=1e-5):
                    return False
            elif lval != rval:
                return False
    return True


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def write_csv(path, rows):
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def versions(spark, queries):
    return {
        q["table"]: int(spark.sql(f"DESCRIBE HISTORY {q['table']} LIMIT 1").first()["version"])
        for q in queries
    }


def demo_visibility(spark, month, out):
    # This is a new isolated test table. No Gold/dashboard source is changed.
    run_id = uuid.uuid4().hex
    rows = (
        spark.table("gold.visits_daily").filter(
            (F.col("month") == month) & (F.col("store_nbr") == 5) & F.col("visits").isNotNull()
        )
        .select("date", "store_nbr", "visits").orderBy("date").limit(2).collect()
    )
    if len(rows) != 2:
        raise RuntimeError("Visibility demo needs two observed days for store 5.")
    spark.sql("CREATE DATABASE IF NOT EXISTS test")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {DEMO_TABLE}
        (run_id STRING, date DATE, store_nbr INT, visits BIGINT) USING DELTA""")
    demo = {"table": DEMO_TABLE, "run_id": run_id, "month": month,
            "source_table": "gold.visits_daily", "phases": [], "status": "running"}
    dump(out / "visibility_demo.json", demo)
    for i in range(2):
        source = rows[i]
        record = [(run_id, source["date"], source["store_nbr"], source["visits"])]
        frame = spark.createDataFrame(record, "run_id string, date date, store_nbr int, visits long")
        start = time.perf_counter()
        frame.write.format("delta").mode("append").saveAsTable(DEMO_TABLE)
        committed = time.perf_counter()
        expected_count = i + 1
        expected_sum = sum(row["visits"] for row in rows[:expected_count])
        phase = {"phase": i + 1, "appended_date": str(source["date"]), "appended_visits": source["visits"],
                 "spark_write_seconds": committed - start, "expected_count": expected_count,
                 "expected_visits": expected_sum, "attempts": []}
        sql = f"SELECT COUNT(*), SUM(visits) FROM delta.{DEMO_TABLE} WHERE run_id='{run_id}'"
        for attempt in range(1, 11):
            began = time.perf_counter()
            try:
                actual = trino_query(sql)[0]
                ok = (actual == [expected_count, expected_sum])
                observation = {"attempt": attempt, "start_after_commit_ms": 1000*(began-committed),
                               "response_after_commit_ms": 1000*(time.perf_counter()-committed),
                               "count": actual[0], "visits": actual[1], "correct": ok}
            except Exception as error:
                ok = False
                observation = {"attempt": attempt, "start_after_commit_ms": 1000*(began-committed),
                               "response_after_commit_ms": 1000*(time.perf_counter()-committed),
                               "error": str(error), "correct": False}
            phase["attempts"].append(observation)
            if ok:
                break
            if time.perf_counter()-committed > 30:
                break
            time.sleep(1)
        phase["first_read_correct"] = phase["attempts"][0]["correct"]
        phase["observed_correct"] = phase["attempts"][-1]["correct"]
        demo["phases"].append(phase)
        dump(out / "visibility_demo.json", demo)
        print(f"[VISIBILITY] phase={i+1}, expected={expected_count}, first_read_correct={phase['first_read_correct']}, last={phase['attempts'][-1]}")
        if not phase["observed_correct"]:
            demo["status"] = "failed"
            dump(out / "visibility_demo.json", demo)
            raise RuntimeError("Trino did not observe the expected Delta update.")
    demo["status"] = "passed"
    demo["immediate_first_reads"] = all(p["first_read_correct"] for p in demo["phases"])
    dump(out / "visibility_demo.json", demo)
    return demo


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="2016-07")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", required=True)
    parser.add_argument("--benchmark-only", action="store_true", help="Skip the separate Delta visibility write/read demonstration")
    args = parser.parse_args()
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.month) or args.runs < 3:
        parser.error("Supply YYYY-MM and at least three measured runs")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=False)
    queries = json.loads(Path(__file__).with_name("benchmark_queries.json").read_text(encoding="utf-8-sig"))
    status = {"state": "running", "month": args.month, "started_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat()}
    dump(out / "status.json", status)
    start = time.perf_counter()
    spark = get_spark("gold-trino-spark-benchmark", databases=())
    startup = time.perf_counter()-start
    try:
        before = versions(spark, queries)
        for q in queries:
            if not spark.table(q["table"]).filter(F.col("month")==args.month).limit(1).count():
                raise RuntimeError(f"No data in {q['table']} for {args.month}")
        metadata = {"month": args.month, "measured_repetitions": args.runs,
                    "spark_startup_seconds_excluded": startup, "spark_version": spark.version,
                    "spark_cores_max": spark.sparkContext.getConf().get("spark.cores.max", "unset"),
                    "spark_executor_memory": spark.sparkContext.getConf().get("spark.executor.memory", "unset"),
                    "spark_shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                    "trino": TRINO, "trino_memory_limit": "2g (compose configuration)",
                    "timing": "Full fetch to the same Python Spark driver; first observed run plus alternating engine order for measured runs; no artificial cache flush.",
                    "delta_versions_before": before}
        dump(out / "metadata.json", metadata)
        timings, summaries = [], []
        for q in queries:
            ref = None
            for run in range(args.runs+1):
                engines = ("spark", "trino") if run % 2 == 0 else ("trino", "spark")
                for engine in engines:
                    sql = q["sql"].format(prefix="" if engine == "spark" else "delta.", month=args.month)
                    t0 = time.perf_counter()
                    result = [list(row) for row in spark.sql(sql).collect()] if engine == "spark" else trino_query(sql)
                    elapsed = time.perf_counter()-t0
                    if ref is None:
                        ref = result
                    same = equivalent(ref, result)
                    timings.append({"query_id": q["id"], "engine": engine, "phase": "first_observed" if run == 0 else "measured",
                                    "run": run, "seconds": round(elapsed, 6), "rows": len(result), "equal_results": same})
                    write_csv(out / "timings.csv", timings)
                    print(f"[BENCH] {q['id']} {engine} run={run} seconds={elapsed:.3f} rows={len(result)} match={same}")
                    if not same:
                        raise AssertionError(f"Query {q['id']} mismatch on {engine}, run {run}")
            measured = {e:[r["seconds"] for r in timings if r["query_id"] == q["id"] and r["phase"] == "measured" and r["engine"] == e] for e in ("spark","trino")}
            s, t = (statistics.median(measured[e]) for e in ("spark","trino"))
            summaries.append({"query_id": q["id"], "query": q["name"], "rows": len(ref), "spark_median_seconds": round(s,6),
                              "trino_median_seconds": round(t,6), "spark_over_trino": round(s/t,4), "results_match": True})
            write_csv(out / "summary.csv", summaries)
        after = versions(spark, queries)
        metadata["delta_versions_after"] = after
        dump(out / "metadata.json", metadata)
        if after != before:
            raise RuntimeError("A benchmark source table changed during measurement; do not compare these timings.")
        report = ["# Paired Trino / Spark SQL benchmark", "", f"Month: {args.month}; {args.runs} measured runs per engine, first observed run excluded from median.",
            "Full result retrieval timed in same Spark driver. No application startup included, no forced cache flush. Spark and Trino resource allocations differ.", "",
            "| Query | Rows | Spark median (s) | Trino median (s) | Spark/Trino | Results match |","|---|---:|---:|---:|---:|---|"]
        for row in summaries:
            report.append(f"| {row['query_id']} {row['query']} | {row['rows']} | {row['spark_median_seconds']:.4f} | {row['trino_median_seconds']:.4f} | {row['spark_over_trino']:.2f}x | yes |")
        if args.benchmark_only:
            report.extend(["", "Delta visibility demonstration skipped (--benchmark-only)."])
        else:
            demo = demo_visibility(spark,args.month,out)
            report.extend(["", "## Delta visibility demo", "", f"Isolated table: {demo['table']}; unique run ID: {demo['run_id']}. Existing Gold data unchanged.",
                           f"Both first reads correct: {demo['immediate_first_reads']}. Exact timings and observations: visibility_demo.json."])
            for phase in demo["phases"]:
                first,last=phase["attempts"][0],phase["attempts"][-1]
                report.append(f"- Phase {phase['phase']}: expected rows {phase['expected_count']}, expected visits {phase['expected_visits']}; first read correct {phase['first_read_correct']}; first query began {first['start_after_commit_ms']:.2f} ms after commit; correct result after {last['response_after_commit_ms']:.2f} ms.")
        (out/"report.md").write_text("\n".join(report)+"\n",encoding="utf-8")
        status["state"]="passed"
        print(f"[DONE] Results: {out}")
    except Exception as error:
        status["state"]="failed"
        status["error"]=str(error)
        raise
    finally:
        status["ended_at_utc"]=datetime.datetime.now(datetime.timezone.utc).isoformat()
        dump(out/"status.json",status)
        spark.stop()


if __name__ == "__main__":
    main()
