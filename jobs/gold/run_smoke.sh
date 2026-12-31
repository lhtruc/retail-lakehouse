#!/usr/bin/env bash
# Load the initial batch and run one historical Gold month, inside master.
set -euo pipefail
month="${1:-2016-07}"
resume="${2:-}"
if [[ ! "$month" =~ ^[0-9]{4}-(0[1-9]|1[0-2])$ || "$month" < "2013-01" || "$month" > "2016-07" ]]; then
    echo "Choose a historical batch month between 2013-01 and 2016-07." >&2
    exit 1
fi
if [[ "$resume" == "--resume-sales" ]]; then
    echo "[Resume] Checking that no existing Spark application is still active"
    curl --fail --silent --show-error --max-time 15 http://master:8080/json/ |
        python3 -c 'import json,sys; s=json.load(sys.stdin); a=s.get("activeapps", []); print("Active apps:", [x.get("name") for x in a]); sys.exit(1 if a or s.get("status") != "ALIVE" or s.get("aliveworkers", 0) < 2 else 0)'
    echo "[Ready] Waiting for HDFS safe mode to clear"
    timeout 180s hdfs dfsadmin -safemode wait
    # Fewer executors and smaller heaps leave RAM for HDFS, Hive, Trino and WSL.
    opts=(--driver-memory 768m --executor-memory 768m --conf spark.cores.max=2 --conf spark.sql.shuffle.partitions=96)
    echo "[Resume] Silver sales only; preserving Bronze and existing Silver tables"
    spark-submit "${opts[@]}" /opt/jobs/silver/sales.py --month "$month"
    echo "[Resume] Gold"
    for job in visits_daily sales_daily promo_effect; do
        spark-submit "${opts[@]}" "/opt/jobs/gold/$job.py" --month "$month"
    done
    echo "Completed resumed Silver sales -> Gold for $month."
    exit 0
elif [[ -n "$resume" ]]; then
    echo "Unknown option: $resume" >&2
    exit 1
fi
cd /opt/raw-data
for file in stores.csv items.csv holidays_events.csv oil.csv transactions.csv sales.csv hourly_weights.csv; do
    [[ -s "$file" ]] || { echo "Missing or empty: $file" >&2; exit 1; }
done
[[ "$(head -n 1 sales.csv)" == id,date,store_nbr,item_nbr,unit_sales,onpromotion* ]] ||
    { echo "Unexpected sales.csv header" >&2; exit 1; }
[[ "$(head -n 1 transactions.csv)" == date,store_nbr,transactions* ]] ||
    { echo "Unexpected transactions.csv header" >&2; exit 1; }

echo "[Ready] Waiting for HDFS NameNode to leave safe mode (up to 3 minutes)"
if ! timeout 180s hdfs dfsadmin -safemode wait; then
    echo "HDFS is not ready for writes; check NameNode and DataNodes. No Bronze load started." >&2
    exit 1
fi

echo "[1/4] Bronze: full historical transactions + dimension tables"
hdfs dfs -mkdir -p /landing/favorita
hdfs dfs -put -f stores.csv items.csv holidays_events.csv oil.csv hourly_weights.csv /landing/favorita/
awk -F, 'NR==1 || $1 < "2016-08-01"' transactions.csv |
    hdfs dfs -put -f - /landing/favorita/transactions.csv
spark-submit /opt/jobs/bronze/batch.py stores items holidays_events oil transactions

echo "[2/4] Bronze: one month of sales for smoke test"
if hdfs dfs -test -e /warehouse/bronze.db/sales; then
    echo "bronze.sales already exists; keep it unchanged. Requested month must be present."
else
    landing=/landing/favorita/sales.csv
    marker=/landing/favorita/sales_smoke_month.txt
    if hdfs dfs -test -e "$landing"; then
        if ! hdfs dfs -test -e "$marker" || [[ "$(hdfs dfs -cat "$marker")" != "$month" ]]; then
            echo "Existing landing sales.csv not identified as this smoke month; not overwriting." >&2
            exit 1
        fi
    else
        awk -F, -v month="$month" 'NR==1 || substr($2,1,7)==month' sales.csv |
            hdfs dfs -put - "$landing"
        printf '%s\n' "$month" | hdfs dfs -put -f - "$marker"
    fi
    spark-submit /opt/jobs/bronze/batch.py sales
fi

echo "[3/4] Silver"
for job in stores items oil store_calendar; do
    spark-submit "/opt/jobs/silver/$job.py"
done
spark-submit /opt/jobs/silver/transactions.py
spark-submit /opt/jobs/silver/sales.py --month "$month"

echo "[4/4] Gold"
for job in visits_daily sales_daily promo_effect; do
    spark-submit "/opt/jobs/gold/$job.py" --month "$month"
done
echo "Completed Bronze -> Silver -> Gold for $month. Check Trino results next."
