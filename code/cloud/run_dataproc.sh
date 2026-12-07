#!/usr/bin/env bash
# Run the EDGAR daily-archive Spark job on Dataproc, then tear the cluster down.
#   SEC_USER_AGENT="Name email" bash code/cloud/run_dataproc.sh 2025-01-01 2025-12-31
#
# Cluster: 1 master + 3 workers, e2-standard-4 (16 vCPUs), Spark 3.5 / Python 3.11.
# Network: Dataproc 2.2 gives VMs internal IPs only by default, which cannot reach
# sec.gov; --public-ip-address gives each VM an external IP (cheaper than Cloud NAT here).
# Cost guards: a trap deletes the cluster when this script exits, success or failure;
# --max-idle deletes it after 30 idle minutes if the script is killed, and --max-age
# (default 8h) deletes it no matter what, so a stuck job cannot run up costs. ~$0.7/cluster-hour.
# Concurrency: spark.task.cpus=2 gives 6 parallel days, i.e. at most 6 open downloads
# from sec.gov at a time, well inside the SEC's fair-access limit.
set -euo pipefail

START="${1:?start date YYYY-MM-DD}"
END="${2:?end date YYYY-MM-DD}"
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-gs://filing-shock-radar-yw}"
CLUSTER="${CLUSTER:-fsr-spark}"
: "${SEC_USER_AGENT:?export SEC_USER_AGENT=\"Your Name your@email\"}"

HERE="$(cd "$(dirname "$0")/.." && pwd)"

cleanup() {  # delete the cluster on any exit, success or failure, unless asked to keep it
  if [[ "${KEEP_CLUSTER:-0}" != "1" ]]; then
    gcloud dataproc clusters delete "$CLUSTER" --region="$REGION" --quiet || true
  fi
}
trap cleanup EXIT

if ! gcloud dataproc clusters describe "$CLUSTER" --region="$REGION" >/dev/null 2>&1; then
  gcloud dataproc clusters create "$CLUSTER" --region="$REGION" \
    --image-version=2.2-debian12 \
    --master-machine-type=e2-standard-4 --master-boot-disk-size=50GB \
    --num-workers=3 --worker-machine-type=e2-standard-4 --worker-boot-disk-size=50GB \
    --public-ip-address \
    --max-idle=30m --max-age="${MAX_AGE:-8h}" \
    --properties="spark:spark.task.cpus=2,spark:spark.sql.session.timeZone=UTC"
fi

time gcloud dataproc jobs submit pyspark "$HERE/spark/edgar_daily_8k.py" \
  --cluster="$CLUSTER" --region="$REGION" \
  --py-files="$HERE/transform/edgar_parse.py" \
  -- --start "$START" --end "$END" --source sec --out "$BUCKET/silver" --user-agent "$SEC_USER_AGENT"

echo "Output: $BUCKET/silver/filings_8k and $BUCKET/silver/archive_stats"
