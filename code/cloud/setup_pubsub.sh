#!/usr/bin/env bash
# One-time Pub/Sub setup for the live path: a topic the EDGAR poller publishes to and a
# pull subscription the alert consumer reads from. Pub/Sub's first 10 GiB a month are
# free; a day of 8-Ks is well under 1 MB, so this costs nothing in practice.
set -euo pipefail
PROJECT="${PROJECT:-filing-shock-radar}"
TOPIC="${TOPIC:-filings-8k}"
SUB="${SUB:-filings-8k-alerts}"

gcloud config set project "$PROJECT" >/dev/null
gcloud services enable pubsub.googleapis.com
gcloud pubsub topics describe "$TOPIC" >/dev/null 2>&1 || gcloud pubsub topics create "$TOPIC"
gcloud pubsub subscriptions describe "$SUB" >/dev/null 2>&1 || \
  gcloud pubsub subscriptions create "$SUB" --topic="$TOPIC" \
    --ack-deadline=60 --message-retention-duration=1d --expiration-period=never
gcloud pubsub topics list --format="value(name)"
gcloud pubsub subscriptions list --format="table(name,topic,ackDeadlineSeconds)"
echo "Python clients also need: gcloud auth application-default login (once)."
