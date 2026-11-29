#!/usr/bin/env bash
# One-time GCP setup for Filing Shock Radar. Safe to rerun.
#   bash code/cloud/setup_gcp.sh
# Cost guards (see CLAUDE.md): one project for everything, a $50/month budget alert on the
# billing account (set in the console), raw archives are streamed, never stored in GCS.
set -euo pipefail

PROJECT="${PROJECT:-filing-shock-radar}"
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-gs://filing-shock-radar-yw}"

gcloud config set project "$PROJECT"
gcloud config set dataproc/region "$REGION"
gcloud services enable dataproc.googleapis.com compute.googleapis.com storage.googleapis.com

if ! gcloud storage buckets describe "$BUCKET" >/dev/null 2>&1; then
  gcloud storage buckets create "$BUCKET" --location="$REGION" --uniform-bucket-level-access
fi

# Dataproc VMs run as the Compute Engine default service account; it needs the Dataproc worker role.
NUMBER=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
gcloud projects add-iam-policy-binding "$PROJECT" \
  --member="serviceAccount:${NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/dataproc.worker" --condition=None >/dev/null

echo "Ready: project $PROJECT, region $REGION, bucket $BUCKET"
