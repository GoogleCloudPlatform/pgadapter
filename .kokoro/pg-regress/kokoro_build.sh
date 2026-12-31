#!/bin/bash

set -x
# Fail on any error.
set -e

export PYTHONUNBUFFERED=1

if [[ "$SPANNER_ENV" == "internal-emulator" ]]; then
  export PGOPTIONS="-c statement_timeout=60000"
else
  # Cloud Spanner DDL LROs can exceed 60s; timing out client-side leaves the
  # LRO running in Spanner's serial DDL queue and causes cascading timeouts.
  export PGOPTIONS="-c statement_timeout=600000"
fi

sudo apt update && sudo apt install uuid-runtime

timestamp=$(date +%s)
GCP_PROJECT_ID="span-cloud-testing"
INSTANCE_ID="pgregress-testing"
DATABASE_ID="pg_regress_${timestamp}"

GOOGLE_CLOUD_ENDPOINT="staging-wrenchworks.sandbox.googleapis.com"

echo "SPANNER_ENV: ${SPANNER_ENV}"
echo "DATABASE_ID: ${DATABASE_ID}"

gcloud config set project $GCP_PROJECT_ID
export GOOGLE_CLOUD_PROJECT=$GCP_PROJECT_ID

if [[ "$SPANNER_ENV" == "cloud-devel" ]]; then
  BQ_TABLE="spanner_pg_regress_results.cloud_devel_results"
  TARGET_ENV="cloud_devel"
  GCS_BUCKET_PATH="gs://pgadapter-pg-regress/cloud-devel-results"

  # Use the cloud-devel endpoint
  gcloud config set api_endpoint_overrides/spanner "https://${GOOGLE_CLOUD_ENDPOINT}/"
elif [[ "$SPANNER_ENV" == "internal-emulator" ]]; then
  BQ_TABLE="spanner_pg_regress_results.internal_emulator_results"
  TARGET_ENV="internal_emulator"
  GCS_BUCKET_PATH="gs://pgadapter-pg-regress/internal-emulator-results"
  GCP_PROJECT_ID="your-project-id"
  INSTANCE_ID="test-instance"
  DATABASE_ID="test-database"
  export GOOGLE_CLOUD_PROJECT=$GCP_PROJECT_ID

  # Run the emulator
  ls -l ${KOKORO_BLAZE_DIR}/internal_emulator/blaze-bin/third_party/cloud_spanner_emulator/binaries/
  ls -lR "${KOKORO_BLAZE_DIR}/internal_emulator/blaze-bin/third_party/cloud_spanner_emulator/binaries/gateway_main.runfiles"
  ${KOKORO_BLAZE_DIR}/internal_emulator/blaze-bin/third_party/cloud_spanner_emulator/binaries/gateway_main --disable_switch_user_and_group 2>&1 &

  # Config gcloud to emulator
  gcloud config configurations create emulator
  gcloud config set auth/disable_credentials true
  gcloud config set project $GCP_PROJECT_ID
  gcloud config set api_endpoint_overrides/spanner http://localhost:9020/

  gcloud spanner instances create $INSTANCE_ID \
    --config=emulator-config --description="Test Instance" --nodes=1
else
  BQ_TABLE="spanner_pg_regress_results.cloud_prod_results"
  TARGET_ENV="cloud_prod"
  GCS_BUCKET_PATH="gs://pgadapter-pg-regress/cloud-prod-results"
fi

# Clean up stale DBs.
if [[ "$SPANNER_ENV" != "internal-emulator" ]]; then
  cutoff_iso=$(date -u -d '48 hours ago' +%Y-%m-%dT%H:%M:%SZ)
  stale_dbs=$(gcloud spanner databases list \
    --instance="$INSTANCE_ID" \
    --filter="name:/databases/pg_regress_ AND createTime<\"${cutoff_iso}\"" \
    --format="value(name.basename())" || true)

  for db in $stale_dbs; do
    echo "Deleting stale database: $db"
    gcloud spanner databases delete "$db" --instance="$INSTANCE_ID" --quiet || true
  done
fi

# Display commands being run.
# WARNING: please only enable 'set -x' if necessary for debugging, and be very
#  careful if you handle credentials (e.g. from Keystore) with 'set -x':
#  statements like "export VAR=$(cat /tmp/keystore/credentials)" will result in
#  the credentials being printed in build logs.
#  Additionally, recursive invocation with credentials as command-line
#  parameters, will print the full command, with credentials, in the build logs.
set -x

# Code under repo is checked out to ${KOKORO_ARTIFACTS_DIR}/github.
# The final directory name in this path is determined by the scm name specified
# in the job configuration.
cd "${KOKORO_ARTIFACTS_DIR}/github/"

# Start pgadapter in a background process
#wget https://storage.googleapis.com/pgadapter-jar-releases/pgadapter.tar.gz \
#  && tar -xzvf pgadapter.tar.gz

# Build pgadapter from source
cd pgadapter/
mvn package -P assembly
cd target/pgadapter

if [[ "$SPANNER_ENV" == "cloud-devel" ]]; then
  java -jar pgadapter.jar -p $GCP_PROJECT_ID -i $INSTANCE_ID -d $DATABASE_ID -e "${GOOGLE_CLOUD_ENDPOINT}" &
elif [[ "$SPANNER_ENV" == "internal-emulator" ]]; then
  java -jar pgadapter.jar -p $GCP_PROJECT_ID -i $INSTANCE_ID -d $DATABASE_ID -r autoConfigEmulator=true &
else
  java -jar pgadapter.jar -p $GCP_PROJECT_ID -i $INSTANCE_ID -d $DATABASE_ID &
fi

cd "${KOKORO_ARTIFACTS_DIR}/github/"

# Install python deps
#sudo apt install software-properties-common
#sudo add-apt-repository ppa:deadsnakes/ppa
#sudo apt update
#sudo apt install python3.12 -y
python --version
pip install google-cloud-bigquery --no-cache-dir

# Surgical update: Ignore external repos (Yarn/NodeSource) to avoid GPG errors.
ls /etc/apt/sources.list.d/
rm /etc/apt/sources.list.d/nodesource.list

# Install psql
sudo sh -c 'echo "deb http://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" > /etc/apt/sources.list.d/pgdg.list'
wget --quiet -O - https://www.postgresql.org/media/keys/ACCC4CF8.asc | sudo apt-key add -
sudo apt-get update
sudo apt-get install --yes --no-install-recommends postgresql-client-17 jq

psql --version

# Get postgresql source code
git clone https://github.com/postgres/postgres.git

cp pgadapter/benchmarks/pg_regress/*.patch postgres/src/test/regress/
cp pgadapter/benchmarks/pg_regress/*.py postgres/src/test/regress/

cd postgres/src/test/regress/

git checkout REL_16_0

git apply expected.patch
git apply sql.patch
git apply code.patch

# Temporarily enable timing
#(echo '\timing on' | cat - sql/alter_table.sql) > temp.sql
#mv temp.sql sql/alter_table.sql

# Run pg-regress test
python -u start_test.py spanner_prod --skip-container \
                --project $GCP_PROJECT_ID \
                --instance $INSTANCE_ID \
                --database $DATABASE_ID #--testcases='int8,float8'

python compare_results.py expected/ results/

#cat results/alter_table.out
cat results.json

jq 'if .overall.passed == 0 then "Error: overall.passed cannot be 0" | halt_error(1) else . end' results.json

if [[ "$SPANNER_ENV" == "internal-emulator" ]]; then
  gcloud config configurations activate default
  GCP_PROJECT_ID="span-cloud-testing"
  export GOOGLE_CLOUD_PROJECT=$GCP_PROJECT_ID
fi

ts=$(date +%s)
python upload_bigquery.py results.json $BQ_TABLE $TARGET_ENV $ts
gcloud storage cp results.json $GCS_BUCKET_PATH/results_$ts.json
gcloud storage cp regression.diffs $GCS_BUCKET_PATH/regression_$ts.diffs
gcloud storage cp results/*.out $GCS_BUCKET_PATH/latest-run-results

