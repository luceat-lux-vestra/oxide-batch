#!/usr/bin/env bash
set -euo pipefail

postgres_major="${1:-18}"
case "${postgres_major}" in
  15|16|17|18) ;;
  *)
    echo "usage: $0 {15|16|17|18}" >&2
    exit 2
    ;;
esac

for required_command in cargo docker openssl; do
  if ! command -v "${required_command}" >/dev/null 2>&1; then
    echo "required command is unavailable: ${required_command}" >&2
    exit 1
  fi
done

fixture_root="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repository_root="$(cd "${fixture_root}/../../.." && pwd)"
temporary_root="$(mktemp -d)"
container_name="oxide-batch-pg${postgres_major}-design-${PPID}-$$"
volume_name="${container_name}-tls"
database_port="${OXIDEBATCH_DESIGN_GATE_PORT:-$((55000 + ($$ % 1000)))}"

cleanup() {
  docker rm --force "${container_name}" >/dev/null 2>&1 || true
  docker volume rm --force "${volume_name}" >/dev/null 2>&1 || true
  rm -rf "${temporary_root}"
}
trap cleanup EXIT

cat >"${temporary_root}/server.cnf" <<'EOF'
[req]
distinguished_name = subject
prompt = no
req_extensions = server_extensions

[subject]
CN = localhost

[server_extensions]
subjectAltName = @subject_alt_names
extendedKeyUsage = serverAuth

[subject_alt_names]
DNS.1 = localhost
IP.1 = 127.0.0.1
EOF

openssl req \
  -x509 \
  -newkey rsa:2048 \
  -nodes \
  -days 1 \
  -subj "/CN=OxideBatch design-gate CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout "${temporary_root}/ca.key" \
  -out "${temporary_root}/ca.crt" \
  >/dev/null 2>&1
openssl req \
  -newkey rsa:2048 \
  -nodes \
  -keyout "${temporary_root}/server.key" \
  -out "${temporary_root}/server.csr" \
  -config "${temporary_root}/server.cnf" \
  >/dev/null 2>&1
openssl x509 \
  -req \
  -days 1 \
  -in "${temporary_root}/server.csr" \
  -CA "${temporary_root}/ca.crt" \
  -CAkey "${temporary_root}/ca.key" \
  -CAcreateserial \
  -out "${temporary_root}/server.crt" \
  -extfile "${temporary_root}/server.cnf" \
  -extensions server_extensions \
  >/dev/null 2>&1

docker volume create "${volume_name}" >/dev/null
docker run --rm \
  --user root \
  --mount "type=volume,source=${volume_name},target=/tls" \
  --mount "type=bind,source=${temporary_root},target=/input,readonly" \
  "postgres:${postgres_major}" \
  sh -c \
  'cp /input/ca.crt /input/server.crt /input/server.key /tls/ &&
   chown postgres:postgres /tls/ca.crt /tls/server.crt /tls/server.key &&
   chmod 600 /tls/server.key &&
   chmod 644 /tls/ca.crt /tls/server.crt'
docker run --detach --rm \
  --name "${container_name}" \
  --publish "127.0.0.1:${database_port}:5432" \
  --mount "type=volume,source=${volume_name},target=/tls,readonly" \
  --env POSTGRES_PASSWORD=postgres \
  --env POSTGRES_DB=oxide_batch_design \
  "postgres:${postgres_major}" \
  -c ssl=on \
  -c ssl_ca_file=/tls/ca.crt \
  -c ssl_cert_file=/tls/server.crt \
  -c ssl_key_file=/tls/server.key \
  >/dev/null

ready=false
for _ in $(seq 1 45); do
  # The official image starts a socket-only temporary server while initializing
  # an empty data directory. Probe TCP so only the final server can become ready.
  if docker exec "${container_name}" \
    pg_isready \
      --host 127.0.0.1 \
      --port 5432 \
      --username postgres \
      --dbname oxide_batch_design \
      >/dev/null 2>&1
  then
    ready=true
    break
  fi
  sleep 1
done
if [[ "${ready}" != "true" ]]; then
  echo "PostgreSQL ${postgres_major} did not become ready" >&2
  docker logs "${container_name}" >&2
  exit 1
fi

docker exec -i \
  --env PGPASSWORD=postgres \
  "${container_name}" \
  psql \
  --username postgres \
  --dbname oxide_batch_design \
  <"${fixture_root}/design-gate/roles.sql"

# Schema-1 to schema-2 upgrade evidence. The immutable released SQL is applied
# to a separate database that already holds realistic schema-1 history, because
# the migrator run below installs the complete current migration chain at once
# on a clean schema.
upgrade_psql() {
  docker exec -i \
    --env PGPASSWORD=postgres \
    "${container_name}" \
    psql \
    --username postgres \
    --dbname oxide_batch_upgrade \
    --set ON_ERROR_STOP=on \
    --quiet
}

docker exec \
  --env PGPASSWORD=postgres \
  "${container_name}" \
  createdb --username postgres oxide_batch_upgrade

{
  echo 'CREATE SCHEMA oxide_batch;'
  echo 'BEGIN;'
  cat "${repository_root}/crates/oxide-batch/migrations/0001_initial_metadata.sql"
  echo 'COMMIT;'
} | upgrade_psql

upgrade_psql <"${fixture_root}/design-gate/schema1-seed.sql"

upgrade_started="$(date +%s)"
{
  echo 'BEGIN;'
  cat "${repository_root}/crates/oxide-batch/migrations/0002_fault_tolerance_and_flow.sql"
  echo 'COMMIT;'
} | upgrade_psql
echo "schema 1 to 2 migration took $(($(date +%s) - upgrade_started))s"

upgrade_psql <"${fixture_root}/design-gate/verify-schema2-upgrade.sql"

# Reapplying the migration must refuse to run against schema 2 instead of
# silently corrupting the upgraded rows.
set +e
reapply_output="$(
  {
    echo 'BEGIN;'
    cat "${repository_root}/crates/oxide-batch/migrations/0002_fault_tolerance_and_flow.sql"
    echo 'COMMIT;'
  } | upgrade_psql 2>&1
)"
reapply_status=$?
set -e
if [[ ${reapply_status} -eq 0 ]]; then
  echo "schema 2 migration was applied twice" >&2
  exit 1
fi
if [[ "${reapply_output}" != *"schema version 1 is required"* ]]; then
  echo "${reapply_output}" >&2
  echo "reapplying schema 2 returned an unexpected diagnostic" >&2
  exit 1
fi

echo "PostgreSQL ${postgres_major} schema 1 to 2 upgrade fixture passed"

# Schema-4 to schema-5 evidence is isolated for the same reason: it starts from
# populated schema-4 history, applies only the reviewed nested-job migration,
# proves fail-closed reapplication, then dumps and restores the populated
# schema-5 metadata including the new durable link record.
bash "${fixture_root}/design-gate/run-schema5-upgrade-gate.sh" \
  "${container_name}" \
  "${repository_root}" \
  "${fixture_root}" \
  "${temporary_root}"

# Schema-5 to schema-6 evidence starts from the populated schema-5 shape,
# applies only the scoped-resolution provenance migration, proves that the
# migration invents no prior provenance, and dump/restores representative
# value-free source-family records.
bash "${fixture_root}/design-gate/run-schema6-upgrade-gate.sh" \
  "${container_name}" \
  "${repository_root}" \
  "${fixture_root}" \
  "${temporary_root}"

# Schema-6 to schema-7 evidence starts from the populated schema-6 shape,
# applies only the bounded repeat-state migration, proves that prior executions
# do not gain invented repeat rows, and dump/restores one representative
# committed repeat record.
bash "${fixture_root}/design-gate/run-schema7-upgrade-gate.sh" \
  "${container_name}" \
  "${repository_root}" \
  "${fixture_root}" \
  "${temporary_root}"

# Schema-7 to schema-8 separates durable execution identity from compiled
# repeat-definition identity and backfills the root lineage without changing
# existing repeat state.
bash "${fixture_root}/design-gate/run-schema8-upgrade-gate.sh" \
  "${container_name}" \
  "${repository_root}" \
  "${fixture_root}" \
  "${temporary_root}"

# Schema-8 to schema-9 adds immutable application-owned artifact identity.
# Existing definitions stay explicitly unbound until registered; one fixture
# row is then bound to prove the new identity survives dump/restore.
bash "${fixture_root}/design-gate/run-schema9-upgrade-gate.sh" \
  "${container_name}" \
  "${repository_root}" \
  "${fixture_root}" \
  "${temporary_root}"

# Schema-9 to schema-10 preserves legacy compatibility edges as explicitly
# untransformed rows and adds bounded immutable transform metadata for new
# compatible-restart edges.
bash "${fixture_root}/design-gate/run-schema10-upgrade-gate.sh" \
  "${container_name}" \
  "${repository_root}" \
  "${fixture_root}" \
  "${temporary_root}"

# Schema-10 to schema-11 adds explicit immutable fork lineage without
# changing any restart or compatible-upgrade rows.
bash "${fixture_root}/design-gate/run-schema11-upgrade-gate.sh" \
  "${container_name}" \
  "${repository_root}" \
  "${fixture_root}" \
  "${temporary_root}"

(
  cd "${repository_root}"
  OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL="postgres://oxide_batch_migrator:fixture-migrator-only@localhost:${database_port}/oxide_batch_design" \
    cargo test \
      -p oxide-batch \
      --features postgres \
      --test postgres_repository \
      migration_is_idempotent_when_migrator_fixture_is_available \
      -- \
      --nocapture \
      --test-threads=1
)

docker exec -i \
  --env PGPASSWORD=fixture-migrator-only \
  "${container_name}" \
  psql \
  "host=localhost dbname=oxide_batch_design user=oxide_batch_migrator sslmode=verify-full sslrootcert=/tls/ca.crt" \
  <"${fixture_root}/design-gate/roles-after-migration.sql"

docker exec -i \
  --env PGPASSWORD=fixture-runtime-only \
  "${container_name}" \
  psql \
  "host=localhost dbname=oxide_batch_design user=oxide_batch_runtime sslmode=verify-full sslrootcert=/tls/ca.crt" \
  <"${fixture_root}/design-gate/smoke.sql"

(
  cd "${repository_root}"
  export OXIDEBATCH_DESIGN_GATE_RUNTIME_URL="postgres://oxide_batch_runtime:fixture-runtime-only@localhost:${database_port}/oxide_batch_design"
  export OXIDEBATCH_DESIGN_GATE_READER_URL="postgres://oxide_batch_operator_reader:fixture-reader-only@localhost:${database_port}/oxide_batch_design"
  export OXIDEBATCH_DESIGN_GATE_TLS_ROOT="${temporary_root}/ca.crt"
  cargo test \
    -p oxide-batch \
    --features postgres \
    --test postgres_design_gate \
    -- \
    --nocapture \
    --test-threads=1

  OXIDEBATCH_POSTGRES_ADMIN_TEST_URL="postgres://postgres:postgres@localhost:${database_port}/oxide_batch_design" \
  OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL="postgres://oxide_batch_migrator:fixture-migrator-only@localhost:${database_port}/oxide_batch_design" \
  OXIDEBATCH_POSTGRES_TEST_URL="${OXIDEBATCH_DESIGN_GATE_RUNTIME_URL}" \
    cargo test \
      -p oxide-batch \
      --features postgres \
      --test postgres_repository \
      -- \
      --nocapture \
      --test-threads=1

  # M7 Gate-D tests run under the existing PostgreSQL authority envelope.
  # Migrator and runtime credentials remain distinct; the process-kill
  # harness additionally uses the disposable admin URL only for lock probes.
  for fork_test in postgres_fork postgres_fork_process_kill; do
    OXIDEBATCH_POSTGRES_ADMIN_TEST_URL="postgres://postgres:postgres@localhost:${database_port}/oxide_batch_design" \
    OXIDEBATCH_POSTGRES_MIGRATOR_TEST_URL="postgres://oxide_batch_migrator:fixture-migrator-only@localhost:${database_port}/oxide_batch_design" \
    OXIDEBATCH_POSTGRES_TEST_URL="${OXIDEBATCH_DESIGN_GATE_RUNTIME_URL}" \
      cargo test \
        -p oxide-batch \
        --features postgres \
        --test "${fork_test}" \
        -- \
        --nocapture \
        --test-threads=1
  done
)

docker exec \
  --env PGPASSWORD=fixture-migrator-only \
  "${container_name}" \
  pg_dump \
  "host=localhost dbname=oxide_batch_design user=oxide_batch_migrator sslmode=verify-full sslrootcert=/tls/ca.crt" \
  --format=custom \
  --schema=oxide_batch \
  >"${temporary_root}/metadata.dump"

docker exec \
  --env PGPASSWORD=postgres \
  "${container_name}" \
  createdb --username postgres oxide_batch_restore
docker exec -i \
  --env PGPASSWORD=postgres \
  "${container_name}" \
  pg_restore \
  --username postgres \
  --dbname oxide_batch_restore \
  --exit-on-error \
  <"${temporary_root}/metadata.dump"
docker exec \
  --env PGPASSWORD=fixture-runtime-only \
  "${container_name}" \
  psql \
  "host=localhost dbname=oxide_batch_restore user=oxide_batch_runtime sslmode=verify-full sslrootcert=/tls/ca.crt" \
  --tuples-only \
  --command \
  "SELECT version FROM oxide_batch.ob_schema_version WHERE singleton = true" \
  | tr -d '[:space:]' \
  | grep -qx '12'
docker exec \
  --env PGPASSWORD=fixture-migrator-only \
  "${container_name}" \
  psql \
  "host=localhost dbname=oxide_batch_restore user=oxide_batch_migrator sslmode=verify-full sslrootcert=/tls/ca.crt" \
  --command "UPDATE oxide_batch.ob_schema_version SET version = 13" \
  >/dev/null

set +e
newer_schema_output="$(
  docker exec -i \
    --env PGPASSWORD=fixture-runtime-only \
    "${container_name}" \
    psql \
    "host=localhost dbname=oxide_batch_restore user=oxide_batch_runtime sslmode=verify-full sslrootcert=/tls/ca.crt" \
    2>&1 \
    <"${fixture_root}/design-gate/verify_supported_schema.sql"
)"
newer_schema_status=$?
set -e
if [[ ${newer_schema_status} -eq 0 ]]; then
  echo "newer metadata schema was not rejected" >&2
  exit 1
fi
if [[ "${newer_schema_output}" != *"newer than supported version 12"* ]]; then
  echo "${newer_schema_output}" >&2
  echo "newer-schema rejection returned an unexpected diagnostic" >&2
  exit 1
fi

echo "PostgreSQL ${postgres_major} design gate passed"
