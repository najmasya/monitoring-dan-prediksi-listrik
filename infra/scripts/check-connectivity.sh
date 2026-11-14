#!/usr/bin/env bash
# Pemakaian: bash infra/scripts/check-connectivity.sh <a|b|c|d>
set -uo pipefail
NODE="${1:?node a|b|c|d}"
set -a; . ./.env; set +a
declare -A T
case "$NODE" in
  a) T=( ["MinIO(B)"]="$NODE_B_TS_IP:9000" ["Inference API(D)"]="$NODE_D_TS_IP:8000" ) ;;
  b) T=( ["Batch ingest(A)"]="$NODE_A_TS_IP:8081" ["Trainer(C)"]="$NODE_C_TS_IP:8082" \
         ["MLflow(C)"]="$NODE_C_TS_IP:5000" ["Postgres serving(D)"]="$NODE_D_TS_IP:5432" ) ;;
  c) T=( ["MinIO(B)"]="$NODE_B_TS_IP:9000" ) ;;
  d) T=( ["MLflow(C)"]="$NODE_C_TS_IP:5000" ) ;;
esac
fail=0
for name in "${!T[@]}"; do
  hp="${T[$name]}"; h="${hp%:*}"; p="${hp#*:}"
  if timeout 3 bash -c "</dev/tcp/$h/$p" 2>/dev/null; then echo "OK    $name  $hp"
  else echo "FAIL  $name  $hp"; fail=1; fi
done
exit $fail
