#!/usr/bin/env bash
# Lab 3, step 2 (+ lab 4 worker): create the k3d cluster, label the infra node, import the web image, apply manifests.
# Run from the repo root: bash k8s/deploy.sh
set -euo pipefail

CLUSTER=vos-lab3
NS=surgery-queue
IMAGE=surgery-queue-web:lab3   # not :latest, so imagePullPolicy defaults to IfNotPresent
WORKER_IMAGE=surgery-queue-worker:lab4
SERVER_NODE="k3d-${CLUSTER}-server-0"
ENV_FILE=.env
MANIFESTS_DIR=k8s/manifests

get_env_value() {
  grep -E "^$1=" "$ENV_FILE" | tail -n 1 | cut -d= -f2- | tr -d '\r'
}

if k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
  echo "cluster $CLUSTER already exists, skipping create"
else
  k3d cluster create --config k8s/k3d-cluster.yaml
fi

kubectl config use-context "k3d-${CLUSTER}"
kubectl wait --for=condition=Ready nodes --all --timeout=180s
kubectl label node "$SERVER_NODE" role=infra --overwrite

docker build -t "$IMAGE" .
docker build -f Dockerfile.worker -t "$WORKER_IMAGE" .
k3d image import "$IMAGE" "$WORKER_IMAGE" -c "$CLUSTER"

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -

# The password comes only from the local .env; it never lands in the image, a ConfigMap or the repo.
kubectl create secret generic db-credentials -n "$NS" \
  --from-literal=POSTGRES_USER="$(get_env_value POSTGRES_USER)" \
  --from-literal=POSTGRES_PASSWORD="$(get_env_value POSTGRES_PASSWORD)" \
  --from-literal=POSTGRES_DB="$(get_env_value POSTGRES_DB)" \
  --dry-run=client -o yaml | kubectl apply -f -

# Single source of the schema: the same SQL file Compose mounts into docker-entrypoint-initdb.d.
kubectl create configmap db-schema -n "$NS" \
  --from-file=db/init/001_schema.sql --from-file=db/init/002_tasks.sql \
  --from-file=db/init/003_task_cancel.sql \
  --dry-run=client -o yaml | kubectl apply -f -

# A Job's pod template is immutable and a completed Job never reruns, so recreate it on every deploy.
kubectl delete job db-migrate -n "$NS" --ignore-not-found

kubectl apply -n "$NS" -R -f "$MANIFESTS_DIR"

kubectl rollout status statefulset/db -n "$NS" --timeout=180s
kubectl wait --for=condition=complete job/db-migrate -n "$NS" --timeout=180s

# The tag stays the same across rebuilds, so running pods only pick up a re-imported image on restart.
# Prometheus reads its ConfigMap only at start, so it is restarted too (new worker scrape job).
kubectl rollout restart deployment/web deployment/worker deployment/prometheus -n "$NS"
for deployment in web worker prometheus kube-state-metrics postgres-exporter; do
  kubectl rollout status "deployment/$deployment" -n "$NS" --timeout=180s
done

kubectl get nodes -o wide --show-labels
