#!/usr/bin/env bash
# Lab 3, step 2: delete the whole cluster (nodes, load balancer, PVC volumes, kubeconfig context).
set -euo pipefail

k3d cluster delete vos-lab3
