# Kubernetes Cluster Health Checker

Go-based Kubernetes health checker with opt-in pod auto-healing, Prometheus metrics, a live dashboard, and integrations for HPA, Cluster Autoscaler, and Descheduler.

## 1. Overview

The checker watches pods and nodes through Kubernetes informers. It can evict or delete opted-in unhealthy pods so a workload controller can replace them. Optional node cordon is available, but the checker does not drain nodes or create cloud VMs.

Auto-healing is opt-in per pod template. Evictions respect PodDisruptionBudgets. Run a single replica unless you add leader election.

## 2. Architecture diagram

```mermaid
flowchart LR
    API[Kubernetes API]
    HC[Health Checker]
    P[Prometheus]
    G[Grafana]
    AM[Alertmanager]
    S[Slack]
    HPA[HPA]
    CA[Cluster Autoscaler / Karpenter]
    DS[Descheduler]
    W[Workloads]

    API <--> HC
    HC --> P
    P --> G
    P --> AM
    AM --> S
    API --> HPA
    HPA --> W
    CA --> API
    DS --> API
```

## 3. Components

| Component | Role |
|---|---|
| Health checker | Informers, eviction/delete, optional node cordon, dashboard, metrics |
| kube-prometheus-stack | Prometheus, Grafana, Alertmanager, kube-state-metrics, node-exporter |
| Metrics Server | Required for standard HPA resource metrics |
| HPA | Scales workload pods |
| Cluster Autoscaler / Karpenter | Adds and removes nodes |
| Cloud node auto-repair | Replaces failed VMs/nodes |
| Descheduler | Periodic workload rebalancing |

## 4. Prerequisites

- Kubernetes cluster and a working `kubectl` context
- Go 1.22+
- Docker or another OCI image builder
- Helm 3
- A registry reachable by the cluster, unless using a local cluster such as kind

```bash
kubectl get nodes
kubectl version
```

## 5. Build and push the image

```bash
go mod tidy
gofmt -w cmd internal
go test ./...
go vet ./...

docker build -t ghcr.io/YOUR_ORG/k8s-healthchecker:0.1.0 .
docker push ghcr.io/YOUR_ORG/k8s-healthchecker:0.1.0
```

Update the `image:` field in `deploy/healthchecker.yaml` to match.

For kind:

```bash
docker build -t k8s-healthchecker:dev .
kind load docker-image k8s-healthchecker:dev
```

Then set the manifest image to `k8s-healthchecker:dev` and `imagePullPolicy: IfNotPresent`.

## 6. Install Prometheus/Grafana/Alertmanager

```bash
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -

GRAFANA_PASSWORD="$(openssl rand -base64 24)"
printf '%s' "$GRAFANA_PASSWORD" > /tmp/grafana-admin-password

kubectl -n monitoring create secret generic grafana-admin \
  --from-literal=admin-user=admin \
  --from-file=admin-password=/tmp/grafana-admin-password \
  --dry-run=client -o yaml | kubectl apply -f -

rm -f /tmp/grafana-admin-password
echo "Save this Grafana password securely: $GRAFANA_PASSWORD"

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update

helm upgrade --install kube-prometheus-stack \
  prometheus-community/kube-prometheus-stack \
  --namespace monitoring \
  --values monitoring/values.yaml \
  --wait
```

If the cluster has no StorageClass, remove the Prometheus `storageSpec` and Grafana persistence blocks for a temporary test.

## 7. Deploy the health checker

```bash
kubectl apply -f deploy/healthchecker.yaml
kubectl -n monitoring rollout status deployment/k8s-healthchecker
kubectl -n monitoring get pods
kubectl -n monitoring logs deployment/k8s-healthchecker
```

Then apply scraping and alerts:

```bash
kubectl apply -f monitoring/healthchecker-servicemonitor.yaml
kubectl apply -f monitoring/alerts.yaml
```

Import the Grafana dashboard:

```bash
kubectl -n monitoring create configmap k8s-healthchecker-dashboard \
  --from-file=k8s-healthchecker.json=monitoring/dashboard.json \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n monitoring label configmap k8s-healthchecker-dashboard \
  grafana_dashboard=1 --overwrite
```

Verify eviction RBAC:

```bash
kubectl auth can-i create pods/eviction \
  --as=system:serviceaccount:monitoring:k8s-healthchecker \
  -n demo
```

It must return `yes`.

## 8. Configure Slack

Create an incoming webhook and Secret:

```bash
read -s SLACK_WEBHOOK_URL
printf '%s' "$SLACK_WEBHOOK_URL" > /tmp/slack_api_url

kubectl -n monitoring create secret generic slack-webhook \
  --from-file=slack_api_url=/tmp/slack_api_url \
  --dry-run=client -o yaml | kubectl apply -f -

rm -f /tmp/slack_api_url
```

Alertmanager routes:

- Watchdog / InfoInhibitor → `null` receiver
- `critical` → `#k8s-critical`
- `warning` → `#k8s-alerts`
- `info` → `#k8s-info`

Create those channels or point all three Slack receivers at one channel. Do not commit the webhook URL.

## 9. Dashboard access

```bash
kubectl -n monitoring port-forward service/k8s-healthchecker 8080:8080
```

- `http://localhost:8080`
- `http://localhost:8080/healthz`
- `http://localhost:8080/readyz`
- `http://localhost:8080/api/v1/status`
- `http://localhost:8080/api/v1/actions`
- `http://localhost:8080/metrics`

Grafana:

```bash
kubectl -n monitoring port-forward service/kube-prometheus-stack-grafana 3000:80
```

Visit `http://localhost:3000`. The Service is ClusterIP; do not expose it publicly without authentication.

Python summary:

```bash
python3 scripts/health_report.py http://localhost:8080
```

## 10. Auto-healing safety model

Kubernetes has no general-purpose restart-pod API.

- Running opted-in unhealthy pods: Eviction API (respects PDBs)
- Failed pods: delete, then the controller recreates
- Crash-loop grace is tracked in memory by Pod UID so a brief Ready window does not reset the timer
- Replacement pods are owned by ReplicaSet, StatefulSet, or ReplicationController

Evicting a pod does not fix a bad image or a deterministic crash. Use alerts and logs for root cause.

## 11. Safety controls

- **Opt-in annotation** on the pod template: `healthchecker.example.com/auto-heal: "true"`
- **Namespace allowlist**: `HEAL_NAMESPACES` (default `demo`)
- **Exclusions**: `kube-system`, `kube-public`, `kube-node-lease` by default
- **Cooldown** keyed to the owning workload (`ACTION_COOLDOWN`)
- **Action budget**: `MAX_ACTIONS_PER_CYCLE`
- **PDB respect**: rejected evictions are recorded as errors; the checker does not bypass PDBs
- **Single-replica constraint**: Recreate strategy, no leader election
- **No drain** of NotReady nodes (optional cordon only for opted-in nodes)

## 12. HPA and Metrics Server

Prometheus does not replace Metrics Server for standard HPA resource metrics.

```bash
kubectl top nodes
kubectl top pods -A
```

If needed:

```bash
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/
helm repo update

helm upgrade --install metrics-server metrics-server/metrics-server \
  --namespace kube-system \
  --wait
```

Apply the demo web workload:

```bash
kubectl apply -f examples/demo-web.yaml
kubectl -n demo get hpa web --watch
```

Load test:

```bash
kubectl apply -f examples/load-generator.yaml
kubectl -n demo get hpa web --watch
kubectl delete -f examples/load-generator.yaml
```

## 13. Cluster Autoscaler / node recovery

HPA scales pods. It does not create nodes.

EKS example values: `deploy/autoscaler/eks-values.yaml`

```bash
helm repo add autoscaler https://kubernetes.github.io/autoscaler
helm repo update

helm upgrade --install cluster-autoscaler autoscaler/cluster-autoscaler \
  -n kube-system \
  -f deploy/autoscaler/eks-values.yaml
```

Tag Auto Scaling groups:

```text
k8s.io/cluster-autoscaler/enabled=true
k8s.io/cluster-autoscaler/<cluster-name>=owned
```

GKE:

```bash
gcloud container clusters update CLUSTER \
  --enable-autoscaling \
  --node-pool POOL \
  --min-nodes 1 \
  --max-nodes 10

gcloud container node-pools update POOL \
  --cluster CLUSTER \
  --enable-autorepair
```

AKS:

```bash
az aks nodepool update \
  --resource-group RG \
  --cluster-name CLUSTER \
  --name POOL \
  --enable-cluster-autoscaler \
  --min-count 1 \
  --max-count 10
```

Kubernetes handles failed nodes with `node.kubernetes.io/not-ready:NoExecute`. Pods reschedule after the taint toleration expires (commonly 300s). The checker only cordons opted-in NotReady nodes because draining an unreachable node can leave pods stuck in Terminating.

Planned maintenance:

```bash
kubectl drain NODE_NAME \
  --ignore-daemonsets \
  --delete-emptydir-data \
  --timeout=300s
```

## 14. Descheduler and resource balancing

```bash
helm repo add descheduler https://kubernetes-sigs.github.io/descheduler/
helm repo update

helm upgrade --install descheduler descheduler/descheduler \
  -n kube-system \
  -f deploy/descheduler-values.yaml
```

The demo web workload includes topology spread constraints and a PDB (`minAvailable: 1`) so evictions can move pods without taking all replicas down.

## 15. Demo scenario

1. Show architecture and why the app does not create cloud VMs.
2. Open the embedded dashboard and Grafana.
3. Apply `examples/demo-crashloop.yaml` and watch `CrashLoopBackOff`.
4. Show action records, Kubernetes Events, and Prometheus counters.
5. Explain that PDBs are respected and application defects still need diagnosis.
6. Run the load generator and watch HPA, then node autoscaling if configured.
7. Discuss safeguards: annotation, allowlist, cooldown, action budget, exclusions, single replica.

```bash
kubectl apply -f examples/demo-crashloop.yaml
kubectl -n demo get pods -w
kubectl -n monitoring logs deploy/k8s-healthchecker --tail=50
kubectl -n demo get events --sort-by=.lastTimestamp
```

## 16. Cost optimization

### Prometheus and Grafana storage

- 15-day Prometheus retention and `retentionSize: 8GB` in `monitoring/values.yaml`
- 5Gi Grafana PVC; disable persistence for a lab
- For long-term retention, remote-write to object storage
- On large clusters, prefer aggregated pod metrics instead of one series per pod

### HPA and requests

- Set realistic CPU and memory requests; HPA utilization is against requests
- Keep `minReplicas` small and use `scaleDown.stabilizationWindowSeconds` to avoid churn
- Demo: `minReplicas: 2`, `maxReplicas: 10`, 300s scale-down window

### Cluster Autoscaler

- Use `least-waste` expander and conservative scale-down delays
- Skip nodes with local storage or system pods
- Set ASG minimums for baseline capacity

### Spot / preemptible nodes

- Run disruption-tolerant workloads on spot nodes
- Keep a small on-demand baseline for critical services
- Use taints, tolerations, affinities, and PDBs

### Descheduler and bin-packing

- `LowNodeUtilization` balances but can reduce packing
- Consider `HighNodeUtilization` only if latency allows
- Keep `maxPodsToEvictPerNode` small; run on a schedule

### Action and alert churn

- Keep `ACTION_COOLDOWN` and `MAX_ACTIONS_PER_CYCLE`
- Send Watchdog to the null receiver
- Avoid flooding high-traffic channels with info notifications

## 17. Troubleshooting

**Checker pod is not ready**

```bash
kubectl -n monitoring describe pod -l app.kubernetes.io/name=k8s-healthchecker
kubectl -n monitoring logs deployment/k8s-healthchecker
```

Readiness stays unavailable until the first successful informer-cache scan.

**Prometheus does not show checker metrics**

```bash
kubectl -n monitoring get servicemonitor k8s-healthchecker -o yaml
kubectl -n monitoring get service k8s-healthchecker --show-labels
```

**Eviction was rejected**

```bash
kubectl get pdb -A
kubectl -n YOUR_NAMESPACE describe pod YOUR_POD
```

**No HPA metrics**

```bash
kubectl top nodes
kubectl -n demo describe hpa web
```

**Slack alerts do not arrive**

```bash
kubectl -n monitoring get secret slack-webhook
kubectl -n monitoring get pods | grep alertmanager
```

## 18. Limitations

- No user authentication on the dashboard or APIs
- Cluster-wide pod/node read plus eviction/delete permissions; annotation checks are application-enforced
- Does not drain nodes, create VMs, or replace node pools
- In-memory action history (100 entries) resets on restart
- Single replica only
- Crash-loop first-seen state is in-memory; a restart resets grace timers

## 19. Screenshots

Place files under `docs/`:

- checker dashboard
- Grafana dashboard
- Slack critical alert
- HPA scaling
- action history table
