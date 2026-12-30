# PoC: Dexaflow + plain Postgres on one cluster

> [!WARNING]
> **NOT FOR PRODUCTION.** This recipe is for evaluating Dexaflow end-to-end on a
> single Kubernetes cluster (kind, minikube, k3d, a scratch GKE/EKS namespace).
> The database below runs as a plain unprotected pod with **emptyDir storage**:
> no persistence, no HA. For real deploys, point `database.url` at a managed
> Postgres (RDS, Cloud SQL, Azure Database, your own HA cluster) and drop the
> database manifest below.

The chart's `templates/deployment.yaml` deliberately fails the install when
neither `database.url` nor `database.existingSecret` is set: the Cluster
edition refuses to fall back to an embedded database (that is a Local
concept). This recipe satisfies that contract by deploying a plain Postgres
pod first, then pointing the chart at it. Redis is optional: with no
`redis.*` set, XCom, the live log tail and the sign-in limits live in
Postgres too, which is the [production
profile](https://dexaflow.dexadata.ai/operate/production-profile/). See
[datastore profiles](https://dexaflow.dexadata.ai/operate/datastore/) for
when Redis is worth adding.

> **Why not the Bitnami chart?** Bitnami moved their versioned community
> images to `docker.io/bitnamilegacy` / behind a paywall in August 2025,
> breaking pinned chart installs (`FetchReference … not found`). A plain
> `postgres:18-alpine` pod covers the same evaluation surface with no
> third-party chart dependency. Same Service name (`pg-postgresql`) so the
> values file is unchanged.

## Prerequisites

- A Kubernetes cluster, 1.33 or later (`kubectl cluster-info` works).
- `helm` v4 (Helm 3.8 and later is best effort).
- Outbound access to `docker.io` (or any mirror) for the official
  `postgres:18-alpine` image.

## Steps

### 1. Namespace

```bash
kubectl create namespace dexaflow-poc
```

### 2. Postgres (plain official image, emptyDir)

```bash
kubectl apply -n dexaflow-poc -f - <<'EOF'
apiVersion: v1
kind: Secret
metadata:
  name: pg-postgresql
type: Opaque
stringData:
  password: dexaflow-poc
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pg-postgresql
  labels: { app: pg-postgresql }
spec:
  replicas: 1
  selector: { matchLabels: { app: pg-postgresql } }
  template:
    metadata:
      labels: { app: pg-postgresql }
    spec:
      containers:
        - name: postgres
          image: postgres:18-alpine
          env:
            - { name: POSTGRES_USER,     value: dexaflow }
            - { name: POSTGRES_DB,       value: dexaflow }
            - { name: POSTGRES_PASSWORD, valueFrom: { secretKeyRef: { name: pg-postgresql, key: password } } }
            - { name: PGDATA,            value: /var/lib/postgresql/data/pgdata }
          ports: [{ containerPort: 5432 }]
          resources:
            requests: { cpu: 100m, memory: 128Mi }
            limits:   { cpu: "1",  memory: 512Mi }
          readinessProbe:
            exec: { command: ["pg_isready", "-U", "dexaflow", "-d", "dexaflow"] }
            initialDelaySeconds: 5
            periodSeconds: 5
          volumeMounts:
            - { name: data, mountPath: /var/lib/postgresql/data }
      volumes:
        - { name: data, emptyDir: {} }
---
apiVersion: v1
kind: Service
metadata: { name: pg-postgresql }
spec:
  selector: { app: pg-postgresql }
  ports: [{ port: 5432, targetPort: 5432 }]
EOF
```

Wait for it to be ready:

```bash
kubectl -n dexaflow-poc rollout status deploy/pg-postgresql --timeout=180s
```

- **Service name** `pg-postgresql` deliberately matches the Bitnami release
  name the original recipe used, so the values file is unchanged.
- **Storage** is `emptyDir`: data evaporates when the Postgres pod restarts.
  Swap for a PVC when you want survival across restarts.
- **Resource limits** are minimal (sized for evaluation, not load).

### 3. Dexaflow

```bash
helm install dexaflow ./helm/dexaflow \
  -n dexaflow-poc \
  -f helm/dexaflow/examples/poc.yaml
```

The `poc.yaml` file in this directory carries the matching `database.url`
plus fixture credentials.

Wait for it: `kubectl -n dexaflow-poc rollout status deploy/dexaflow --timeout=240s`.

## Verify

```bash
kubectl -n dexaflow-poc port-forward svc/dexaflow 8080:8080 &
curl -fsS http://127.0.0.1:8080/readyz
```

Open `http://127.0.0.1:8080/` for the UI. Log in with `admin@dexaflow.local` /
`dexaflow-poc-admin` (the `bootstrap.password` from the values file).

## Teardown

```bash
helm uninstall -n dexaflow-poc dexaflow
kubectl delete -n dexaflow-poc deploy/pg-postgresql svc/pg-postgresql \
                              secret/pg-postgresql
kubectl delete namespace dexaflow-poc
```

No PVCs to clean up: emptyDir storage is per-pod.

## When you're ready for production

Drop the kubectl-apply step and the PoC values file. Point at a managed
Postgres via either inline values or an existing Secret, and start from
[`values-ha.yaml`](values-ha.yaml), the
[production profile](https://dexaflow.dexadata.ai/operate/production-profile/):

```bash
helm install dexaflow ./helm/dexaflow -n dexaflow \
  --set database.url='postgres://...@<managed-pg>:5432/dexaflow?sslmode=require' \
  --set auth.jwtSecret="$(openssl rand -base64 64)" \
  --set secretKey="$(openssl rand -hex 32)"  # 64 hex chars -> 32 bytes
```

See the main chart README (`helm/dexaflow/README.md`) for the full values
reference, and [upgrades](https://dexaflow.dexadata.ai/operate/upgrades/) / [backup and restore](https://dexaflow.dexadata.ai/operate/backup-restore/) for ongoing
operations.
