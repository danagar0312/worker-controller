# My Python Worker — Temporal Worker Controller Experiments

A hands-on, from-scratch example of running your **own Python Temporal worker**
that is managed by the [temporal-worker-controller](https://github.com/temporalio/temporal-worker-controller)
(a Kubernetes operator) on a local **kind** cluster, connected to **Temporal Cloud**.

It walks through every experiment we ran: deploying a worker, doing a
**progressive version rollout**, and seeing the difference between **Pinned**
and **Auto-Upgrade** workflows during a rollout.

---

## What this is

- You write a normal Temporal worker (Python).
- You describe the desired state with two Kubernetes custom resources
  (`WorkerDeployment` + `Connection`).
- The controller watches those resources and does all the worker-versioning
  work for you: creating a versioned Deployment per build, gradually routing
  new workflows to the new version (ramp), promoting it to current, and
  cleaning up (sunsetting) drained old versions.

You only ever change your code / template. The controller does the rollout.

---

## Architecture

```
Temporal Cloud                         kind cluster
┌────────────────────┐                 ┌──────────────────────────────────────┐
│ Worker Deployment  │                 │ namespace: temporal-system            │
│  default/          │◄──── polls ─────│   controller (manager) pods           │
│  my-python-worker  │                 │                                       │
│   ├─ version v1    │                 │ namespace: default                    │
│   ├─ version v2    │                 │   WorkerDeployment CR: my-python-worker│
│   └─ ...           │                 │   Connection CR:       my-python-worker│
└────────────────────┘                 │   Deployment my-python-worker-<build> │
                                        │     └─ pod (your worker.py)           │
                                        └──────────────────────────────────────┘
```

- One `WorkerDeployment` custom resource → the controller manages one
  Kubernetes `Deployment` per worker version.
- The Temporal worker deployment name is `<k8s-namespace>/<cr-name>` =
  `default/my-python-worker`.
- A worker version's **build ID** is derived from the hash of the pod template.
  Change the template (for example the image tag) → new build ID → new version.

---

## Project structure

| File | Purpose |
|------|---------|
| `worker.py` | Worker entrypoint. Reads controller-injected env vars, connects to Temporal Cloud, registers workflows/activities, serves a health endpoint on `:8080`. |
| `workflows.py` | The `say_hello` activity and three workflows: `Greeting` (short, pinned), `AutoGreeting` (long, auto-upgrade), `PinnedGreeting` (long, pinned). |
| `Dockerfile` | Builds the worker image. Copies both `worker.py` and `workflows.py`. |
| `requirements.txt` | Python dependency (`temporalio`). |
| `k8s/connection.yaml` | `Connection` custom resource — how to reach Temporal Cloud (endpoint + API key secret). |
| `k8s/workerdeployment.yaml` | `WorkerDeployment` custom resource — desired state (image, rollout strategy, sunset). |

### Environment variables the controller injects (do NOT set these yourself)

| Variable | Example |
|----------|---------|
| `TEMPORAL_ADDRESS` | `us-east-1.aws.api.temporal.io:7233` |
| `TEMPORAL_NAMESPACE` | `deepika-test-namespace.a2dd6` |
| `TEMPORAL_DEPLOYMENT_NAME` | `default/my-python-worker` |
| `TEMPORAL_WORKER_BUILD_ID` | `v1-<hash>` |
| `TEMPORAL_API_KEY` | (from the `temporal-api-key` Kubernetes secret) |

---

## Prerequisites

- Docker Desktop (running)
- `kind`, `kubectl`, `helm`, `skaffold`, and the `temporal` CLI
- The `temporal-worker-controller` repository checked out locally
- A Temporal Cloud namespace + an API key

> Replace `deepika-test-namespace.a2dd6`, the regional endpoint, and the API key
> with your own values in `k8s/*.yaml` and the commands below.

> **API key auth requires the regional endpoint** (for example
> `us-east-1.aws.api.temporal.io:7233`), not the namespace-specific
> `<namespace>.tmprl.cloud:7233` endpoint.

---

## Part 1 — One-time setup (cluster + controller)

Run these from the `temporal-worker-controller` repo directory.

```bash
# 1. Start Docker Desktop, then create the local cluster (context: kind-temporal-lab)
kind create cluster --name temporal-lab
kubectl config use-context kind-temporal-lab

# 2. Store your Temporal Cloud API key in the cluster as a secret.
#    (Reads certs/api-key.txt inside the controller repo.)
make create-api-key-secret
kubectl get secret temporal-api-key -n default

# 3. Deploy the controller (CRDs + cert-manager + manager)
skaffold run --profile worker-controller

# 4. Verify the controller is running
kubectl get pods -n temporal-system
```

You should see two `temporal-worker-controller-manager` pods `Running` (two
replicas with leader election — one active, one standby).

Optional — watch the controller make decisions in a separate terminal:

```bash
kubectl logs -n temporal-system deployments/temporal-worker-controller-manager -f
```

---

## Part 2 — Deploy v1 and test

Run these from this project directory (`my-python-worker`).

```bash
# 1. Build the worker image
docker build -t my-python-worker:v1 .

# 2. Load it into the kind cluster (kind has its own image store)
kind load docker-image my-python-worker:v1 --name temporal-lab

# 3. Apply both custom resources
kubectl apply -f k8s/

# 4. Verify: the controller creates the versioned Deployment and sets v1 current
kubectl get workerdeployment my-python-worker -n default
kubectl get pods -n default -l temporal.io/deployment-name=my-python-worker
```

Expected:
- Pod is `1/1 Running`.
- `kubectl get workerdeployment` shows `CURRENT = v1-<hash>` (the first version
  becomes current immediately; progressive steps are skipped when there is no
  previous current version).

### Run a test workflow

Set the CLI connection once (the `temporal` CLI reads these env vars):

```bash
export TEMPORAL_ADDRESS="us-east-1.aws.api.temporal.io:7233"
export TEMPORAL_NAMESPACE="deepika-test-namespace.a2dd6"
export TEMPORAL_API_KEY="$(cat /path/to/temporal-worker-controller/certs/api-key.txt)"
export TEMPORAL_TLS=true
```

Start the short `Greeting` workflow and view its result:

```bash
temporal workflow start --type Greeting --task-queue "default/my-python-worker" --input '"Deepika"' --workflow-id greet-1
temporal workflow show --workflow-id greet-1
```

Result: `Hello, Deepika! Worker build: v1`.

---

## Scenario A — Progressive rollout (v1 → v2)

Goal: change the code, publish a new version, and watch the controller ramp
traffic from v1 to v2 automatically.

```bash
# 1. Change the activity in workflows.py, e.g.
#      return f"Hello, {name}! Worker build: v2"

# 2. Build and load a NEW image tag (a new tag is required — see gotchas)
docker build -t my-python-worker:v2 .
kind load docker-image my-python-worker:v2 --name temporal-lab

# 3. Update k8s/workerdeployment.yaml:  image: my-python-worker:v1  ->  v2
kubectl apply -f k8s/workerdeployment.yaml

# 4. Watch the rollout (macOS has no `watch`; this loop is equivalent)
while true; do clear; kubectl get workerdeployment my-python-worker -n default; sleep 2; done
```

What you see:
- A new build ID appears as the target version.
- `RAMP %` moves `25 → 50` (60s pause per step), then `CURRENT` flips to
  `v2-<hash>`.
- Both versioned Deployments run at the same time during the rollout.
- The old version drains and is sunset (scaled to 0, then deleted).

Confirm the new code is live:

```bash
temporal workflow start --type Greeting --task-queue "default/my-python-worker" --input '"Deepika"' --workflow-id greet-2
temporal workflow show --workflow-id greet-2   # -> Worker build: v2
```

---

## Scenario B — Pinned vs Auto-Upgrade during a rollout

Goal: see the core difference between the two versioning behaviors while a
version change happens.

- **Pinned** (`PinnedGreeting`): a running workflow stays on the version it
  started on for its entire life.
- **Auto-Upgrade** (`AutoGreeting`): a running workflow moves to the new
  **current** version on its next workflow task.

Both long-running workflows loop for ~5 minutes (20 iterations, 15s apart),
calling `say_hello` each time, so they stay alive across a rollout.

```bash
# 1. Make sure the current version already contains these workflows.
#    (If you get "Workflow class ... is not registered", the running pod is an
#     old image — rebuild with a new tag and redeploy first.)

# 2. Start both long-running workflows on the current version
temporal workflow start --type AutoGreeting   --task-queue "default/my-python-worker" --input '"Deepika"' --workflow-id auto-demo
temporal workflow start --type PinnedGreeting --task-queue "default/my-python-worker" --input '"Deepika"' --workflow-id pinned-demo

# 3. While they run, roll out a new version (change say_hello, bump the tag)
docker build -t my-python-worker:v3 .
kind load docker-image my-python-worker:v3 --name temporal-lab
# k8s/workerdeployment.yaml:  image -> my-python-worker:v3
kubectl apply -f k8s/workerdeployment.yaml

# 4. When the new version becomes current, inspect the results
temporal workflow show --workflow-id auto-demo     # results switch mid-list to the new build (MIGRATED)
temporal workflow show --workflow-id pinned-demo    # results stay on the old build (PINNED)
```

Notes:
- A workflow's version is assigned when it **starts**. If you start both
  workflows after the new version is already current, both run on the new
  version and there is nothing to migrate. Start them first, then roll out.
- The old version will not fully drain until the pinned workflow completes,
  because a pinned workflow keeps it alive.

---

## Scenario C — Patching (when it is needed)

Changing an **activity's implementation** (like the `say_hello` return string)
is a compatible change. The workflow's command sequence does not change, so
auto-upgrade workflows migrate safely with **no patching required**.

You only need `workflow.patched(...)` when you change the **workflow logic**
itself (adding/removing/reordering activities or timers, changing branching),
because an in-flight auto-upgrade workflow replays its history on the new code
and would otherwise hit a non-determinism error:

```python
# Old workflow code called one activity. The new version adds another.
# Guard the new command so old histories replay unchanged.
if workflow.patched("add-extra-step"):
    await workflow.execute_activity(extra_step, ...)
await workflow.execute_activity(say_hello, ...)
```

Rule of thumb: activity changes → no patch. Workflow structure changes →
patch (or use Pinned so old workflows never move to incompatible code).

---

## Key concepts & gotchas

- **CRD vs CR** — a CRD (Custom Resource Definition) teaches Kubernetes a new
  type (`WorkerDeployment`); a CR (Custom Resource) is an instance you create
  (`my-python-worker`). `kubectl get crds` lists types; `kubectl get
  workerdeployment` lists instances.
- **Kubernetes namespace vs Temporal namespace** — `default` / `temporal-system`
  are Kubernetes namespaces (folders in the cluster). They are unrelated to a
  Temporal Cloud namespace; the only overlap is that the k8s namespace name is
  used as the prefix of the Temporal worker deployment name.
- **Build ID = pod template hash** — any change to the pod template (image tag,
  env, resources) produces a new build ID and therefore a new version.
- **kind needs images loaded** — kind has its own image store. After every
  `docker build`, run `kind load docker-image <name>:<tag> --name temporal-lab`,
  or you get `ImagePullBackOff` (the node tries to pull from Docker Hub).
- **Use a fresh tag per version** — if you rebuild the same tag (for example
  `:v1`) with new code, the WorkerDeployment still references `:v1`, so the
  controller sees no change and does not roll out. Always bump the tag
  (`:v2`, `:v3`, ...).
- **"Workflow class X is not registered"** — the running pod is an old image
  that predates that workflow. Rebuild with a new tag, redeploy, then start the
  workflow.
- **First version becomes current immediately** — progressive steps only apply
  when a previous current version already exists.

---

## Cleanup

```bash
# Remove this worker's custom resources (controller cleans up its Deployments)
kubectl delete -f k8s/

# Remove the controller
helm uninstall temporal-worker-controller -n temporal-system

# Delete the whole local cluster
kind delete cluster --name temporal-lab
```

---

## Command cheat sheet

```bash
# Build + load a version
docker build -t my-python-worker:<tag> .
kind load docker-image my-python-worker:<tag> --name temporal-lab

# Deploy / update
kubectl apply -f k8s/

# Status
kubectl get workerdeployment my-python-worker -n default
kubectl get pods -n default -l temporal.io/deployment-name=my-python-worker
kubectl get deployments -n default -l temporal.io/deployment-name=my-python-worker

# Controller logs
kubectl logs -n temporal-system deployments/temporal-worker-controller-manager -f

# Start / inspect workflows (after exporting TEMPORAL_* env vars)
temporal workflow start --type Greeting --task-queue "default/my-python-worker" --input '"Deepika"' --workflow-id greet-1
temporal workflow show  --workflow-id greet-1
```
