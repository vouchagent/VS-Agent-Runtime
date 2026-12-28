# vs-agent-runtime Helm chart

Runs VS Agent Runtime on Kubernetes:

- an **API and console** Deployment: `vsrt serve <app> --host 0.0.0.0 --port 8080`. It runs no handlers.
- a **worker** Deployment: `vsrt worker <app>`. It runs the handlers.
- a Service, an optional Ingress, PodDisruptionBudgets and a ServiceAccount.
- optional worker autoscaling: KEDA on invocations waiting to run, or a CPU HorizontalPodAutoscaler.

The full guide, with the upgrade path, is [docs/deploy.md](../../../docs/deploy.md).

## Before you install

1. Build an image that holds your handlers. See [deploy/example-app](../../example-app).
2. Have a PostgreSQL database. SQLite works on one machine only.
3. Create the Secrets. The chart creates none and holds no secret values.

```
kubectl create namespace vsrt

kubectl -n vsrt create secret generic vsrt-database \
  --from-literal=VSRT_DATABASE_URL='postgresql://user:password@host:5432/dbname'

kubectl -n vsrt create secret generic vsrt-api-tokens --from-file=tokens.json
```

`tokens.json` is the tokens file described in the main README under
"Running it for an organisation". Use `sha256` entries so the file holds no
token.

## Install

```
helm install vsrt deploy/helm/vs-agent-runtime -n vsrt \
  --set image.repository=registry.example.com/my-app \
  --set image.tag=1.0.0 \
  --set app=app:rt
```

## Values

| Value | Default | Meaning |
|---|---|---|
| `image.repository`, `image.tag` | runtime image, chart `appVersion` | Your application image. |
| `app` | `app:rt` | The application as `module:attribute`. |
| `database.existingSecret`, `database.key` | `vsrt-database`, `VSRT_DATABASE_URL` | Secret with the database address. |
| `database.poolSize` | empty (runtime default 10) | `VSRT_POOL_SIZE` for every pod. |
| `auth.tokensFile.existingSecret`, `.key` | `vsrt-api-tokens`, `tokens.json` | Secret mounted as the tokens file (`VSRT_API_TOKENS_FILE`). |
| `auth.token.existingSecret`, `.key` | empty, `VSRT_API_TOKEN` | Or one administrator token from a Secret. |
| `env`, `envFrom` | empty | Environment for the API and the workers. |
| `api.replicas` | `2` | API pods. |
| `api.extraArgs`, `api.env`, `api.resources` | | More arguments, environment and resources for the API. |
| `worker.replicas` | `2` | Worker pods. Ignored when autoscaling is on. |
| `worker.concurrency` | `20` | Invocations one worker runs at once. |
| `worker.extraArgs`, `worker.env`, `worker.resources` | | More arguments, environment and resources for the workers. |
| `worker.healthPort`, `worker.livenessProbe` | `8081` | Port the worker answers on while it is running, and the probe that uses it. `0` leaves both out. |
| `api.terminationGracePeriodSeconds`, `worker.terminationGracePeriodSeconds` | `30` | Time a stopping pod gets. |
| `service.type`, `service.port` | `ClusterIP`, `80` | The API service. |
| `ingress.*` | off | Ingress for the console and API. Set `ingress.tls`. |
| `autoscaling.keda.*` | off | Scale workers on invocations waiting to run. |
| `autoscaling.hpa.*` | off | Scale workers on CPU. |
| `api.podDisruptionBudget`, `worker.podDisruptionBudget` | on, `maxUnavailable: 1` | Limits on voluntary disruption. |
| `podSecurityContext`, `securityContext` | non-root 10001, read-only root, no privilege escalation, all capabilities dropped | Applied to every pod. |
| `extraVolumes`, `extraVolumeMounts` | empty | More volumes for every pod. |

`values.yaml` documents every value.

## Autoscaling with KEDA

Needs [KEDA](https://keda.sh) in the cluster. The chart creates a
`ScaledObject` with the `metrics-api` scaler and a `TriggerAuthentication`.
KEDA calls `GET /v1/counts` on the API service with a bearer token and reads
the `ready` count.

```
kubectl -n vsrt create secret generic vsrt-keda-token --from-literal=token='<a viewer token>'

helm upgrade vsrt deploy/helm/vs-agent-runtime -n vsrt --reuse-values \
  --set autoscaling.keda.enabled=true \
  --set autoscaling.keda.tokenSecret.name=vsrt-keda-token \
  --set autoscaling.keda.maxReplicas=10
```

- The Secret holds the token itself. The tokens file needs a matching entry
  with the `viewer` role.
- KEDA reads `due` from `/v1/counts`: the invocations waiting for a worker
  right now. Delayed starts and retries that are backing off are left out.
- `targetReady` is the number of waiting invocations per worker pod that
  KEDA aims for.
- Keep `minReplicas` at 1 or more. Workers are what notice timers and
  delayed starts that fall due.
- If a NetworkPolicy guards the namespace, let the KEDA operator reach the
  API service.

## Autoscaling on CPU

Without KEDA, `autoscaling.hpa.enabled=true` creates a plain
HorizontalPodAutoscaler for the workers. It needs metrics-server and a CPU
request on the workers. Turn on only one of the two kinds.

## What the chart does not do

- It does not create a database or any Secret.
- Workers have no probes: `vsrt worker` serves no HTTP.
- It does not schedule `vsrt purge`. Run that yourself, for example from a CronJob.
