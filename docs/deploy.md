# Deploying on Kubernetes

This guide covers the container image, the Helm chart, the secrets, TLS,
autoscaling and upgrades.

You need:

- a Kubernetes cluster, version 1.25 or later, and Helm 3 or later
- a PostgreSQL database the cluster can reach
- a container registry for your application image

Use PostgreSQL. SQLite keeps its data in one file on one machine, so it
cannot serve several pods.

## What runs

| Part | Command | Purpose |
|---|---|---|
| API and console | `vsrt serve app:rt --host 0.0.0.0 --port 8080` | The HTTP API and the console. Runs no handlers. |
| Workers | `vsrt worker app:rt` | Run the handlers. Start as many as you need. |

Both read and write the same database. No pod keeps state of its own.

## Build your application image

The runtime image contains the `vsrt` command, the PostgreSQL driver and the
HTTP API. It contains no handlers. Build your own image from it and copy
your application module in.

Your module exposes a `Runtime` that takes its address from the environment.
[deploy/example-app/app.py](../deploy/example-app/app.py):

```python
import os

from vsruntime import Runtime

rt = Runtime(os.environ["VSRT_DATABASE_URL"])
greetings = rt.service("greetings")


def compose(name):
    return f"Hello, {name}"


@greetings.handler()
async def hello(ctx, name):
    text = await ctx.step("compose", compose, name)
    return {"greeting": text}
```

[deploy/example-app/Dockerfile](../deploy/example-app/Dockerfile):

```dockerfile
FROM ghcr.io/vouchagent/vs-agent-runtime:0.1.0

# If your handlers need other packages:
#   USER root
#   COPY requirements.txt /tmp/requirements.txt
#   RUN pip install --no-cache-dir -r /tmp/requirements.txt
#   USER 10001:10001

COPY app.py /app/app.py
```

Build and push it:

```
docker build -t registry.example.com/my-app:1.0.0 .
docker push registry.example.com/my-app:1.0.0
```

Facts about the runtime image:

- The entrypoint is `vsrt`. The working directory is `/app`, and
  `vsrt worker app:rt` imports `app` from there.
- It runs as user `10001`, not root. Nothing in it needs a writable root
  filesystem.
- It stops cleanly on `SIGTERM`. See [Stopping pods](#stopping-pods).
- You can also build the runtime image yourself from the repository root:
  `docker build -t vs-agent-runtime:dev .`

Try your image on one machine before you deploy it. This uses SQLite in a
temporary directory and runs handlers in the API process:

```
docker run --rm --read-only --tmpfs /data:uid=10001,gid=10001 \
  -p 127.0.0.1:8080:8080 \
  -e VSRT_DATABASE_URL=sqlite:////data/runs.db \
  -e VSRT_API_TOKEN='<a long random token>' \
  registry.example.com/my-app:1.0.0 serve app:rt --worker --host 0.0.0.0

curl http://127.0.0.1:8080/ready
curl -X POST -H 'Authorization: Bearer <the token>' -d '"Ada"' \
  'http://127.0.0.1:8080/v1/invoke/greetings/hello?wait=10'
```

## Secrets

The chart creates no Secret and its values hold no secret. Create these in
the namespace before you install.

**The database address.** Required.

```
kubectl create namespace vsrt

kubectl -n vsrt create secret generic vsrt-database \
  --from-literal=VSRT_DATABASE_URL='postgresql://user:password@host:5432/dbname'
```

**The API tokens.** Required. Write a tokens file as described in
[Running it for an organisation](../README.md#running-it-for-an-organisation).
Give each person or system its own entry and role. Use `sha256` entries so
the file holds no token:

```
python -c "import secrets; print(secrets.token_urlsafe(32))"            # make a token
python -c "import hashlib, sys; print(hashlib.sha256(sys.argv[1].encode()).hexdigest())" '<the token>'
```

```json
{"tokens": [
  {"name": "platform",   "role": "admin",  "sha256": "<hex digest>"},
  {"name": "autoscaler", "role": "viewer", "sha256": "<hex digest>"}
]}
```

```
kubectl -n vsrt create secret generic vsrt-api-tokens --from-file=tokens.json
```

The chart mounts this Secret as a file and passes its path in
`VSRT_API_TOKENS_FILE`. The API reads the file when it starts. After you
change the Secret, restart the API pods:

```
kubectl -n vsrt rollout restart deployment/vsrt-vs-agent-runtime-api
```

If you want only one administrator token, put it in a Secret instead and set
`auth.token.existingSecret` to its name and `auth.tokensFile.existingSecret`
to `""`. The chart passes it in `VSRT_API_TOKEN`.

**The autoscaler's token.** Needed only for KEDA. See [Autoscaling](#autoscaling).

Anything else your handlers need, such as model provider keys, goes in your
own Secrets. Pass them with `env` (using `valueFrom`) or `envFrom`.

## Install the chart

```
helm install vsrt deploy/helm/vs-agent-runtime -n vsrt \
  --set image.repository=registry.example.com/my-app \
  --set image.tag=1.0.0 \
  --set app=app:rt
```

Or keep your settings in a file:

```yaml
# my-values.yaml
image:
  repository: registry.example.com/my-app
  tag: "1.0.0"
app: "app:rt"
api:
  replicas: 2
worker:
  replicas: 3
  concurrency: 20
database:
  existingSecret: vsrt-database
auth:
  tokensFile:
    existingSecret: vsrt-api-tokens
```

```
helm install vsrt deploy/helm/vs-agent-runtime -n vsrt -f my-values.yaml
```

Check it:

```
kubectl -n vsrt rollout status deployment/vsrt-vs-agent-runtime-api
kubectl -n vsrt rollout status deployment/vsrt-vs-agent-runtime-worker
kubectl -n vsrt port-forward service/vsrt-vs-agent-runtime-api 8080:80
curl http://127.0.0.1:8080/ready
```

The API pods have a liveness probe on `/health` and a readiness probe on
`/ready`. `/ready` answers 503 when the database cannot be reached, so a pod
that has lost the database gets no traffic. Workers serve no HTTP and have no
probes.

Every pod runs as a non-root user with a read-only root filesystem, no
privilege escalation and all capabilities dropped. `/tmp` is a writable
empty directory.

### Database connections

Each pod is one process. Each process keeps at most `VSRT_POOL_SIZE`
PostgreSQL connections open. The default is 10. Set it with
`database.poolSize`.

Keep this below the server's connection limit:

```
(API pods + the most worker pods you allow) x pool size
```

With 2 API pods, up to 10 workers and the default pool size, that is 120
connections. During a rollout old and new pods run together, so leave room
for the surge. If you need more pods than the server allows, lower the pool
size or put a connection pooler in front of PostgreSQL.

## Expose the console behind TLS

The console and the API are the same service. Callers send their token in a
header on every request, so never expose it over plain HTTP.

The service is `ClusterIP` by default. For access from your own machine, use
`kubectl port-forward` as shown above. For access by others, turn on the
Ingress with TLS:

```yaml
ingress:
  enabled: true
  className: nginx
  annotations:
    cert-manager.io/cluster-issuer: letsencrypt     # if you use cert-manager
  hosts:
    - host: vsrt.example.com
      paths:
        - path: /
          pathType: Prefix
  tls:
    - secretName: vsrt-tls
      hosts:
        - vsrt.example.com
```

The TLS certificate comes from the Secret named in `tls`. Create it yourself
or let cert-manager do it. The chart does not create certificates.

Some things to decide:

- The console page itself is served without a token. Every call it makes
  needs one. If only your staff should reach it, restrict the Ingress by
  network or put it behind your single sign-on proxy.
- `GET /v1/invocations/{id}?wait=` and `POST /v1/invoke/...?wait=` hold a
  request open. Set your Ingress controller's read timeout above the longest
  wait you use.
- `/metrics` needs a token. Give your metrics scraper a `viewer` token.

## Autoscaling

Autoscaling applies to the workers. It is off by default. There are two
kinds. Turn on one.

### On invocations waiting to run (KEDA)

This needs [KEDA](https://keda.sh) installed in the cluster. The chart
creates a KEDA `ScaledObject` that uses the `metrics-api` scaler, and a
`TriggerAuthentication` for the token.

How it works: KEDA calls `GET /v1/counts` on the API service. The answer
looks like `{"counts": {"ready": 12, "running": 3}}`. KEDA reads the `ready`
number and sets the number of worker pods so that each has about
`targetReady` invocations waiting.

1. Add a `viewer` entry for the autoscaler to the tokens file, and restart
   the API pods.
2. Put the token itself in a Secret. KEDA has to send the token, so this
   Secret holds the token, not its digest:

   ```
   kubectl -n vsrt create secret generic vsrt-keda-token --from-literal=token='<the token>'
   ```

3. Turn it on:

   ```yaml
   autoscaling:
     keda:
       enabled: true
       minReplicas: 1
       maxReplicas: 10
       targetReady: 20
       tokenSecret:
         name: vsrt-keda-token
         key: token
   ```

Things to know:

- **KEDA reads `due`.** `/v1/counts` answers with every status (zero when
  nothing has it) and with `due`: the invocations that are waiting for a
  worker right now. The chart's default `valueLocation` is `due`.
- **Keep at least one worker.** Workers are what notice timers, delayed
  starts and retries that fall due. With no worker running, such work does
  not become `ready`, so KEDA would never start one. The default
  `minReplicas` is 1.
- **`due` leaves out delayed starts and retries that are backing off**,
  which more workers would not speed up. It still includes work held by a
  limit. If you use limits heavily, set `maxReplicas` with that in mind.
- **Set `targetReady` near `worker.concurrency`.** One worker runs up to
  `concurrency` invocations at once.
- **Count the connections.** `maxReplicas` is the number to use in the
  connection sum above.
- **KEDA must reach the API service.** KEDA calls it from its own
  namespace. If a NetworkPolicy guards your namespace, allow the KEDA
  operator in.
- **If the API is down, KEDA has no number.** It then leaves the workers as
  they are. Set `autoscaling.keda.fallback` if you want a fixed number of
  workers in that case.

Scaling down stops worker pods. A stopping worker hands its work back and
another worker carries on. No finished step runs twice.

### On CPU (plain HorizontalPodAutoscaler)

If KEDA is not installed, the chart can create a standard
HorizontalPodAutoscaler. It needs metrics-server and a CPU request on the
workers, which the default values set.

```yaml
autoscaling:
  hpa:
    enabled: true
    minReplicas: 2
    maxReplicas: 10
    targetCPUUtilizationPercentage: 70
```

CPU is a weak signal here. A worker that waits on a model or another service
uses little CPU while a queue builds up. Prefer KEDA when you can.

## Stopping pods

A worker that stops cleanly hands its work back at once, and another worker
carries on. A worker that is killed loses nothing either, but its work waits
until its lease runs out (30 seconds by default, `--lease`) before another
worker takes it over.

`vsrt worker` stops cleanly on `SIGTERM`, which is what Kubernetes sends, and
on `SIGINT`. Nothing has to be set for this.

The chart also gives each worker a liveness probe. The worker answers on
`worker.healthPort` (8081) while its loop is running, so a worker that has
stopped taking work is restarted.

`terminationGracePeriodSeconds` is 30 for both Deployments. A worker needs
only a moment to hand work back. A step that is running when the worker
stops is interrupted, as it would be in a crash. The README section on
[failures](../README.md#failures) says what the runtime does with such a
step. `vsrt serve` stops cleanly on either signal and lets requests in flight
finish within the grace period.

PodDisruptionBudgets allow one API pod and one worker pod to be unavailable
at a time during node drains.

## Upgrading

There are two kinds of upgrade. A new version of the runtime may change the
database tables. A new version of your handlers may affect invocations that
are in flight. One release of your image can do both.

### How the tables are upgraded

- The tables are created and upgraded automatically. The first process that
  opens the database does it, under a lock, so two processes that start
  together do not both do it. There is no separate migration step or job.
- A process running older code than the tables refuses to start.
- Pods that are already running on the old version keep working after the
  tables are upgraded. They cannot start again. If one crashes or is moved
  to another node, its replacement fails to start until it has the new image.

What follows from this:

- Roll every Deployment to the new image in the same release. Do not leave
  the API on the old version and the workers on the new one, or the reverse.
  The chart uses one image for both, so `helm upgrade` does this.
- Let the rollout finish promptly. Until it does, old pods have no spare.
- You cannot go back by deploying the old image. The old code will not
  start against upgraded tables. Going back means restoring the database
  backup, which also discards everything done since.

### From 0.1 to 0.2

0.2 adds columns to the invocation and audit tables and four new tables
(schedules, alerts, streamed events, handlers of workers in other languages).
The first 0.2 process to start makes the change; it takes a moment on a small
table and holds a lock on `vsrt_invocations` while it adds two columns, so
start it at a quiet time on a large one. Invocations written by 0.1 are in
the namespace `default` and carry on unchanged.

- `/v1/counts` now lists every status, with zero where nothing has it, and
  adds `due`. If you scale on `[counts.ready,!0].0`, it still works; the
  chart now uses `due`.
- `vsrt worker` handles `SIGTERM`. A `STOPSIGNAL SIGINT` or a `preStop` hook
  you added for 0.1 is no longer needed.
- Changes made from Python and the command line are now in the audit trail.
- Turning on encryption later is safe: values written before stay readable,
  and new values are encrypted.

### Steps

1. **Read the changelog** for the runtime version you are moving to.
2. **Check your handler changes.** If a change adds, removes or reorders
   steps before a point that an in-flight invocation may have passed, it
   needs a handler version or `ctx.patched`. Read
   [Changing code that is in flight](../README.md#changing-code-that-is-in-flight).
   Changes inside a step's function need neither.
3. **Check the connection sum.** During the rollout, old and new pods run
   together.
4. **Back up the database.** It is the whole state. Use `pg_dump` or your
   provider's snapshot.
5. **Build and push the new image** under a new tag. Do not reuse a tag.
6. **Upgrade the release:**

   ```
   helm upgrade vsrt deploy/helm/vs-agent-runtime -n vsrt -f my-values.yaml \
     --set image.tag=1.1.0
   ```

   The first new pod upgrades the tables. Old pods keep working until the
   rollout replaces them. Each old worker hands its work back as it stops.
7. **Watch it finish:**

   ```
   kubectl -n vsrt rollout status deployment/vsrt-vs-agent-runtime-api
   kubectl -n vsrt rollout status deployment/vsrt-vs-agent-runtime-worker
   kubectl -n vsrt get pods
   ```

8. **Check the result.** `/ready` reports the schema version of the tables.
   In the console, or with `GET /v1/counts`, look for invocations that have
   failed since the upgrade. An invocation whose code changed without a
   version or a guard fails with the code `non_deterministic`.

### If new pods fail to start

Read the logs of a failing pod: `kubectl -n vsrt logs <pod>`.

- If the application does not import, fix the image and upgrade again. The
  old pods are still running.
- If a pod refuses to start because it is older than the tables, it has the
  wrong image. This happens after a rollback, or when another release shares
  the database and has moved ahead. Deploy the newer image.

`helm rollback` restores the old image. Use it only if the failed upgrade
did not upgrade the tables, which is the case when your own code changed and
the runtime version did not.

### Handler versions and rollouts

During a rolling upgrade, old and new workers run side by side for a short
time. An invocation that started on a handler version carries on only on a
worker that has that version. If no worker has it, the invocation waits
untouched until one does. So keep the old version of a handler in the new
image until no invocation is left on it. `vsrt show <id>` and the console
give an invocation's version.

### Several applications on one database

If more than one release uses the same database, the same rule applies to
all of them. Upgrade the runtime in every one of them in the same window.
Once any of them has upgraded the tables, the others keep running but
cannot restart on the old version.

## Upkeep

Set a retention time (`Runtime(retention=...)`, or per handler) and the
workers remove ended invocations when it has passed. With none set they stay
until you run `vsrt purge --older-than 30`, for example from a Kubernetes
CronJob that uses your image and the same database Secret. The chart does
not create one. `vsrt purge-audit --older-than 400` trims the audit trail.

## Building and publishing the runtime image

The workflow in `.github/workflows/image.yml` builds the runtime image and
the example image and checks the chart on every pull request and every push
to `main`. On a tag that starts with `v` it also pushes the runtime image to
`ghcr.io/vouchagent/vs-agent-runtime`, for `linux/amd64` and `linux/arm64`.
The tag `v1.2.3` gives the image tags `1.2.3`, `1.2` and `latest`.
