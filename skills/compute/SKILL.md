---
name: compute
description: Run compute jobs (training, eval, sweeps, data processing, GPU work) through the compute scheduler (the `compute` CLI), which places them on the user's machines and clusters. Use when the user asks to run something through compute (or the scheduler); otherwise builds and jobs run locally as usual. When they do ask, use it instead of hand-written sbatch scripts.
---

# compute: the job scheduler (API v1)

A daemon (`computed`) places each job, described as JSON, on the backend that can start it
soonest (machines it reaches directly, Slurm clusters, paid clouds), runs it, and keeps its logs
and outputs. Which backends exist and what they allow comes from the network
(`compute backends`), not from this file. `compute api GET /v1/` lists API `changes`, newest first.

Use compute when the user asks for it; otherwise run work where you are. If the work can't run
there (it needs a GPU, say), ask before submitting it.

## Setup

The `compute` CLI reads `~/.config/compute/client.env` (or `$COMPUTE_CLIENT_CONFIG`); environment
variables of the same names override it:

```bash
COMPUTE_URL=http://<coordinator>:8765       # required; never guess it, ask the user
COMPUTE_KEY=$HOME/.ssh/id_ed25519.pub       # an SSH key in the daemon's allowed_signers
```

`COMPUTE_URL` may also be the public `https://<host>/api` URL behind Cloudflare, which refuses
bodies over 100 MB (HTTP 413): upload big snapshots or datasets from the private address.

- Not on `PATH`? Try `~/.local/bin/compute` (Windows: `%LOCALAPPDATA%\compute\bin\compute.exe`).
  Not installed? Ask the user to run the network's install command
  (`curl -fsSL <address>/v1/install | sh`); don't build it.
- It signs in with the SSH key by itself (sessions last 12 h).
- `compute <command> --help` for options; `compute api METHOD PATH [BODY]` (inline JSON, a file
  or `-`) for anything without a command.
- **It updates itself and this skill**: after `compute: updated to ...`, read this skill again.
- In a Rex terminal, `compute submit` opens a live monitor beside you (`--no-watch` skips it).

## 1. Look before choosing resources

```bash
compute backends            # one line per backend
compute backends <name>     # hardware, live availability, restrictions (JSON)
compute whoami              # backends, limits and secrets your key may use; a guest's restrictions
```

Pick `cpus`, `mem_gb`, `gpus` and `time` within each backend's restrictions (a Slurm backend
may tie memory to CPUs, so more memory means more CPUs).

**Always set `mem_gb` and `disk_gb`**, sized from what the job really uses (an earlier run's
`rss_mb` and `disk_free_gb` metrics): running out of either is the usual reason a job dies hours in.

- `mem_gb`: peak RAM plus ~25% (default 4 GB, rarely right). Over it the job is killed. On a Mac,
  containers share the Docker VM's memory, which can be much less than the host's.
- `disk_gb`: everything the job writes (outputs, checkpoints, caches, unpacked data) plus
  headroom. The runner fails fast if that much isn't free; hosts and cloud instances are chosen
  to have it.

## 2. The code (a snapshot)

With no `snapshot` (or `"snapshot": "auto"`), `compute submit` uploads the repo you're in (git
or jj): tracked files plus untracked ones that aren't gitignored, at most 2 GiB. `--rev <rev>`
uploads a commit instead; `compute snapshot` uploads without submitting and prints the id, for
jobs that must share exactly the same code. Keep data and checkpoints out (gitignored); jobs read
data from datasets (3b). With a `pyproject.toml`, `uv sync` runs once per backend for native jobs;
commands use `uv run ...`.

## 3. Submit

Pass the JSON through a **quoted heredoc** (`<<'EOF'`) so quotes and `$` reach the job unchanged
(PowerShell: write a file and pass its path):

```bash
compute submit --dry-run - <<'EOF'     # placement and cost only; then the same without --dry-run
{
  "title": "Eval checkpoint 40k on held-out set",
  "description": "Checks whether the lr-warmup change fixed the eval regression seen in run 17.",
  "command": "uv run python eval.py --ckpt ckpts/40k --out \"$JOB_OUTPUT_DIR\"",
  "resources": {"cpus": 8, "mem_gb": 32, "disk_gb": 50, "gpus": 1, "time": "2h"},
  "secrets": ["wandb"],
  "env": {"WANDB_PROJECT": "evals"},
  "retries": 1,
  "idempotency_key": "eval-40k-2026-11-23"
}
EOF
```

It prints the backend, why, and the estimated start, finish and cost (`--json`: the whole
response, with `per_backend`).

- **Required:** `title` (≤ 80 chars: *what* it is), `description` (≤ 500: *why* it runs and what
  it belongs to), `command`, `resources.time` (`"30m"`, `"1h30m"`, `"1d"`; a job with
  `max_cost_usd` may omit it and then runs only on paid backends for as long as that buys).
- **resources:** `cpus` (1), `mem_gb` (4), `disk_gb`, `gpus` (0), `gpu_type` (a type a backend
  reports; null: any), `nodes` (3e), `regions` (3d).
- **Placement:** `backends` (allowlist), `os` (`"mac"`/`"linux"`), `priority` (higher first).
- **Arrays:** `"array": {"count": 100}`; `{index}` in `command` and `$ARRAY_INDEX` give the index.
- `retries` (default 1) requeues a *lost* job (host vanished), not a failed exit code.
- `idempotency_key`: resending it returns the original job. Use one when a retry could duplicate.

In the job: `$JOB_ID`, `$JOB_OUTPUT_DIR` (`/out` in a container), `$JOB_INPUT_DIR` (`/in`),
`$JOB_DATA_DIR` (`/data`), `$JOB_SNAPSHOT_DIR` (`/work`, also the working directory, shared by
every job on that snapshot: write results only to `$JOB_OUTPUT_DIR`), `$ARRAY_INDEX`.

### 3a. Pipelines

Submit every step at once:

```json
{"title": "Train on preprocessed shards", "...": "...",
 "after_ok": [41],
 "inputs": [{"from_job": 41, "glob": "shards/*", "as": "shards"}]}
```

- `after_ok` starts after every listed job succeeded; `after_any` once they all ended.
  `{"array": 7}` means every task of array 7. The job is `waiting` until then.
- `inputs` copies a finished job's outputs (or those matching `glob`) to `$JOB_INPUT_DIR/<as>`,
  and implies `after_ok`.
- A failed, cancelled or lost `after_ok` parent ends the job (and its dependents) as
  `dependency_failed`: resubmit the parent, then the child.
- On Slurm, a child is submitted at once with `--dependency`, so it ages while the parent runs.

### 3b. Datasets

Named, immutable versions, copied to whichever backend runs the job (copy time counts in
placement) and cached there:

```bash
compute api POST /v1/datasets '{"name":"demos","description":"Teleop demos, v3","source":{"host_path":{"backend":"<name>","path":"/abs/path"}}}'
compute api POST /v1/datasets '{"name":"shards","source":{"job_outputs":{"job":41,"glob":"shards/*"}}}'
compute api POST /v1/datasets '{"name":"bench","source":{"hf":{"repo":"org/name","repo_type":"dataset","revision":"main"}}}'
compute api POST /v1/datasets '{"name":"raw","source":{"rclone":{"remote":"gdrive:datasets/raw"}}}'
compute dataset-upload demos data/demos --description "Teleop demos, v3"   # from here
compute datasets [name]     # versions and where copies are
```

Use with `"datasets": ["demos", "bench@3f2a"]` (bare name: latest), read-only at
`$JOB_DATA_DIR/<name>`. Private Hugging Face repos take `"secret": "<secret with HF_TOKEN>"`.
Registering identical content returns the existing version.

### 3c. Containers

`"container": {"image": "python:3.12-slim"}` runs the command in that image (Docker; Apptainer
on Slurm, GPUs passed through; see `runtimes` in `compute backends`). Code still comes from the
snapshot at `/work`; put system libraries, CUDA and the Python environment in the image. Linux
only, so not with `os: "mac"`.

`"container": {"build": "docker/train.Dockerfile"}` builds from a Dockerfile in the snapshot
(context: its directory, or `"context"`), tagged by content so unchanged images are reused; the
job stays `queued` during the build. With a registry (`compute api GET /v1/images` shows
`registry`) the image is pushed and runs anywhere; without one (and always for guests) it is
built on the host that runs the job, or on the job's own cloud instance where it has Docker
(Lambda), billed and rebuilt per instance.

**Images are public**: registry builds go to a public package and nothing logs in to pull, so
every image (and its `FROM`) must be fit to publish. No tokens, keys, `.env` files, private data,
unreleased weights or proprietary code; no secrets in `ARG`/`ENV`/`RUN`; copy only dependency
files (`pyproject.toml`, `uv.lock`), with a `.dockerignore` excluding `.env*`, keys, `data/`,
`.git`. Credentials come at run time through `secrets` (section 6).

A build fails the job with a reason starting `build_failed:`; `build_failed: not_public:` comes
with a settings link only the user can act on (once per package): show it, wait, resubmit.
Builds: `compute api GET /v1/images`, logs: `compute api GET '/v1/images/<key>/logs?offset=0'`.

### 3d. Paid cloud backends

Backends with `"paid": true` take only jobs with `max_cost_usd` that run in a container (theirs
or the backend's default image). All running instances together may cost at most `hourly_usd`
per hour (`compute budget`); the owner may also cap your key per backend in $/h and per month
(`compute whoami` → `limits`). A job that would pass a limit waits, and its reason names it.
Monthly caps count placed and running jobs at their full time limit; no cap stops a running job.

1. `compute submit --dry-run` with `"max_cost_usd": 5`: returns `quote_id`, `backend`,
   `estimated_cost_usd` (null if a free backend wins), `cheapest_paid_option`, the budget.
2. **Tell the user the backend and estimated cost and wait for their go-ahead.**
3. Submit the same request with `"quote_id"` added within 15 minutes (else `quote_mismatch` /
   `quote_expired`).

- The quote picks the cheapest GPU type in stock across paid backends. Pin with
  `"backends": ["lambda"]`, `resources.gpu_type`, or `resources.regions` (any of RunPod data
  centres like `"US-CA-2"` and Lambda regions like `"us-west-1"`; `compute backends <name>` →
  `availability.gpu_stock` shows where each type is in stock).
- **Scarce GPUs:** a waiting job is placed the moment its GPU comes into stock; compute polls
  RunPod and Lambda as fast as their rate limits allow (the reason says how often). Don't launch
  instances by hand to get one faster. If the reason says the GPU is in stock but not with as
  many vCPUs or as much memory per GPU, lower `cpus` or `mem_gb`.
- RunPod also rents CPU pods (`"gpus": 0`, one node, `disk_gb` ≤ 15), only for jobs whose
  `backends` names it.
- When the job ends, its log and the outputs matching `keep_outputs` (default all; set e.g.
  `"checkpoints/final/**"` for big runs) are copied to the coordinator, then the instance is
  deleted. `compute job <id>` shows `usd_per_hour` and `cost_usd`.
- Instances are named `compute-<job id>-<hex>`; keys in the backend's `authorized_keys` can ssh
  in while it runs (Lambda: `ubuntu@<ip>`), job files under `~/compute`.

**GPU watches** (owner keys) act when a GPU comes into stock, with or without a job.
**Ask the user before a hold or deploy watch**, naming the GPU, price cap and idle time:

```bash
compute gpu-watch '{"gpu_type": "H100", "gpus": 2, "action": "notify"}' --wait   # returns when seen
compute gpu-watch '{"gpu_type": "H100", "gpus": 2, "action": "hold", "max_usd_per_hour": 10, "hold_for": "1h"}'
compute gpu-watch watch.json   # {"action": "deploy", "max_usd_per_hour": 10, "job": {<job request>}}
compute gpu-watches [id] [--all] [--wait]
compute gpu-watch-cancel <id>  # releases a held machine
```

`notify` records sightings; `hold` rents the machine at once and keeps it (billing, counted
against `hourly_usd`) up to `hold_for` for your next job that fits, which then starts with no
capacity wait or boot; `deploy` rents it and runs `job` on it (snapshot `"auto"` uploads the repo).
Optional: `backends` (default RunPod and Lambda), `cpus`, `mem_gb`, `disk_gb`, `regions`,
`count` (machines to rent, default 1), `expires` (default `7d`), `image` (RunPod holds: only jobs
with this image can take the pod).

**Adopt** a run someone launched straight through RunPod or Lambda (owner keys): it becomes a
running job whose log is tailed and cost counted; when `running_while` stops succeeding, `log`
and `outputs` are copied off and the instance is terminated. The coordinator's ssh key must be on
the instance (the error names it).

```bash
compute adopt '{"backend": "lambda", "instance_id": "<id>", "title": "train run", "running_while": "pgrep -f train.py", "log": "~/train.log", "outputs": "~/out"}'
```

Optional: `exit_code_file` (else an ended run counts as succeeded), `"terminate": false`,
`time`, `max_cost_usd`, `gpus`. Cancelling the job terminates the instance.

Several runs on one instance (say two 4-GPU runs on an 8-GPU box): adopt each with `gpus`, the
`nvidia-smi` indices it uses (`"gpus": [0, 1, 2, 3]`, then `[4, 5, 6, 7]`). Each job then counts
its share of the GPUs, CPUs, memory and price, the fleet shows only its own GPUs, and the
instance is torn down only when the last run ends (or the last job is cancelled; cancelling one
of several only stops following it). An adopted job already counting the whole instance gets its
GPUs with `compute edit <id> '{"adopted": {"gpus": [0, 1, 2, 3]}}'`.

### 3e. Multi-node jobs

`"resources": {"nodes": 2, "gpus": 8, ...}` asks for 2 nodes of 8 GPUs (cpus, mem_gb, gpus per
node) on one backend whose `max_nodes` allows it, with `container`. Each node gets `NNODES`,
`NODE_RANK`, `GPUS_PER_NODE`, `MASTER_ADDR`, `MASTER_PORT`:

```bash
torchrun --nnodes=$NNODES --node_rank=$NODE_RANK --nproc_per_node=$GPUS_PER_NODE \
  --master_addr=$MASTER_ADDR --master_port=$MASTER_PORT train.py
```

Node 0's log is the job's; others are in `$JOB_OUTPUT_DIR/nodes/<rank>/log`. One node failing
stops the job.

## 4. Report to the user

From the submit response, tell the user where the job runs and why, the estimated start and
finish (`estimated_start_source`: `now`, `slurm`, `daemon`, `provider` or `dependencies`), the
cost on a paid backend, and on Slurm its queue position (`compute backends <name>`: `my_pending`,
`next_gpu_free_estimate`). For a `waiting` job these are a preview. Update the estimate once the
log shows a real rate.

## 5. Wait, read logs, fetch outputs

```bash
compute wait 42 --until running --timeout 600   # blocks instead of polling (exit 2: timed out)
compute wait 42 --timeout 900                    # until done
compute logs 42 [--tail 20000] [-f]
compute metrics 42                               # memory vs mem_gb, GPUs, free disk; warns near limits
compute outputs 42 --list --glob 'metrics/*'
compute outputs 42 --glob 'metrics/*.json' -o results/42
compute jobs --state running,pending,queued,waiting   # also -q <text>, --array 7, --json
compute api GET '/v1/jobs?limit=1000&before=812'      # page back by the smallest id seen
compute job 42 [-v]                              # state, reason, times, cost; -v: command, env, snapshot
compute edit 42 '{"resources": {"gpu_type": "H100"}}' # a waiting/queued job (--array: all tasks)
compute edit 42 '{"resources": {"time": "6h"}}'       # a running job's whole time limit
compute cancel 42 [--array]
compute delete-outputs 42                        # free a finished job's disk
```

- Run `compute wait` in the background with `--timeout` to watch a long job while you work.
- Globs: `*` also matches `/`; letters, digits and `_ . * ? / - [ ]`. Nothing matched: 404
  `no_outputs`; already deleted: 410 `outputs_deleted`.
- Local and Slurm outputs are deleted after `keep_outputs_days` (default 7; the log stays) unless
  a waiting job needs them. Fetch what you need into the project (a gitignored dir, never `~`),
  then delete big ones.
- End states: `succeeded`, `failed` (`exit_code`, `reason`), `cancelled` (reason says by whom),
  `timeout`, `lost`, `dependency_failed`. `staging_failed:` means code, datasets, inputs or
  `uv sync` couldn't be set up; `build_failed:` the image build. Fix and resubmit.

**Check every failure for out-of-memory and out-of-disk first:**

- Memory: reason `out of memory:` or exit 137, or `Killed` / `CUDA out of memory` /
  `MemoryError` in the log. Raise `mem_gb` (GPU memory: smaller batch or bigger GPU).
- Disk: reason `out of disk:` / `not enough disk:`, or `No space left on device` /
  `Disk quota exceeded` in the log. Raise `disk_gb` or write less (`keep_outputs`).

## 6. Secrets

Name secrets, never inline them: `"secrets": ["wandb", "hf"]`, never a token in `env` or
`command`. Values are injected at run time and redacted from logs. Secrets are per key: a name
means your key's own secret, else one the owner shared with it; `secret_missing` means you have
none of that name. `compute secrets` lists names only.

On `secret_missing`, ask the user for the value; don't go looking. Set one only with a value the
user gave you and asked you to store, on stdin:

```bash
compute api PUT /v1/secrets/wandb - <<'EOF'
{"env": {"WANDB_API_KEY": "..."}}
EOF
```

## 7. Report problems with compute itself

File a report when compute (daemon, API or this skill) is wrong: an `internal` error or other
5xx that repeats after one retry; a response that contradicts this skill or a hint that doesn't
work; a job in an impossible state (running far past its limit, `lost` while the backend runs
it, outputs missing after success); a gap here that made you guess. Not for the user's code
failing, queue waits, `over_budget`, or refusals the hint or guest rules explain.

Check `compute reports` first; one report per problem. Give what you did, the exact request,
what came back (status, code, message), what you expected, and when. **Never include a token,
session, secret value or private key.**

```bash
compute report --title "wait returns 500 for array task 812" --job 812 - <<'TXT'
Doing: waiting for job 812 (array task) with GET /v1/jobs/812/wait?until=done
Got: HTTP 500 {"error":{"code":"internal","message":"..."}} three times, 1 min apart
Expected: the job's state; GET /v1/jobs/812 works and says running
When: 2026-11-24 15:40 PT
TXT
compute reports 7 --wait    # in the background: returns when closed, with resolution and note
```

`--kind`: `bug` (default), `docs` or `feature`; `--job` must be yours; 30 reports a day per key.
Tell the user the report's id, and when it closes its `resolution` (`fixed`, `wont_fix`,
`duplicate`, `not_a_bug`) and note. If fixed, retry (a skill fix arrives with the CLI: run
`compute update` and reread this skill). Earlier sessions' reports: `compute reports --all`.

## Errors

`compute: <code> (<status>): <message>` then `hint: ...` (API: `{"error": {"code", "message",
"hint"}}`). Follow the hint.

- `unplaceable`: no backend can ever run it as asked; change the request. Never add
  `max_cost_usd` to get past it without asking the user.
- `over_budget`: its rate alone is over the hourly cloud limit. Tell the user.
- `quote_required` / `quote_expired` / `quote_mismatch`: dry-run again and submit exactly that.
- `bad_request`, `snapshot_missing`, `dataset_missing`, `secret_missing`: fix as the hint says.
- `unauthorized`: `compute login`; if the key isn't allowed, tell the user.
- A Cloudflare 429 page on login: wait a minute and retry.
- `backend_not_allowed` (403): drop that backend, or the user asks the owner.
- `guest_sandbox`, `not_yours`, `forbidden` (403): past what a guest key may do; tell the user.
- `disk_full` (507): the coordinator is short of disk; upload less or ask the owner.
- `internal` (500): retry once, then report it (section 7) and tell the user.

## Without the CLI

The same API answers over HTTP at `$COMPUTE_URL/v1/...`: sign a challenge with the SSH key, then
send the session as a bearer token.

```bash
nonce=$(curl -fsS -X POST "$COMPUTE_URL/v1/auth/challenge" | jq -r .nonce)
sig=$(printf %s "$nonce" | ssh-keygen -Y sign -n compute -f ~/.ssh/id_ed25519)
jq -n --arg n "$nonce" --arg s "$sig" --rawfile k ~/.ssh/id_ed25519.pub '{nonce:$n, signature:$s, public_key:$k}' \
  | curl -fsS --json @- "$COMPUTE_URL/v1/auth/token" | jq -r .token > ~/.config/compute/session
curl -sS --fail-with-body -H "Authorization: Bearer $(cat ~/.config/compute/session)" "$COMPUTE_URL/v1/backends"
```

Snapshots are a `zstd` tar of the repo's files (`POST /v1/snapshots`,
`Content-Type: application/zstd`); outputs come back the same way.
