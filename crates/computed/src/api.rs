//! The `/v1/` HTTP API.

use crate::auth::Auth;
use crate::backend::Quote;
use crate::config::BackendKind;
use crate::error::{ApiError, ApiResult};
use crate::model::{DepRef, Job, JobRequest, JobSpec, JobState, NewJob};
use crate::scheduler::{Best, Scheduler};
use crate::store::JobFilter;
use async_compression::tokio::bufread::ZstdEncoder;
use axum::body::Body;
use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, FromRequestParts, OriginalUri, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use chrono::{DateTime, NaiveTime, SecondsFormat, TimeZone, Utc};
use chrono_tz::Tz;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio_util::io::ReaderStream;

#[derive(Clone)]
pub struct AppState {
    pub sched: Arc<Scheduler>,
    pub auth: Arc<Auth>,
    pub access: Option<Arc<crate::access::Access>>,
    pub tz: Tz,
    /// `allowed_signers` principals with full access; other keys are guests (empty: none are).
    pub owners: Arc<Vec<String>>,
}

/// The API is served at `/v1` and again at `/api/v1`. On the public hostname, Cloudflare Access
/// guards everything (the dashboard and its `/v1` calls) except `/api`, which SSH-key clients use.
pub fn router(state: AppState) -> Router {
    let api: Router<AppState> = Router::new()
        .route("/v1/", get(root))
        .route("/v1", get(root))
        .route("/v1/auth/challenge", post(challenge))
        .route("/v1/auth/token", post(token))
        .route("/v1/snapshots", post(upload_snapshot).layer(DefaultBodyLimit::disable()))
        .route("/v1/snapshots/{id}", axum::routing::head(head_snapshot))
        .route("/v1/jobs", post(submit).get(list_jobs))
        .route("/v1/jobs/adopt", post(adopt_job))
        .route("/v1/jobs/{id}", get(get_job).patch(edit_job))
        .route("/v1/jobs/{id}/wait", get(wait_job))
        .route("/v1/jobs/{id}/logs", get(job_logs))
        .route("/v1/jobs/{id}/metrics", get(job_metrics))
        .route("/v1/jobs/{id}/outputs", get(job_outputs).delete(delete_outputs))
        .route("/v1/jobs/{id}/outputs/list", get(list_outputs))
        .route("/v1/jobs/{id}/cancel", post(cancel_job))
        .route("/v1/backends", get(list_backends))
        .route("/v1/backends/{name}", get(get_backend))
        .route("/v1/backends/{name}/queue", get(backend_queue))
        .route("/v1/backends/{name}/enable", post(enable_backend))
        .route("/v1/backends/{name}/disable", post(disable_backend))
        .route("/v1/secrets", get(list_secrets))
        .route("/v1/secrets/{name}", put(put_secret).delete(delete_secret))
        .route("/v1/datasets", post(register_dataset).get(list_datasets))
        .route("/v1/datasets/{name}", get(get_dataset))
        .route("/v1/datasets/{name}/upload", put(upload_dataset).layer(DefaultBodyLimit::disable()))
        .route("/v1/datasets/{name}/copies/{backend}", axum::routing::delete(delete_dataset_copy))
        .route("/v1/images", get(list_images))
        .route("/v1/images/{key}/logs", get(image_logs))
        .route("/v1/budget", get(budget))
        .route("/v1/fleet", get(crate::fleet::fleet))
        .route("/v1/whoami", get(whoami))
        .route("/v1/reports", post(file_report).get(list_reports))
        .route("/v1/reports/{id}", get(get_report))
        .route("/v1/reports/{id}/close", post(close_report))
        .route("/v1/reports/{id}/wait", get(wait_report))
        .route("/v1/watches", post(create_watch).get(list_watches))
        .route("/v1/watches/{id}", get(get_watch))
        .route("/v1/watches/{id}/cancel", post(cancel_watch))
        .route("/v1/watches/{id}/wait", get(wait_watch))
        .route("/v1/users", get(list_users).post(add_user).delete(remove_user))
        .route("/v1/users/access", put(set_user_access))
        .route("/v1/install", get(install_script))
        .route("/v1/install.ps1", get(install_ps1))
        .route("/v1/cli", get(cli_builds))
        .route("/v1/cli/{platform}", get(cli_download))
        .route("/v1/skill", get(guest_skill));
    Router::new()
        .merge(api.clone())
        .nest("/api", api)
        .fallback(crate::ui::serve)
        .with_state(state)
}

// ------------------------------------------------------------------ auth

/// An authenticated request. `fingerprint` is the SSH key that signed an API session, or
/// `cf:<email>` for a dashboard request that passed Cloudflare Access.
pub struct Session {
    pub fingerprint: String,
    /// Who it is: the key's nickname from allowed_signers (else its fingerprint), or the
    /// dashboard user's email.
    pub name: String,
    /// SSH-key sessions have full access; Access (browser) sessions only view and do safe actions.
    pub full: bool,
    /// A key that isn't one of the owners: its jobs are sandboxed and it only sees and uses
    /// what it created.
    pub guest: bool,
}

impl Session {
    fn dashboard(&self) -> bool {
        self.fingerprint.starts_with("cf:")
    }

    /// How this caller is named in records other keys can read (who cancelled a job): a
    /// dashboard login is "<owner> (dashboard)", never its email.
    pub fn public_name(&self) -> String {
        if self.dashboard() { format!("{} (dashboard)", crate::users::owner_name()) } else { self.name.clone() }
    }

    pub fn public_key(&self) -> String {
        if self.dashboard() { "dashboard".into() } else { self.fingerprint.clone() }
    }

    /// Refuses guests.
    pub fn require_not_guest(&self, what: &str) -> ApiResult<()> {
        if !self.guest {
            return Ok(());
        }
        Err(ApiError::new(StatusCode::FORBIDDEN, "forbidden", format!("guest keys can't {what}"), "ask the network's owner"))
    }

    /// Whether this caller may act on (or see the details of) a job: owners any job, guests
    /// only their own.
    pub fn owns_job(&self, j: &Job) -> bool {
        !self.guest || j.key_fingerprint == self.fingerprint
    }

    pub fn require_job(&self, j: &Job) -> ApiResult<()> {
        if self.owns_job(j) {
            return Ok(());
        }
        Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "not_yours",
            format!("job {} isn't yours", j.id),
            "guest keys can read the logs and outputs of, edit, cancel and reuse only their own jobs",
        ))
    }

    /// Owners may use anything; guests what they created (`kind`: snapshot, dataset). Secrets
    /// are per key for everyone: see `secrets.rs`.
    fn may_use(&self, s: &AppState, kind: &str, id: &str) -> ApiResult<bool> {
        Ok(!self.guest || s.sched.store.owns(kind, id, &self.fingerprint)?)
    }

    /// Submitting jobs, uploading code and changing secrets need an SSH-key session.
    pub fn require_full(&self) -> ApiResult<()> {
        if self.full {
            return Ok(());
        }
        Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "the dashboard can view jobs, cancel them and turn backends on or off, nothing more",
            "use an SSH-key session (the compute skill) for this",
        ))
    }
}

const ACCESS_HEADER: &str = "cf-access-jwt-assertion";

impl FromRequestParts<AppState> for Session {
    type Rejection = ApiError;
    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let bearer = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        if let Some(bearer) = bearer {
            return match state.auth.session(bearer.trim())? {
                Some((fingerprint, name)) => {
                    let guest = !state.owners.is_empty() && !state.owners.contains(&name);
                    Ok(Session { fingerprint, name, full: true, guest })
                }
                None => Err(ApiError::unauthorized("session expired, unknown, or its key is no longer in allowed_signers")),
            };
        }
        let jwt = parts.headers.get(ACCESS_HEADER).and_then(|v| v.to_str().ok());
        match (jwt, &state.access) {
            (Some(token), Some(access)) => match access.verify(token).await {
                Ok(email) => {
                    same_origin(parts)?;
                    Ok(Session { fingerprint: format!("cf:{email}"), name: email, full: false, guest: false })
                }
                Err(e) => {
                    tracing::warn!("Access token rejected: {e:#}");
                    Err(ApiError::unauthorized(format!("Cloudflare Access login rejected: {e}")))
                }
            },
            _ => Err(ApiError::unauthorized("missing `Authorization: Bearer <session>`")),
        }
    }
}

/// The dashboard is authenticated by Cloudflare's cookie, which a browser attaches to requests
/// other sites make too. So a state-changing request must come from the dashboard's own pages:
/// `Sec-Fetch-Site: same-origin` (every current browser sends it), or for older browsers an
/// `Origin` naming this host.
fn same_origin(parts: &Parts) -> ApiResult<()> {
    if matches!(parts.method, axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS) {
        return Ok(());
    }
    let h = |n: &str| parts.headers.get(n).and_then(|v| v.to_str().ok());
    let ok = match (h("sec-fetch-site"), h(header::ORIGIN.as_str())) {
        (Some(site), _) => site == "same-origin",
        (None, Some(o)) => o.split_once("://").map(|(_, rest)| rest.trim_end_matches('/')) == h(header::HOST.as_str()),
        (None, None) => true,
    };
    if ok {
        return Ok(());
    }
    Err(ApiError::new(StatusCode::FORBIDDEN, "cross_site", "cross-site requests can't change anything", "use the dashboard itself"))
}

async fn whoami(State(s): State<AppState>, sess: Session) -> ApiResult<Json<Value>> {
    let mut v = json!({
        "identity": sess.fingerprint,
        "name": sess.name,
        "scope": if !sess.full { "dashboard" } else if sess.guest { "guest" } else { "full" },
    });
    if sess.full {
        let a = key_access(&s, &sess.fingerprint, sess.guest)?;
        v["backends"] = a["allowed"].clone();
        let allowed: Vec<&str> = a["allowed"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
        v["backends_not_allowed"] =
            s.sched.backends.iter().map(|b| b.name()).filter(|n| !allowed.contains(n)).collect::<Vec<_>>().into();
        v["limits"] = a["limits"].clone();
        // Its own secrets, then those shared with it (its own win on a name clash).
        let mut usable: Vec<String> = s.sched.secrets.list(&sess.fingerprint)?.into_iter().map(|i| i.name).collect();
        for r in s.sched.secrets.shared_with(&s.sched.store, &sess.fingerprint)? {
            if !usable.contains(&r.name) {
                usable.push(r.name);
            }
        }
        v["secrets"] = usable.into();
        if sess.guest {
            v["restrictions"] = GUEST_RESTRICTIONS.into();
        }
    }
    Ok(Json(v))
}

/// What a guest key may not do, for `GET /v1/whoami`. Keep in step with guest/header.md.
const GUEST_RESTRICTIONS: &[&str] = &[
    "jobs need a container: container.image (a public image) or container.build",
    "container.build is built on the job's own Lambda instance, never on the network's machines; each such job builds afresh, and the build time is billed",
    "on the network's own machines a job runs sandboxed: a private copy of the code, and no route to the host, the tailnet or the LAN",
    "one node per job",
    "backends: only those in `backends`, and paid ones within `limits`",
    "secrets: your own and those in `secrets` (shared by the owner: usable, but not replaceable or deletable)",
    "datasets: only your own, from uploads, Hugging Face or your own jobs' outputs (not host directories or the hosts' rclone remotes)",
    "jobs: logs, metrics, outputs, edit, cancel and reuse as inputs only for your own; other jobs show their state, not their command or env",
    "snapshots: only those you uploaded",
    "owner only: turning backends on or off, Slurm queue views, image build logs, closing reports, managing users",
];

/// Changes within v1 that a running agent should know about, newest first.
const CHANGES: &[(&str, &str)] = &[
    ("2026-11-29", "Cloud capacity is polled as fast as each provider's rate limits allow (RunPod: from its RateLimit headers; Lambda: about once a second) while a job waits for it, and the job is placed the moment the GPU is in stock (was: every 2 minutes). Lambda launches try every region with stock. A RunPod job that asks for more CPU or memory per GPU than the machines in stock have says so in its reason. GET /v1/backends/{name} availability.stock_polling: {needs, every_s, polls, last_poll_at}."),
    ("2026-11-29", "POST /v1/jobs/adopt (owner keys) brings a run on a RunPod or Lambda instance launched outside compute under it: {backend, instance_id, title, running_while, log?, outputs?, exit_code_file?, terminate? (default true), time?, max_cost_usd?}. The coordinator's ssh key must be authorized on the instance. The job is running at once: GET /v1/jobs/{id}/logs tails `log`, its cost counts against the budget, and when `running_while` (a shell command on the instance, e.g. \"pgrep -f train.py\") stops succeeding, `outputs` and the log are copied to the coordinator and the instance is terminated. State: by the number in exit_code_file if given, else succeeded. Cancelling it terminates the instance. CLI: compute adopt."),
    ("2026-11-29", "GPU watches (owner keys): POST /v1/watches {gpu_type, gpus, backends?, cpus?, mem_gb?, disk_gb?, regions?, max_usd_per_hour, action, count?, hold_for?, expires?, image?, job?} polls RunPod and Lambda for a GPU and, when it is in stock: action \"notify\" records it (sightings, seen_count, in_stock); \"hold\" rents it at once and keeps it idle for up to hold_for (default 1h) until one of your jobs that fits is placed on it (no capacity wait, no boot); \"deploy\" rents it and runs `job` (a job request, with max_cost_usd) on it. count: machines to rent before the watch is done. Holds bill while idle and count against budget.hourly_usd. GET /v1/watches (?state=all), GET /v1/watches/{id}, POST /v1/watches/{id}/cancel (releases a held machine), GET /v1/watches/{id}/wait?seen=N&timeout=S returns when the GPU is seen more than N times or the watch changes state. CLI: compute gpu-watch, compute gpu-watches, compute gpu-watch-cancel."),
    ("2026-11-29", "GET /v1/jobs/{id} of a cloud job: cost_usd is the cost so far while its instance runs (it was null until the end), and estimated_cost_usd is that plus usd_per_hour up to estimated_finish (the final cost once it ends)."),
    ("2026-11-27", "Temperatures: GET /v1/backends/{name} on a local host has availability.temperature, {cpu_c, cpu_speed_limit_pct, gpus: [{index, temp_c}]} (cpu_c on Linux; macOS has no unprivileged CPU sensor and reports cpu_speed_limit_pct, 100 unless thermal throttling), or null without sensors. GPU samples in GET /v1/jobs/{id}/metrics carry temp_c (from jobs whose runner started after this change)."),
    ("2026-11-27", "A staging job on a cloud backend carries `stage`, what it is doing now: \"asking lambda for H100 (80 GB SXM5) x1\", \"waiting for lambda to assign the GPUs\" (the instance is booting), \"setting up the machine\", \"copying code\"."),
    ("2026-11-27", "resources.regions pins a cloud job to regions or data centres, any of those listed: RunPod data centres (\"US-CA-2\") and Lambda regions (\"us-west-1\"), matched case-insensitively against what each provider reports. Only RunPod and Lambda take such a job; local hosts, Slurm and Modal refuse it. GET /v1/backends/{name} availability.gpu_stock lists, per GPU type in stock, `regions` where it is. PATCH /v1/jobs/{id} can set resources.regions (null clears it)."),
    ("2026-11-26", "PATCH /v1/jobs/{id} on a running job changes its time limit: {\"resources\": {\"time\": \"6h\"}} (the whole limit, from its start), optionally with max_cost_usd. On a paid backend the attempt's cost at the new limit must fit max_cost_usd (422 over_max_cost) and the key's monthly cap (422 over_key_limit). Local hosts, RunPod and Lambda can; Slurm and Modal can't (409 not_editable), nor jobs whose runner started before this change."),
    ("2026-11-26", "Docker containers get /dev/shm of half the job's memory (8 GB when it sets none) instead of Docker's 64 MB, so PyTorch DataLoader workers have room."),
    ("2026-11-26", "resources.time may be left out (or null) on a job with max_cost_usd: it then runs only on paid backends, until it has spent max_cost_usd. Placement works its limit out from the price (boot included) and stores it in resources.time_s; resources show `no_time_limit: true`, and the quote's reason says how long it gets. PATCH /v1/jobs/{id} with resources.time null removes a waiting job's limit."),
    ("2026-11-26", "PATCH /v1/jobs/{id} edits a waiting or queued job: title, description, resources (cpus, mem_gb, gpus, gpu_type, disk_gb, time; send only what changes), backends, priority, max_cost_usd (null clears gpu_type, disk_gb, backends, max_cost_usd). ?array=1 edits every waiting or queued task of an array. The job is checked as a submit is and placed afresh; a job already placed answers 409 not_editable. Owners may edit any job, guests their own. CLI: `compute edit <id> <json>`."),
    ("2026-11-26", "GET /v1/whoami also lists `backends_not_allowed`, `secrets` (names your jobs may use), `secrets_not_allowed`, and for guest keys `restrictions` (what the network refuses them). GET /v1/secrets marks secrets shared with a guest key `shared: true`."),
    ("2026-11-26", "The owner can share secrets with a guest key (Users page, Access: `secrets` in the key's policy). A shared secret is listed by GET /v1/secrets and usable in the key's jobs (`secrets`) and Hugging Face datasets, but only its creator can replace or delete it."),
    ("2026-11-26", "Guest keys may use container.build. A guest's image is built with docker on the job's own cloud instance while it is staged (the build log is in the job's log), never on the network's hosts or in its registry, so such a job runs only on a paid backend whose instances run Docker (Lambda), within the key's limits. Every job builds its image afresh on its new instance. Cloud backends with Docker also run any job built without a registry this way."),
    ("2026-11-26", "The `compute` CLI is served by the network: GET /v1/cli lists its version and per-platform builds (darwin-arm64, linux-x86_64, linux-arm64, windows-x86_64: url, sha256, size), GET /v1/cli/{platform} downloads one, both without signing in. GET /v1/ has `cli_version`. The install command (`curl -fsSL $COMPUTE_URL/v1/install | sh`, or `irm $COMPUTE_URL/v1/install.ps1 | iex` on Windows) installs the CLI and runs `compute setup`; the CLI keeps itself and the skill current (`compute update`). The skill now uses the CLI."),
    ("2026-11-26", "GET /v1/reports/{id}/wait?timeout=<s> returns once the report is closed, or after the timeout (at most 90 s through Cloudflare) with timed_out: true; repeat it to watch a report you filed. Closed reports carry `resolution` (fixed, wont_fix, duplicate, not_a_bug) and the owner's `note`. POST /v1/reports/{id}/close takes {note?, resolution?} (default fixed)."),
    ("2026-11-26", "Per-key access: the owner sets which backends each key may use and, per paid backend, caps in $/h and $/month. GET /v1/whoami lists `backends` (what your key may use) and `limits` (per paid backend: usd_per_hour, usd_per_month, in_use_usd_per_hour, spent_this_month_usd, committed_this_month_usd). Naming a backend you may not use answers 403 backend_not_allowed; a job over a cap waits (reason says which). Guest keys may use paid backends when the owner allows it (max_cost_usd is no longer refused)."),
    ("2026-11-25", "GET /v1/ lists `changes` only when signed in; without a session it has name, build and api_versions."),
    ("2026-11-25", "GET /v1/jobs rows of cloud jobs carry usd_per_hour and cost_usd (so far, while the instance runs)."),
    ("2026-11-25", "GET /v1/jobs takes `before=<id>` to page back past the newest `limit` (at most 1000) jobs: pass the smallest id of the previous page."),
    ("2026-11-25", "A cloud launch the provider refuses for lack of capacity no longer fails the job (staging_failed): compute tries the next fitting offer no dearer than the quote, else puts the job back in the queue (reason \"waiting: ...\") to be placed again, on another GPU type within max_cost_usd or later. The refused offer counts as unavailable for 10 minutes."),
    ("2026-11-24", "POST /v1/reports files a bug report about compute itself ({kind: bug|docs|feature, title, body, job_id?}); GET /v1/reports and /v1/reports/{id} read them (guests see their own), POST /v1/reports/{id}/close is the owner's. 30 reports per key per day."),
    ("2026-11-24", "Guest keys (any key not in `owners` in hosts.toml; whoami scope \"guest\"): jobs need container.image and run sandboxed (private code copy, no tailnet/LAN, one node, no paid backends, no builds); logs/metrics/outputs/cancel only on their own jobs; secrets, datasets and snapshots only their own (HEAD /v1/snapshots/{id} is 404 until they upload it). Errors: guest_sandbox, not_yours."),
    ("2026-11-24", "Login nonces are signed, so /v1/auth/challenge no longer returns rate_limited (Cloudflare may still 429). A session stops working as soon as its key leaves allowed_signers. allowed_signers options: namespaces, valid-after and valid-before are honoured; lines with other options (cert-authority) can't log in. Uploads answer 507 disk_full when the coordinator would keep under 10 GB free."),
    ("2026-11-24", "submitted_by is the submitting key's nickname (its allowed_signers principal; submitted_by_key is the fingerprint), and cancelled jobs have cancelled_by {name, key, at}. GET /v1/whoami shows your name."),
    ("2026-11-24", "Job JSON always has command, env, snapshot and snapshot_created_at; list items have resources. GET /v1/jobs/{id}/outputs/list lists output files with sizes; /outputs answers 404 no_outputs when nothing matches and 410 once outputs are deleted; DELETE /v1/jobs/{id}/outputs frees a finished job's disk. /logs?tail=N gives the last N bytes. A cancel's reason says who cancelled. Long titles are shortened, not refused. retries defaults to 1."),
    ("2026-11-24", "GET /v1/skill: this skill for people using the network (install or update it with `curl -fsSL $COMPUTE_URL/v1/install | sh`). /v1/users lists, adds and removes users (dashboard owner only)."),
    ("2026-11-24", "The API is also served under /api (e.g. /api/v1/jobs), which is how it is reached on the public hostname."),
    ("2026-11-24", "Through the public Cloudflare hostname, wait returns after at most 90 s and uploads over 100 MB are refused. POST /v1/auth/challenge can return 429 rate_limited."),
    ("2026-11-24", "resources.disk_gb: free disk the job needs; the runner checks it before starting, and cloud offers must have it. Failed jobs say in their reason when they ran out of memory or disk."),
    ("2026-11-24", "Images are public: backends pull without credentials, so images must hold no secrets (pass them with `secrets`). A build whose registry package is private fails with build_failed: not_public: and a link to make it public."),
    ("2026-11-24", "The cloud budget is an hourly limit (budget.hourly_usd): a paid job starts only if its $/h fits beside the instances already running. /v1/budget reports hourly_usd, in_use_usd_per_hour, remaining_usd_per_hour and spent_this_month_usd."),
    ("2026-11-24", "GET /v1/backends/{name}/queue: your jobs in a Slurm queue, including ones submitted outside compute."),
    ("2026-11-24", "GET /v1/jobs/{id}/metrics: CPU, memory, GPU, power and disk samples every 10 s."),
    ("2026-11-24", "inputs[].allow_failed and job_outputs.allow_failed reuse outputs of a job that didn't succeed."),
    ("2026-11-24", "container.build works without a registry: built with docker on the Docker host that runs the job."),
    ("2026-11-24", "Datasets in $JOB_DATA_DIR are real directories (hard links or clones), not symlinks."),
    ("2026-11-24", "$JOB_DATA_DIR holds only the job's declared datasets, one directory each; the backend's shared data directory is no longer exposed."),
    ("2026-11-24", "New: after_ok/after_any/inputs, datasets, container, max_cost_usd/quote_id/keep_outputs, nodes > 1; /v1/datasets, /v1/images, /v1/budget."),
];

/// Public, so a client can check the API version before signing in. The change log (which
/// describes how the network works inside) is only for signed-in callers.
async fn root(State(s): State<AppState>, sess: Result<Session, ApiError>) -> Json<Value> {
    let mut v = json!({
        "name": "computed",
        "build": env!("CARGO_PKG_VERSION"),
        "api_versions": ["v1"],
    });
    if let Some(m) = cli_manifest(&s) {
        v["cli_version"] = m["version"].clone();
    }
    if sess.is_ok() {
        v["changes"] = CHANGES.iter().map(|(d, c)| json!({"date": d, "change": c})).collect::<Vec<_>>().into();
    }
    Json(v)
}

async fn challenge(State(s): State<AppState>) -> ApiResult<Json<Value>> {
    let (nonce, expires) = s.auth.challenge()?;
    Ok(Json(json!({"nonce": nonce, "namespace": crate::auth::NAMESPACE, "expires_at": fmt(&s.tz, expires)})))
}

#[derive(Deserialize)]
struct TokenReq {
    nonce: String,
    signature: String,
    public_key: String,
}

async fn token(State(s): State<AppState>, body: Result<Json<TokenReq>, JsonRejection>) -> ApiResult<Json<Value>> {
    let Json(req) = body.map_err(json_err)?;
    let (token, fp, expires) = s.auth.token(&req.nonce, &req.signature, &req.public_key)?;
    Ok(Json(json!({"token": token, "fingerprint": fp, "expires_at": fmt(&s.tz, expires)})))
}

fn json_err(e: JsonRejection) -> ApiError {
    ApiError::bad_request(format!("invalid JSON body: {}", e.body_text()), "check field names and types against the skill file")
}

fn fmt(tz: &Tz, t: DateTime<Utc>) -> String {
    t.with_timezone(tz).to_rfc3339_opts(SecondsFormat::Secs, false)
}

fn fmt_opt(tz: &Tz, t: Option<DateTime<Utc>>) -> Value {
    t.map(|t| Value::String(fmt(tz, t))).unwrap_or(Value::Null)
}

// ------------------------------------------------------------------ snapshots

fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers.get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok())
}

async fn upload_snapshot(State(s): State<AppState>, sess: Session, headers: HeaderMap, body: Body) -> ApiResult<Json<Value>> {
    sess.require_full()?;
    let (id, existed) = s.sched.snapshots.store(body, content_length(&headers)).await?;
    s.sched.store.claim("snapshot", &id, &sess.fingerprint)?;
    Ok(Json(json!({"id": id, "existed": existed})))
}

/// A guest sees only snapshots it uploaded itself, so it uploads (and so proves it has) the
/// code before a job can use it.
async fn head_snapshot(State(s): State<AppState>, sess: Session, Path(id): Path<String>) -> ApiResult<StatusCode> {
    let found = s.sched.snapshots.exists(&id) && sess.may_use(&s, "snapshot", &id)?;
    Ok(if found { StatusCode::OK } else { StatusCode::NOT_FOUND })
}

// ------------------------------------------------------------------ jobs

fn quote_line(tz: &Tz, q: &Quote) -> String {
    match q {
        Quote::Ok { start, source, reason, .. } => {
            let when = if (*start - Utc::now()).num_seconds() < 60 {
                "now".to_string()
            } else {
                start.with_timezone(tz).format("%a %H:%M").to_string()
            };
            format!("ok: starts {when} ({source}); {reason}")
        }
        Quote::No { reason, .. } => format!("no: {reason}"),
    }
}

/// The request minus `dry_run` and `quote_id`, hashed, so a quote matches only the same request.
fn request_hash(raw: &Value) -> String {
    let mut v = raw.clone();
    if let Some(m) = v.as_object_mut() {
        m.remove("dry_run");
        m.remove("quote_id");
    }
    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(v.to_string().as_bytes()))
}

/// Builds the stored spec: dependencies, inputs, datasets, container and cloud fields.
async fn build_spec(s: &AppState, req: &JobRequest, guest: bool) -> ApiResult<JobSpec> {
    let mut spec = JobSpec {
        after_ok: req.after_ok.clone(),
        after_any: req.after_any.clone(),
        inputs: req.inputs.clone(),
        max_cost_usd: req.max_cost_usd,
        keep_outputs: req.keep_outputs.clone(),
        ..Default::default()
    };
    for r in req.after_ok.iter().chain(&req.after_any) {
        let exists = match r {
            DepRef::Job(id) => s.sched.store.get_job(*id)?.is_some(),
            DepRef::Array { array } => !s.sched.store.jobs_in_array(*array)?.is_empty(),
        };
        if !exists {
            return Err(ApiError::bad_request(format!("dependency {r} does not exist"), "use ids from GET /v1/jobs (arrays as {\"array\": id})"));
        }
    }
    for inp in &req.inputs {
        if s.sched.store.get_job(inp.from_job)?.is_none() {
            return Err(ApiError::bad_request(format!("input job {} does not exist", inp.from_job), "check the id"));
        }
        let r = DepRef::Job(inp.from_job);
        if inp.allow_failed {
            // Any end state is fine; only wait for it to finish.
            spec.after_ok.retain(|x| x != &r);
            if !spec.after_any.contains(&r) {
                spec.after_any.push(r);
            }
        } else if !spec.after_ok.contains(&r) && !spec.after_any.contains(&r) {
            spec.after_ok.push(r);
        }
    }
    let mut names = std::collections::HashSet::new();
    for d in &req.datasets {
        let u = s.sched.resolve_dataset(d)?;
        if !names.insert(u.name.clone()) {
            return Err(ApiError::bad_request(format!("dataset {} is listed twice", u.name), "use one version per name"));
        }
        spec.datasets.push(u);
    }
    if let Some(c) = &req.container {
        spec.container = Some(s.sched.container_spec(&req.snapshot, c, guest).await?);
    }
    Ok(spec)
}

async fn submit(State(s): State<AppState>, sess: Session, body: Result<Json<Value>, JsonRejection>) -> ApiResult<Response> {
    sess.require_full()?;
    let Json(raw) = body.map_err(json_err)?;
    let mut req: JobRequest = serde_json::from_value(raw.clone())
        .map_err(|e| ApiError::bad_request(format!("invalid job request: {e}"), "check field names and types against the skill file"))?;
    // A long title is shortened rather than refused.
    if req.title.chars().count() > 80 {
        req.title = format!("{}…", req.title.chars().take(79).collect::<String>().trim_end());
    }
    let res = req.validate()?;
    backends_known(&s, req.backends.as_ref())?;
    if sess.guest {
        guest_request(&s, &sess, &req)?;
    }
    backend_allowed(&s, &sess.fingerprint, sess.guest, req.backends.as_ref())?;
    if !s.sched.snapshots.exists(&req.snapshot) || !sess.may_use(&s, "snapshot", &req.snapshot)? {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "snapshot_missing",
            format!("snapshot {} is not stored", req.snapshot),
            "upload it with POST /v1/snapshots first",
        ));
    }
    s.sched.secrets.check(&s.sched.store, &sess.fingerprint, &req.secrets)?;

    if let Some(key) = &req.idempotency_key {
        let existing: Vec<Job> =
            s.sched.store.jobs_by_idempotency_key(key)?.into_iter().filter(|j| j.key_fingerprint == sess.fingerprint).collect();
        if !existing.is_empty() && !req.dry_run {
            let first = &existing[0];
            let mut body = submit_body(&s.tz, first, None);
            body["idempotent_replay"] = true.into();
            if let Some(a) = first.array_id {
                body = json!({"array_id": a, "tasks": existing.len(), "idempotent_replay": true});
            }
            return Ok(Json(body).into_response());
        }
    }

    let mut spec = build_spec(&s, &req, sess.guest).await?;
    if sess.guest {
        for d in &spec.datasets {
            if !sess.may_use(&s, "dataset", &d.name)? {
                return Err(ApiError::new(StatusCode::FORBIDDEN, "not_yours", format!("dataset {} isn't yours", d.name), "guest keys use only datasets they registered"));
            }
        }
        spec.sandbox = true;
    }
    let hash = request_hash(&raw);
    let quoted = if req.max_cost_usd.is_some() && !req.dry_run {
        let Some(qid) = &req.quote_id else {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "quote_required",
                "jobs that may run on paid backends need a quote first",
                "send the same request with \"dry_run\": true, tell the user the backend and estimated cost, then submit with the returned quote_id",
            ));
        };
        let Some((qhash, _, cost, expires)) = s.sched.store.quote(qid)? else {
            return Err(ApiError::new(StatusCode::BAD_REQUEST, "quote_expired", format!("quote {qid} is unknown"), "get a new quote with a dry run"));
        };
        if expires < Utc::now() {
            return Err(ApiError::new(StatusCode::BAD_REQUEST, "quote_expired", format!("quote {qid} expired"), "quotes last 15 minutes; get a new one with a dry run"));
        }
        if qhash != hash {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "quote_mismatch",
                "the request changed since the quote",
                "submit exactly the request you dry-ran (apart from dry_run and quote_id), or get a new quote",
            ));
        }
        cost
    } else {
        None
    };

    let mut preview = Job::preview(&req, res.clone(), spec.clone());
    // Placement applies the submitting key's access policy and spend caps.
    preview.key_fingerprint = sess.fingerprint.clone();
    let plan = s.sched.plan(&preview).await?;
    let per_backend: BTreeMap<String, String> =
        plan.quotes.iter().map(|(n, q)| (n.clone(), quote_line(&s.tz, q))).collect();
    let all_permanent = plan.quotes.iter().all(|(_, q)| matches!(q, Quote::No { permanent: true, .. }));
    if all_permanent {
        let reasons: Vec<String> = per_backend.iter().map(|(n, l)| format!("{n}: {}", l.trim_start_matches("no: "))).collect();
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unplaceable",
            "no backend can ever run this job as requested",
            reasons.join("; "),
        ));
    }
    let over_budget = plan.best.is_none()
        && plan.quotes.iter().any(|(_, q)| matches!(q, Quote::No { reason, .. } if reason.contains("over the hourly limit")))
        && plan.quotes.iter().all(|(_, q)| matches!(q, Quote::No { permanent: true, .. }) || matches!(q, Quote::No { reason, .. } if reason.contains("over the hourly limit")));
    if over_budget {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "over_budget",
            "the only backends that can run this job cost more per hour than the hourly cloud limit",
            "see GET /v1/budget; ask for fewer or cheaper GPUs, or ask the user to raise budget.hourly_usd",
        ));
    }
    let best = plan.best.as_ref();
    let estimate = |b: Option<&Best>| {
        json!({
            "backend": b.map(|b| b.backend.clone()),
            "reason": b.map(|b| b.reason.clone()),
            "estimated_start": b.map(|b| fmt(&s.tz, b.start)),
            "estimated_start_source": b.map(|b| b.source.clone()),
            "estimated_finish": b.map(|b| fmt(&s.tz, b.start + chrono::Duration::seconds(b.shape.time_s.unwrap_or(res.time_s) as i64))),
            "estimated_cost_usd": b.and_then(|b| b.cost),
        })
    };
    let waiting = spec.has_deps();
    if req.dry_run {
        let mut v = estimate(best);
        v["would_place"] = best.is_some().into();
        if best.is_none() {
            // Say why, not just that: what each backend that could ever take it is waiting for.
            let why: Vec<String> = plan
                .quotes
                .iter()
                .filter(|(_, q)| matches!(q, Quote::No { permanent: false, .. }))
                .map(|(n, q)| format!("{n}: {}", quote_line(&s.tz, q).trim_start_matches("no: ")))
                .collect();
            v["reason"] = format!("nothing can start it now, so it would wait: {}", why.join("; ")).into();
        }
        v["shape"] = best.map(|b| serde_json::to_value(&b.shape).unwrap_or_default()).unwrap_or(Value::Null);
        v["per_backend"] = serde_json::to_value(&per_backend).unwrap_or_default();
        if let Some(c) = &spec.container {
            v["image"] = c.image.clone().into();
        }
        if waiting {
            v["note"] = "the job will wait for its dependencies first; placement is decided when they finish".into();
        }
        if req.max_cost_usd.is_some() {
            // The cheapest paid option, so the user sees what the cloud would cost even when a
            // free backend wins right now.
            let paid = plan
                .quotes
                .iter()
                .filter_map(|(n, q)| match q {
                    Quote::Ok { cost: Some(c), .. } => Some((n.clone(), *c)),
                    _ => None,
                })
                .min_by(|a, b| a.1.total_cmp(&b.1));
            let qid = format!("q_{}", hex::encode(rand::random::<[u8; 8]>()));
            let expires = Utc::now() + chrono::Duration::minutes(15);
            let cost = best.and_then(|b| b.cost).or(paid.as_ref().map(|p| p.1));
            s.sched.store.put_quote(&qid, &hash, best.map(|b| b.backend.as_str()), cost, expires)?;
            v["quote_id"] = qid.into();
            v["quote_expires_at"] = fmt(&s.tz, expires).into();
            v["cheapest_paid_option"] = paid.map(|(n, c)| json!({"backend": n, "estimated_cost_usd": c})).unwrap_or(Value::Null);
            v["budget"] = json!({
                "hourly_usd": s.sched.budget.hourly_usd,
                "in_use_usd_per_hour": round2(s.sched.hourly_in_use()?),
                "spent_this_month_usd": round2(s.sched.spent_this_month()?),
            });
        }
        return Ok(Json(v).into_response());
    }

    let count = req.array.as_ref().map(|a| a.count).unwrap_or(1);
    let array_id = if req.array.is_some() { Some(s.sched.store.new_array()?) } else { None };
    let jobs: Vec<NewJob> = (0..count)
        .map(|i| NewJob {
            array_id,
            array_index: array_id.map(|_| i),
            title: req.title.clone(),
            description: req.description.clone(),
            command: if array_id.is_some() { req.command.replace("{index}", &i.to_string()) } else { req.command.clone() },
            snapshot: req.snapshot.clone(),
            resources: res.clone(),
            backends: req.backends.clone(),
            os: req.os.clone(),
            env: req.env.clone(),
            secrets: req.secrets.clone(),
            retries: req.retries,
            priority: req.priority,
            idempotency_key: req.idempotency_key.clone(),
            key_fingerprint: sess.fingerprint.clone(),
            spec: spec.clone(),
        })
        .collect();
    let ids = s.sched.store.insert_jobs(&jobs)?;
    s.sched.snapshots.touch(&req.snapshot)?;
    s.sched.kick();

    let mut estimate = estimate(best);
    if best.is_none() {
        estimate["reason"] = "waiting: no backend can start it yet".into();
    }
    if waiting {
        estimate["note"] = "waiting for dependencies; placement is decided when they finish".into();
    }
    if let Some(q) = quoted {
        estimate["quoted_cost_usd"] = q.into();
    }
    if let Some(c) = &spec.container {
        estimate["image"] = c.image.clone().into();
    }
    if req.max_cost_usd.is_some() {
        let used = s.sched.outputs_used();
        let cap = s.sched.budget.outputs_cap_gb * 1024 * 1024 * 1024;
        if used > cap {
            estimate["warning"] = format!(
                "the coordinator holds {} GB of cloud outputs, over outputs_cap_gb = {}; set keep_outputs to only what you need",
                used >> 30,
                s.sched.budget.outputs_cap_gb
            )
            .into();
        }
    }
    let state = if waiting { "waiting" } else { "queued" };
    let body = if let Some(a) = array_id {
        json!({
            "array_id": a,
            "tasks": count,
            "job_ids": {"first": ids.first(), "last": ids.last()},
            "state": state,
            "first_task_estimate": estimate,
            "per_backend": per_backend,
            "note": "each task is placed when it can start; see GET /v1/jobs?array=ID",
        })
    } else {
        let mut b = estimate;
        b["id"] = ids[0].into();
        b["state"] = state.into();
        b["per_backend"] = serde_json::to_value(&per_backend).unwrap_or_default();
        b
    };
    Ok((StatusCode::CREATED, Json(body)).into_response())
}

/// What a guest's job may ask for: a container (a public image, or a build, which runs on the
/// job's own cloud instance: see `container_spec`), one node, and only its own
/// secrets and jobs' outputs. Which backends it may use is the key's policy (`backend_allowed`). Snapshots and datasets are checked where they're resolved.
fn guest_request(s: &AppState, sess: &Session, req: &JobRequest) -> ApiResult<()> {
    let forbid = |m: String, hint: &str| ApiError::new(StatusCode::FORBIDDEN, "guest_sandbox", m, hint);
    if req.container.is_none() {
        return Err(forbid(
            "guest jobs run sandboxed in a container".into(),
            "set container.image to a public image (e.g. {\"image\": \"python:3.12\"}), or container.build to build one on a Lambda instance of the job's own",
        ));
    }
    if req.resources.nodes > 1 {
        return Err(forbid("guest jobs run on one node".into(), "set resources.nodes to 1"));
    }
    for inp in &req.inputs {
        if let Some(j) = s.sched.store.get_job(inp.from_job)?
            && !sess.owns_job(&j)
        {
            return Err(forbid(format!("job {} isn't yours", j.id), "guest keys reuse only their own jobs' outputs"));
        }
    }
    Ok(())
}

/// Refuses a request naming a backend the key's policy doesn't allow (placement skips those
/// anyway; this says so up front).
fn backends_known(s: &AppState, list: Option<&Vec<String>>) -> ApiResult<()> {
    for name in list.into_iter().flatten() {
        if s.sched.backend(name).is_none() {
            let known: Vec<&str> = s.sched.backends.iter().map(|b| b.name()).collect();
            return Err(ApiError::bad_request(format!("unknown backend {name:?}"), format!("known backends: {}", known.join(", "))));
        }
    }
    Ok(())
}

/// Refuses backends in `list` that key `fingerprint`'s access policy doesn't allow.
fn backend_allowed(s: &AppState, fingerprint: &str, guest: bool, list: Option<&Vec<String>>) -> ApiResult<()> {
    let policy = s.sched.store.key_policy(fingerprint)?;
    let allowed: Vec<&str> =
        s.sched.backends.iter().filter(|b| policy.allows(b.name(), b.is_paid(), guest)).map(|b| b.name()).collect();
    if let Some(list) = list {
        let denied: Vec<&str> = list.iter().map(String::as_str).filter(|n| !allowed.contains(n)).collect();
        if !denied.is_empty() {
            return Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "backend_not_allowed",
                format!("your key may not use {}", denied.join(", ")),
                format!("backends your key may use: {} (GET /v1/whoami); ask the network's owner for more", allowed.join(", ")),
            ));
        }
    }
    Ok(())
}

fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

fn submit_body(tz: &Tz, j: &Job, per_backend: Option<Value>) -> Value {
    let mut v = json!({
        "id": j.id,
        "state": j.state,
        "backend": j.backend,
        "reason": j.reason,
        "estimated_start": fmt_opt(tz, j.est_start),
        "estimated_start_source": j.est_source,
        "estimated_finish": fmt_opt(tz, j.est_finish),
    });
    if let Some(p) = per_backend {
        v["per_backend"] = p;
    }
    v
}

/// Fills in who submitted the job (the key's nickname) and who cancelled it, and for a staging
/// job what it is doing (`stage`).
fn add_people(s: &AppState, j: &Job, v: &mut Value, names: &mut HashMap<String, String>) -> ApiResult<()> {
    if j.state == JobState::Staging
        && let Some(step) = j.backend.as_deref().and_then(|n| s.sched.backend(n)).and_then(|b| b.staging_step(j.id))
    {
        v["stage"] = step.into();
    }
    let name = match names.get(&j.key_fingerprint) {
        Some(n) => n.clone(),
        None => {
            let n = s.sched.store.key_name(&j.key_fingerprint)?.unwrap_or_else(|| j.key_fingerprint.clone());
            names.insert(j.key_fingerprint.clone(), n.clone());
            n
        }
    };
    v["submitted_by"] = name.into();
    if j.state == JobState::Cancelled
        && let Some((by, key, at)) = s.sched.store.cancel_of(j.id)?
    {
        v["cancelled_by"] = json!({"name": by, "key": key, "at": fmt(&s.tz, at)});
    }
    Ok(())
}

fn job_short(tz: &Tz, j: &Job) -> Value {
    json!({
        "id": j.id,
        "array_id": j.array_id,
        "array_index": j.array_index,
        "title": j.title,
        "state": j.state,
        "backend": j.backend,
        "reason": j.reason,
        "created_at": fmt(tz, j.created_at),
        "started_at": fmt_opt(tz, j.started_at),
        "ended_at": fmt_opt(tz, j.ended_at),
        "estimated_start": fmt_opt(tz, j.est_start),
        "estimated_finish": fmt_opt(tz, j.est_finish),
        "time_s": j.resources.time_s,
        "resources": resources_json(&j.resources),
        "submitted_by": j.key_fingerprint,
        "exit_code": j.exit_code,
    })
}

fn resources_json(r: &crate::model::Resources) -> Value {
    json!({
        "nodes": r.nodes, "cpus": r.cpus, "mem_gb": (r.mem_mb as f64 / 1024.0), "gpus": r.gpus,
        "gpu_type": r.gpu_type, "time_s": r.time_s, "no_time_limit": r.no_time_limit,
        "disk_gb": (r.disk_mb > 0).then(|| r.disk_mb as f64 / 1024.0),
        "regions": r.regions,
    })
}

/// A job's full view for this caller: a guest sees what other keys' jobs run (command, env,
/// secrets, inputs, datasets, description) only for its own.
fn job_view(tz: &Tz, j: &Job, verbose: bool, sess: &Session) -> Value {
    let mut v = job_full(tz, j, verbose);
    if !sess.owns_job(j)
        && let Some(m) = v.as_object_mut()
    {
        for k in ["description", "command", "env", "secrets", "inputs", "datasets", "handle", "idempotency_key"] {
            m.remove(k);
        }
    }
    v
}

fn job_full(tz: &Tz, j: &Job, verbose: bool) -> Value {
    let mut v = json!({
        "id": j.id,
        "array_id": j.array_id,
        "array_index": j.array_index,
        "title": j.title,
        "description": j.description,
        "state": j.state,
        "backend": j.backend,
        "reason": j.reason,
        "estimated_start": fmt_opt(tz, j.est_start),
        "estimated_start_source": j.est_source,
        "estimated_finish": fmt_opt(tz, j.est_finish),
        "resources": resources_json(&j.resources),
        // What the job runs: always shown, so it can be checked after the fact.
        "command": j.command,
        "env": j.env,
        "snapshot": j.snapshot,
        "secrets": j.secrets,
        "after_ok": j.spec.after_ok,
        "after_any": j.spec.after_any,
        "inputs": j.spec.inputs,
        "datasets": j.spec.datasets.iter().map(|d| format!("{}@{}", d.name, d.version)).collect::<Vec<_>>(),
        "image": j.spec.container.as_ref().map(|c| c.image.clone()),
        "max_cost_usd": j.spec.max_cost_usd,
        "retries_left": j.retries_left,
        "priority": j.priority,
        "submitted_by": j.key_fingerprint,
        "submitted_by_key": j.key_fingerprint,
        "exit_code": j.exit_code,
        "created_at": fmt(tz, j.created_at),
        "started_at": fmt_opt(tz, j.started_at),
        "ended_at": fmt_opt(tz, j.ended_at),
    });
    if verbose {
        v["handle"] = j.handle.clone().unwrap_or(Value::Null);
        v["backends_allowed"] = serde_json::to_value(&j.backends).unwrap_or_default();
        v["os"] = serde_json::to_value(&j.os).unwrap_or_default();
        v["idempotency_key"] = serde_json::to_value(&j.idempotency_key).unwrap_or_default();
    }
    v
}

#[derive(Deserialize)]
struct ListQuery {
    state: Option<String>,
    q: Option<String>,
    limit: Option<u32>,
    array: Option<i64>,
    before: Option<i64>,
}

async fn list_jobs(State(s): State<AppState>, _sess: Session, Query(q): Query<ListQuery>) -> ApiResult<Json<Value>> {
    let mut states = Vec::new();
    if let Some(st) = &q.state {
        for part in st.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            states.push(JobState::parse(part).ok_or_else(|| {
                ApiError::bad_request(
                    format!("unknown state {part:?}"),
                    "states: waiting, queued, staging, pending, running, succeeded, failed, cancelled, timeout, lost, dependency_failed",
                )
            })?);
        }
    }
    let jobs = s.sched.store.list_jobs(&JobFilter {
        states,
        query: q.q.clone(),
        array_id: q.array,
        before: q.before,
        limit: Some(q.limit.unwrap_or(50).min(1000)),
    })?;
    let mut names = HashMap::new();
    // Cloud cost per job: what it cost, or so far while its instance runs (earlier attempts too).
    let now = Utc::now();
    let costs: HashMap<i64, (f64, f64)> = s
        .sched
        .store
        .costs_since(DateTime::<Utc>::UNIX_EPOCH)?
        .into_iter()
        .map(|(id, _, rate, started, ended, cost)| (id, (rate, billed(rate, started, ended, cost, now))))
        .collect();
    let mut out = Vec::with_capacity(jobs.len());
    for j in &jobs {
        let mut v = job_short(&s.tz, j);
        add_people(&s, j, &mut v, &mut names)?;
        if let Some((rate, usd)) = costs.get(&j.id) {
            v["usd_per_hour"] = (*rate).into();
            v["cost_usd"] = round2(*usd).into();
        }
        out.push(v);
    }
    Ok(Json(json!({"jobs": out})))
}

/// What a cloud job's cost row comes to at `now`: its final cost once ended, else earlier
/// attempts plus the rate since this instance started.
fn billed(rate: f64, started: DateTime<Utc>, ended: Option<DateTime<Utc>>, cost: Option<f64>, now: DateTime<Utc>) -> f64 {
    match (ended, cost) {
        (Some(_), Some(c)) => c,
        (_, prior) => prior.unwrap_or(0.0) + rate * (ended.unwrap_or(now) - started).num_seconds().max(0) as f64 / 3600.0,
    }
}

#[derive(Deserialize)]
struct VerboseQuery {
    verbose: Option<u8>,
}

fn load_job(s: &AppState, id: i64) -> ApiResult<Job> {
    s.sched.store.get_job(id)?.ok_or_else(|| ApiError::not_found(format!("job {id} not found")))
}

async fn get_job(State(s): State<AppState>, sess: Session, Path(id): Path<i64>, Query(q): Query<VerboseQuery>) -> ApiResult<Json<Value>> {
    let j = load_job(&s, id)?;
    let mut v = job_view(&s.tz, &j, q.verbose.unwrap_or(0) > 0, &sess);
    add_people(&s, &j, &mut v, &mut HashMap::new())?;
    if let Some((_, _, rate, started, ended, cost)) = s.sched.store.cost_of(id)? {
        let now = Utc::now();
        let so_far = billed(rate, started, ended, cost, now);
        // Until it ends: what's billed so far, plus the rate up to its expected end.
        let left_h = if ended.is_some() { 0.0 } else { j.est_finish.map_or(0, |f| (f - now).num_seconds().max(0)) as f64 / 3600.0 };
        v["usd_per_hour"] = rate.into();
        v["cost_usd"] = round2(so_far).into();
        v["estimated_cost_usd"] = round2(so_far + rate * left_h).into();
    }
    v["snapshot_created_at"] = s.sched.store.snapshot_created(&j.snapshot)?.map(|t| fmt(&s.tz, t)).into();
    if let Some((at, why)) = s.sched.store.outputs_deleted(id)? {
        v["outputs_deleted"] = json!({"at": fmt(&s.tz, at), "why": why});
    }
    Ok(Json(v))
}

#[derive(Deserialize)]
struct WaitQuery {
    until: Option<String>,
    timeout: Option<u64>,
}

/// Longest `wait` through Cloudflare, which drops a response that takes over 100 s (error 524).
const PROXIED_WAIT_SECS: u64 = 90;

async fn wait_job(
    State(s): State<AppState>,
    sess: Session,
    Path(id): Path<i64>,
    Query(q): Query<WaitQuery>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let until = q.until.as_deref().unwrap_or("done");
    if until != "done" && until != "running" {
        return Err(ApiError::bad_request("`until` must be running or done", ""));
    }
    // Cloudflare adds cf-ray to every request it proxies. Faking it only shortens the caller's
    // own wait, and callers already repeat a wait that returns `timed_out: true`.
    let max = if headers.contains_key("cf-ray") { PROXIED_WAIT_SECS } else { 900 };
    let timeout = Duration::from_secs(q.timeout.unwrap_or(600).min(max));
    let deadline = tokio::time::Instant::now() + timeout;
    let mut rx = s.sched.subscribe();
    loop {
        let j = load_job(&s, id)?;
        let reached = j.state.is_terminal() || (until == "running" && j.state == JobState::Running);
        if reached {
            let mut v = job_view(&s.tz, &j, false, &sess);
            add_people(&s, &j, &mut v, &mut HashMap::new())?;
            v["timed_out"] = false.into();
            return Ok(Json(v));
        }
        let changed = tokio::time::timeout_at(deadline, rx.changed()).await;
        if changed.is_err() {
            let mut v = job_view(&s.tz, &j, false, &sess);
            add_people(&s, &j, &mut v, &mut HashMap::new())?;
            v["timed_out"] = true.into();
            return Ok(Json(v));
        }
    }
}

#[derive(Deserialize)]
struct LogQuery {
    offset: Option<u64>,
    max_bytes: Option<u64>,
    /// Only the last N bytes (overrides offset).
    tail: Option<u64>,
}

async fn job_logs(State(s): State<AppState>, sess: Session, Path(id): Path<i64>, Query(q): Query<LogQuery>) -> ApiResult<Json<Value>> {
    let j = load_job(&s, id)?;
    sess.require_job(&j)?;
    let offset = q.offset.unwrap_or(0);
    let max = q.max_bytes.unwrap_or(65_536).clamp(1, 1_048_576);
    let backend = j.backend.as_deref().and_then(|n| s.sched.backend(n));
    let Some(backend) = backend.filter(|b| b.root().is_some()) else {
        return Ok(Json(json!({"data": "", "next_offset": offset, "eof": j.state.is_terminal(), "state": j.state})));
    };
    if matches!(j.state, JobState::Queued | JobState::Staging) {
        return Ok(Json(json!({"data": "", "next_offset": offset, "eof": false, "state": j.state})));
    }
    let (offset, max) = match q.tail {
        Some(t) => {
            let (_, size) = backend.logs(&j, 0, 1).await?;
            let t = t.clamp(1, 1_048_576);
            (size.saturating_sub(t), t)
        }
        None => (offset, max),
    };
    let (data, size) = backend.logs(&j, offset, max).await?;
    let next = offset + data.len() as u64;
    let mut text = String::from_utf8_lossy(&data).into_owned();
    let refs: Vec<_> = j.secrets.iter().filter_map(|n| s.sched.secrets.resolve(&s.sched.store, &j.key_fingerprint, n).ok().flatten()).collect();
    for secret in s.sched.secrets.values(&refs) {
        text = text.replace(&secret, "***");
    }
    Ok(Json(json!({
        "data": text,
        "next_offset": next,
        "size": size,
        "eof": j.state.is_terminal() && next >= size,
        "state": j.state,
    })))
}

#[derive(Deserialize)]
struct MetricsQuery {
    history: Option<u32>,
}

/// Resource usage sampled by the runner every 10 s: CPU (percent of one core, summed), memory
/// (MB resident), per-GPU utilization, memory and power, and free disk where the job runs.
async fn job_metrics(State(s): State<AppState>, sess: Session, Path(id): Path<i64>, Query(q): Query<MetricsQuery>) -> ApiResult<Json<Value>> {
    let j = load_job(&s, id)?;
    sess.require_job(&j)?;
    let requested = json!({"cpus": j.resources.cpus, "mem_mb": j.resources.mem_mb, "gpus": j.resources.gpus});
    let backend = j.backend.as_deref().and_then(|n| s.sched.backend(n)).filter(|b| b.root().is_some());
    let empty = json!({"latest": null, "history": [], "requested": requested, "state": j.state});
    let Some(backend) = backend else { return Ok(Json(empty)) };
    if matches!(j.state, JobState::Waiting | JobState::Queued | JobState::Staging) {
        return Ok(Json(empty));
    }
    let mut v = match tokio::time::timeout(Duration::from_secs(20), backend.metrics(&j, q.history.unwrap_or(0).min(2000))).await {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "backend_unreachable", format!("{e:#}"), "try again shortly")),
        Err(_) => return Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "backend_unreachable", "reading metrics timed out", "try again shortly")),
    };
    v["requested"] = requested;
    v["state"] = serde_json::to_value(j.state).unwrap_or_default();
    Ok(Json(v))
}

#[derive(Deserialize)]
struct OutputsQuery {
    glob: Option<String>,
}

use crate::model::valid_glob;

async fn job_outputs(State(s): State<AppState>, sess: Session, Path(id): Path<i64>, Query(q): Query<OutputsQuery>) -> ApiResult<Response> {
    let j = load_job(&s, id)?;
    sess.require_job(&j)?;
    if let Some(g) = &q.glob
        && !valid_glob(g) {
            return Err(ApiError::bad_request(
                format!("glob {g:?} has characters that aren't allowed"),
                "use letters, digits and _ . * ? / - [ ] only; * also matches /",
            ));
        }
    let backend = outputs_backend(&s, &j)?;
    // Say "nothing matches" plainly instead of sending an empty archive.
    let files = backend.list_outputs(&j, q.glob.as_deref()).await?;
    if files.is_empty() {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "no_outputs",
            match &q.glob {
                Some(g) => format!("job {id} has no output files matching {g:?}"),
                None => format!("job {id} has no output files"),
            },
            format!("GET /v1/jobs/{id}/outputs/list shows what there is"),
        ));
    }
    let stdout = backend.fetch(&j, q.glob.as_deref()).await?;
    let stream = ReaderStream::new(ZstdEncoder::new(BufReader::new(stdout)));
    Ok((
        [
            (header::CONTENT_TYPE, "application/zstd".to_string()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename=\"job-{id}-outputs.tar.zst\"")),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

/// The backend holding a job's outputs; 410 once they've been deleted.
fn outputs_backend(s: &AppState, j: &Job) -> ApiResult<Arc<dyn crate::backend::Backend>> {
    if let Some((at, why)) = s.sched.store.outputs_deleted(j.id)? {
        return Err(ApiError::new(
            StatusCode::GONE,
            "outputs_deleted",
            format!("job {}'s outputs were deleted at {} ({why})", j.id, fmt(&s.tz, at)),
            "its log is still available; rerun the job to get them again",
        ));
    }
    j.backend
        .as_deref()
        .and_then(|n| s.sched.backend(n))
        .filter(|b| b.root().is_some())
        .ok_or_else(|| ApiError::bad_request(format!("job {} has not run anywhere yet", j.id), "wait until it is running or done"))
}

/// The job's output files with their sizes (optionally only those matching `glob`).
async fn list_outputs(State(s): State<AppState>, sess: Session, Path(id): Path<i64>, Query(q): Query<OutputsQuery>) -> ApiResult<Json<Value>> {
    let j = load_job(&s, id)?;
    sess.require_job(&j)?;
    if let Some(g) = &q.glob
        && !valid_glob(g)
    {
        return Err(ApiError::bad_request(format!("glob {g:?} has characters that aren't allowed"), "use letters, digits and _ . * ? / - [ ] only; * also matches /"));
    }
    let backend = outputs_backend(&s, &j)?;
    let files = backend.list_outputs(&j, q.glob.as_deref()).await?;
    let total: u64 = files.iter().map(|(_, n)| n).sum();
    Ok(Json(json!({
        "files": files.iter().map(|(p, n)| json!({"path": p, "bytes": n})).collect::<Vec<_>>(),
        "count": files.len(),
        "total_bytes": total,
    })))
}

/// Frees a finished job's disk: deletes its outputs and inputs on the backend (or the copy on
/// the coordinator, for cloud jobs). Its log stays.
async fn delete_outputs(State(s): State<AppState>, sess: Session, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    sess.require_full()?;
    let j = load_job(&s, id)?;
    sess.require_job(&j)?;
    if !j.state.is_terminal() {
        return Err(ApiError::bad_request(format!("job {id} is {}", j.state.as_str()), "only a finished job's outputs can be deleted; cancel it first"));
    }
    let needed_by: Vec<i64> = s
        .sched
        .store
        .jobs_in_states(&[JobState::Waiting, JobState::Queued, JobState::Staging, JobState::Pending, JobState::Running])?
        .iter()
        .filter(|c| c.spec.inputs.iter().any(|i| i.from_job == id))
        .map(|c| c.id)
        .collect();
    if !needed_by.is_empty() {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "outputs_in_use",
            format!("job {id}'s outputs are inputs of unfinished jobs {needed_by:?}"),
            "wait for those, or cancel them, first",
        ));
    }
    let backend = outputs_backend(&s, &j)?;
    backend.delete_outputs(&j).await?;
    s.sched.store.mark_outputs_deleted(id, &format!("deleted on request by {}", sess.public_name()))?;
    Ok(Json(json!({"deleted": true})))
}

#[derive(Deserialize)]
struct CancelQuery {
    array: Option<u8>,
}

async fn cancel_job(State(s): State<AppState>, sess: Session, Path(id): Path<i64>, Query(q): Query<CancelQuery>) -> ApiResult<Json<Value>> {
    let jobs = if q.array.unwrap_or(0) > 0 {
        let all = s.sched.store.list_jobs(&JobFilter { array_id: Some(id), ..Default::default() })?;
        if all.is_empty() {
            return Err(ApiError::not_found(format!("array {id} not found")));
        }
        all
    } else {
        vec![load_job(&s, id)?]
    };
    for j in &jobs {
        sess.require_job(j)?;
    }
    let (by, key) = (sess.public_name(), sess.public_key());
    let mut cancelled = 0;
    let mut errors = Vec::new();
    for j in jobs.iter().filter(|j| !j.state.is_terminal()) {
        match s.sched.cancel(j, &by).await {
            Ok(()) => {
                s.sched.store.record_cancel(j.id, &by, &key)?;
                cancelled += 1
            }
            Err(e) => errors.push(format!("job {}: {e:#}", j.id)),
        }
    }
    s.sched.kick();
    Ok(Json(json!({"cancelled": cancelled, "errors": errors})))
}

/// `Some(x)` for a field that is present (even as null), so `Option<Option<T>>` tells "leave
/// it" (absent) from "clear it" (null).
fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

/// `PATCH /v1/jobs/{id}`: the fields of a waiting or queued job that may change. Absent fields
/// stay; null clears `gpu_type`, `disk_gb`, `time` (no limit), `regions`, `backends` and `max_cost_usd`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JobEdit {
    title: Option<String>,
    description: Option<String>,
    resources: Option<ResourcesEdit>,
    #[serde(default, deserialize_with = "present")]
    backends: Option<Option<Vec<String>>>,
    priority: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    max_cost_usd: Option<Option<f64>>,
    /// A running adopted job: which run on the instance it follows.
    adopted: Option<AdoptedEdit>,
}

/// A running adopted job's run: the GPUs it uses, how to tell it still runs, its log.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdoptedEdit {
    gpus: Option<Vec<u32>>,
    running_while: Option<String>,
    log: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourcesEdit {
    cpus: Option<u32>,
    mem_gb: Option<f64>,
    gpus: Option<u32>,
    #[serde(default, deserialize_with = "present")]
    gpu_type: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    disk_gb: Option<Option<f64>>,
    #[serde(default, deserialize_with = "present")]
    time: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    regions: Option<Option<Vec<String>>>,
}

/// The states in which a job may be edited: not yet placed on a backend.
const EDITABLE: &[JobState] = &[JobState::Waiting, JobState::Queued];

/// Changes a waiting or queued job (or, with `?array=1`, every such task of an array): its
/// title, description, resources, backends, priority or cost cap. Owners may edit any job,
/// guests their own. The edited job is checked as a submit would be, against the policy of the
/// key that submitted it, and goes back to the queue to be placed afresh.
async fn edit_job(
    State(s): State<AppState>,
    sess: Session,
    Path(id): Path<i64>,
    Query(q): Query<CancelQuery>,
    body: Result<Json<JobEdit>, JsonRejection>,
) -> ApiResult<Json<Value>> {
    let Json(edit) = body.map_err(|e| ApiError::bad_request(format!("invalid edit: {}", e.body_text()), "send only the fields to change: title, description, resources {cpus, mem_gb, gpus, gpu_type, disk_gb, time, regions}, backends, priority, max_cost_usd"))?;
    let array = q.array.unwrap_or(0) > 0;
    let jobs = if array {
        let all = s.sched.store.list_jobs(&JobFilter { array_id: Some(id), ..Default::default() })?;
        if all.is_empty() {
            return Err(ApiError::not_found(format!("array {id} not found")));
        }
        all
    } else {
        vec![load_job(&s, id)?]
    };
    for j in &jobs {
        sess.require_job(j)?;
    }
    if !array && jobs[0].state == JobState::Running {
        return edit_running(&s, &sess, &jobs[0], &edit).await;
    }
    let editable: Vec<&Job> = jobs.iter().filter(|j| EDITABLE.contains(&j.state)).collect();
    if editable.is_empty() {
        let what = if array { format!("no task of array {id} is") } else { format!("job {id} is {}, not", jobs[0].state.as_str()) };
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "not_editable",
            format!("{what} waiting or queued"),
            "only jobs not yet placed can be edited (a running one: only resources.time and max_cost_usd); cancel it and submit again",
        ));
    }

    let mut edited = Vec::new();
    let mut skipped = Vec::new();
    let mut per_backend = Value::Null;
    for (n, old) in editable.into_iter().enumerate() {
        let mut j = old.clone();
        if let Some(t) = &edit.title {
            let t = t.trim();
            if t.is_empty() {
                return Err(ApiError::bad_request("`title` is empty", "say what the job is"));
            }
            j.title = t.chars().take(80).collect();
        }
        if let Some(d) = &edit.description {
            let len = d.chars().count();
            if len == 0 || len > 500 {
                return Err(ApiError::bad_request("`description` must be 1-500 characters", "one or two sentences: why the job is being run"));
            }
            j.description = d.clone();
        }
        if let Some(r) = &edit.resources {
            let mut req = crate::model::ResourcesReq::from(&j.resources);
            if let Some(v) = r.cpus {
                req.cpus = v;
            }
            if let Some(v) = r.mem_gb {
                req.mem_gb = v;
            }
            if let Some(v) = r.gpus {
                req.gpus = v;
            }
            if let Some(v) = &r.gpu_type {
                req.gpu_type = v.clone();
            }
            if let Some(v) = r.disk_gb {
                req.disk_gb = v;
            }
            if let Some(v) = &r.time {
                req.time = v.clone();
            }
            if let Some(v) = &r.regions {
                req.regions = v.clone().unwrap_or_default();
            }
            j.resources = req.check()?;
        }
        if let Some(b) = &edit.backends {
            j.backends = b.clone();
        }
        if let Some(p) = edit.priority {
            j.priority = p;
        }
        if let Some(m) = edit.max_cost_usd {
            if m.is_some_and(|m| !(m > 0.0 && m.is_finite())) {
                return Err(ApiError::bad_request("`max_cost_usd` must be positive", "e.g. 5, or null to keep the job off paid backends"));
            }
            j.spec.max_cost_usd = m;
        }
        if j.resources.no_time_limit && j.spec.max_cost_usd.is_none() {
            return Err(ApiError::bad_request(
                "a job with no time limit needs max_cost_usd",
                "give resources.time (e.g. \"2h\"), or keep max_cost_usd: the job runs until it has spent it",
            ));
        }
        // Checked as the submitting key: a guest's job (sandboxed) stays within the guest's policy.
        backends_known(&s, j.backends.as_ref())?;
        backend_allowed(&s, &j.key_fingerprint, j.spec.sandbox, j.backends.as_ref())?;
        if n == 0 {
            let plan = s.sched.plan(&j).await?;
            if plan.quotes.iter().all(|(_, q)| matches!(q, Quote::No { permanent: true, .. })) {
                let reasons: Vec<String> =
                    plan.quotes.iter().map(|(b, q)| format!("{b}: {}", quote_line(&s.tz, q).trim_start_matches("no: "))).collect();
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unplaceable",
                    "no backend can ever run this job as edited",
                    reasons.join("; "),
                ));
            }
            let lines: BTreeMap<String, String> = plan.quotes.iter().map(|(b, q)| (b.clone(), quote_line(&s.tz, q))).collect();
            per_backend = serde_json::to_value(lines).unwrap_or_default();
        }
        let reason = format!("edited by {}; waiting to be placed", sess.public_name());
        if s.sched.edit(&j, EDITABLE, &reason)? {
            tracing::info!("job {} edited by {} ({})", j.id, sess.name, sess.fingerprint);
            edited.push(j.id);
        } else {
            skipped.push(j.id); // placed (or cancelled) since it was read
        }
    }
    s.sched.kick();
    if !array {
        if edited.is_empty() {
            return Err(ApiError::new(StatusCode::CONFLICT, "not_editable", format!("job {id} was placed while it was being edited"), "check it with GET /v1/jobs/{id}; cancel and resubmit to change it"));
        }
        let j = load_job(&s, id)?;
        let mut v = job_view(&s.tz, &j, false, &sess);
        add_people(&s, &j, &mut v, &mut HashMap::new())?;
        v["per_backend"] = per_backend;
        return Ok(Json(v));
    }
    Ok(Json(json!({"edited": edited, "skipped": skipped, "per_backend": per_backend})))
}

/// `PATCH /v1/jobs/{id}` on a running job: a new time limit (from its start), and optionally a
/// new `max_cost_usd` to pay for it. On a paid backend the attempt's cost at the new limit
/// (billed since its instance was created) must stay within max_cost_usd and the key's monthly
/// cap. The backend moves the runner's limit and the instance's deadlines.
async fn edit_running(s: &AppState, sess: &Session, job: &Job, edit: &JobEdit) -> ApiResult<Json<Value>> {
    let refuse = |m: String| ApiError::new(StatusCode::CONFLICT, "not_editable", m, "a running job's resources.time (and max_cost_usd) can change, nothing else");
    if let Some(a) = &edit.adopted {
        let alone = edit.description.is_none() && edit.resources.is_none() && edit.backends.is_none() && edit.priority.is_none() && edit.max_cost_usd.is_none();
        if !alone {
            return Err(refuse("change `adopted` in an edit of its own (a new `title` may go with it)".into()));
        }
        return edit_adopted(s, sess, job, a, edit.title.as_deref()).await;
    }
    let r = edit.resources.as_ref();
    let other = edit.title.is_some()
        || edit.description.is_some()
        || edit.backends.is_some()
        || edit.priority.is_some()
        || r.is_some_and(|r| r.cpus.is_some() || r.mem_gb.is_some() || r.gpus.is_some() || r.gpu_type.is_some() || r.disk_gb.is_some() || r.regions.is_some());
    if other {
        return Err(refuse(format!("job {} is running", job.id)));
    }
    let Some(Some(time)) = r.and_then(|r| r.time.clone()) else {
        return Err(refuse(format!("job {} is running: give its new resources.time", job.id)));
    };
    let new_s = crate::model::parse_duration(&time)
        .ok_or_else(|| ApiError::bad_request(format!("`resources.time` {time:?} is not a duration"), "e.g. \"6h\": the whole limit, counted from the job's start"))?
        .as_secs();
    let now = Utc::now();
    let started = job.started_at.unwrap_or(now);
    let elapsed = (now - started).num_seconds().max(0) as u64;
    if new_s < elapsed + 60 {
        return Err(ApiError::bad_request(
            format!("the job has run {elapsed}s already; a new limit must leave it at least a minute"),
            "the limit counts from the job's start",
        ));
    }
    let mut j = job.clone();
    if let Some(m) = edit.max_cost_usd {
        match m {
            Some(m) if m > 0.0 && m.is_finite() => j.spec.max_cost_usd = Some(m),
            _ => return Err(ApiError::bad_request("a running job's `max_cost_usd` must be positive", "e.g. 20")),
        }
    }
    let name = job.backend.clone().unwrap_or_default();
    let backend = s.sched.backend(&name).ok_or_else(|| refuse(format!("job {} has no backend it runs on", job.id)))?;
    let mut cost = None;
    if backend.is_paid()
        && let Some((rate, billed_since)) = s.sched.store.open_cost(job.id)?
    {
        let hours = ((started - billed_since).num_seconds().max(0) as u64 + new_s) as f64 / 3600.0;
        let c = (rate * hours * 100.0).ceil() / 100.0;
        if let Some(max) = j.spec.max_cost_usd
            && c > max
        {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "over_max_cost",
                format!("~${c:.2} at ${rate:.2}/h for a {time} limit is over max_cost_usd {max}"),
                "raise max_cost_usd in the same edit",
            ));
        }
        let policy = s.sched.store.key_policy(&job.key_fingerprint)?;
        if let Some(cap) = policy.limits.get(&name).and_then(|l| l.usd_per_month) {
            let u = s.sched.key_usage(&job.key_fingerprint, &name, job.id)?;
            if u.committed + c > cap {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "over_key_limit",
                    format!("~${c:.2} would pass the key's monthly limit of ${cap:.2} on {name}: ${:.2} spent or committed this month", u.committed),
                    "ask for a shorter limit, or ask the network's owner to raise the cap",
                ));
            }
        }
        cost = Some(c);
    }
    backend
        .set_time_limit(job, new_s)
        .await
        .map_err(|e| ApiError::new(StatusCode::CONFLICT, "not_editable", format!("{e:#}"), "cancel it and submit again with a longer resources.time"))?;
    j.resources.time_s = new_s;
    j.resources.no_time_limit = false;
    let finish = started + chrono::Duration::seconds(new_s as i64);
    if !s.sched.store.set_running_limit(&j, finish)? {
        return Err(ApiError::new(StatusCode::CONFLICT, "not_editable", format!("job {} ended while its limit was being changed", job.id), ""));
    }
    tracing::info!("job {} time limit set to {new_s}s by {} ({})", job.id, sess.name, sess.fingerprint);
    let j = load_job(s, job.id)?;
    let mut v = job_view(&s.tz, &j, false, sess);
    add_people(s, &j, &mut v, &mut HashMap::new())?;
    v["estimated_cost_usd"] = cost.into();
    Ok(Json(v))
}

/// Changes which run a running adopted job follows: the GPUs it uses (its resources and price
/// become its share of the instance from now on; what it cost so far stays), the check that it
/// still runs, its log, and the job's title.
async fn edit_adopted(s: &AppState, sess: &Session, job: &Job, a: &AdoptedEdit, title: Option<&str>) -> ApiResult<Json<Value>> {
    sess.require_not_guest("edit adopted jobs")?;
    let mut handle = job.handle.clone().unwrap_or(Value::Null);
    if handle.get("adopted").is_none() {
        return Err(ApiError::new(StatusCode::CONFLICT, "not_editable", format!("job {} isn't adopted", job.id), "`adopted` is for jobs made with compute adopt"));
    }
    if let Some(rw) = &a.running_while {
        if rw.trim().is_empty() || rw.len() > 1000 {
            return Err(ApiError::bad_request("`running_while` must be a shell command (1-1000 characters)", "e.g. \"kill -0 12345\": succeeds while the run goes on"));
        }
        handle["adopted"]["running_while"] = json!(rw);
    }
    if let Some(log) = &a.log {
        if !log.starts_with('/') || log.contains('\n') || log.len() > 500 {
            return Err(ApiError::bad_request("`log` must be an absolute path on the instance", ""));
        }
        handle["adopted"]["log"] = json!(log);
    }
    let title = title.map(|t| t.trim().chars().take(80).collect::<String>());
    if title.as_deref() == Some("") {
        return Err(ApiError::bad_request("`title` is empty", ""));
    }
    let mut share = None;
    if let Some(gpus) = &a.gpus {
        let sh = adopt_share(&handle["instance"]["offer"], Some(gpus))?;
        adopt_gpus_free(s, handle["instance"]["provider_id"].as_str().unwrap_or_default(), job.id, Some(gpus))?;
        handle["adopted"]["gpus"] = json!(gpus);
        share = Some(sh);
    }
    if !s.sched.store.update_job_if(job.id, &[JobState::Running], crate::store::JobUpdate { handle: Some(Some(handle)), ..Default::default() })? {
        return Err(ApiError::new(StatusCode::CONFLICT, "not_editable", format!("job {} ended meanwhile", job.id), ""));
    }
    if let Some(t) = &title {
        s.sched.store.set_title(job.id, t)?;
    }
    if let Some(sh) = share {
        let mut r = job.resources.clone();
        r.gpus = sh.gpus;
        r.cpus = sh.cpus;
        r.mem_mb = sh.mem_mb;
        s.sched.store.set_resources(job.id, &r)?;
        if s.sched.store.open_cost(job.id)?.is_some() {
            s.sched.store.cost_start(job.id, job.backend.as_deref().unwrap_or_default(), sh.usd_per_hour, Utc::now())?;
        }
    }
    tracing::info!("job {}: adopted run changed by {} (gpus {:?}, running_while {:?}, log {:?})", job.id, sess.name, a.gpus, a.running_while, a.log);
    let j = load_job(s, job.id)?;
    let mut v = job_view(&s.tz, &j, false, sess);
    add_people(s, &j, &mut v, &mut HashMap::new())?;
    Ok(Json(v))
}

// ------------------------------------------------------------------ backends

async fn backend_summary(s: &AppState, name: &str) -> ApiResult<Value> {
    let b = s.sched.backend(name).ok_or_else(|| ApiError::not_found(format!("backend {name} not found")))?;
    let c = b.config();
    let rt = s.sched.runtime(name);
    let (enabled, until) = s.sched.enabled(name)?;
    let queued = s
        .sched
        .store
        .jobs_in_states(&[JobState::Staging, JobState::Pending, JobState::Running])?
        .into_iter()
        .filter(|j| j.backend.as_deref() == Some(name))
        .count();
    let hardware = match (c.kind, b.capacity()) {
        (BackendKind::Local, Some(cap)) => format!("{} CPU / {} GB schedulable, {} {}", cap.cpus, cap.mem_gb, cap.os, cap.arch),
        (BackendKind::Local, None) => "not probed yet".to_string(),
        (BackendKind::Slurm, _) => format!(
            "Slurm; up to {} x {} GPUs per user, CPU partition {}",
            c.gpus,
            c.gpu_type.as_deref().unwrap_or("GPU"),
            c.slurm.as_ref().map(|s| s.cpu_partition.as_str()).unwrap_or("")
        ),
        (k, _) if b.cpu_jobs() => format!("{} GPU and CPU cloud (paid, per job), up to {} node(s) (CPU-only: 1)", k.as_str(), c.max_nodes),
        (k, _) => format!("{} GPU cloud (paid, per job), up to {} node(s)", k.as_str(), c.max_nodes),
    };
    Ok(json!({
        "name": name,
        "kind": c.kind.as_str(),
        "transport": c.transport().as_str(),
        "enabled": enabled,
        "enabled_until": fmt_opt(&s.tz, until),
        "reachable": rt.reachable,
        "hardware": hardware,
        "active_jobs": queued,
        "paid": b.is_paid(),
        "runtimes": b.runtimes(),
        "pricing": if b.is_paid() { b.pricing().map(|p| json!({"cheapest_per_gpu_hour": p.as_array().and_then(|a| a.iter().filter(|o| o["available"] == true).map(|o| o["usd_per_hour_per_gpu"].as_f64().unwrap_or(f64::INFINITY)).reduce(f64::min))})) } else { None },
    }))
}

async fn list_backends(State(s): State<AppState>, _sess: Session) -> ApiResult<Json<Value>> {
    let mut out = Vec::new();
    for b in &s.sched.backends {
        out.push(backend_summary(&s, b.name()).await?);
    }
    Ok(Json(json!({"backends": out})))
}

async fn get_backend(State(s): State<AppState>, _sess: Session, Path(name): Path<String>) -> ApiResult<Json<Value>> {
    let b = s.sched.backend(&name).ok_or_else(|| ApiError::not_found(format!("backend {name} not found")))?;
    let c = b.config();
    let rt = s.sched.runtime(&name);
    let (enabled, until) = s.sched.enabled(&name)?;
    let mut restrictions: Vec<String> = Vec::new();
    match c.kind {
        BackendKind::Local => match b.capacity() {
            Some(cap) => {
                restrictions.push(format!("scheduler may use {} CPUs / {} GB", cap.cpus, cap.mem_gb));
                restrictions.push(format!("os {} / {}", cap.os, cap.arch));
            }
            None => restrictions.push("not probed yet: capacity unknown".into()),
        },
        BackendKind::Slurm => {
            if let Some(sc) = &c.slurm {
                restrictions.push(format!(
                    "GPU jobs: partition {}, at most {} GPUs; a {}-GPU job takes a whole node ({} CPUs / {} MB)",
                    sc.gpu_partition, sc.max_gpus, sc.max_gpus, sc.node_cpus, sc.node_mem_mb
                ));
                restrictions.push(format!("CPU jobs: partition {} (qos {}), at most {} CPUs per task", sc.cpu_partition, sc.cpu_qos, sc.max_cpu_task_cpus));
                restrictions.push(format!("memory is requested as cpus x {} MB", sc.mem_per_cpu_mb));
            }
        }
        _ => {
            restrictions.push("paid: only for jobs that set max_cost_usd, after a dry-run quote".into());
            restrictions.push("GPU jobs only; runs a container image (container.image or container.build)".into());
            restrictions.push(format!("budget: at most ${:.2}/h across all cloud backends at once (GET /v1/budget)", s.sched.budget.hourly_usd));
            restrictions.push("outputs matching keep_outputs (default all) are copied to the coordinator, then the instance is deleted".into());
            if let Some(cc) = &c.cloud {
                if !cc.gpu_types.is_empty() {
                    restrictions.push(format!("GPU types allowed: {}", cc.gpu_types.join(", ")));
                }
                if c.kind == BackendKind::Modal {
                    restrictions.push(format!("prices from the rate table in hosts.toml ({})", cc.rates_date.clone().unwrap_or_else(|| "undated".into())));
                }
            }
        }
    }
    restrictions.push(format!("max_nodes = {}", c.max_nodes));
    restrictions.push(format!("runtimes: {}", b.runtimes().join(", ")));
    if let Some(cap) = c.data_cap_gb {
        restrictions.push(format!("dataset copies capped at {cap} GB (least recently used are evicted)"));
    }
    restrictions.extend(c.restrictions.iter().cloned());
    if !enabled {
        restrictions.push("currently disabled: takes no new jobs".into());
    }
    let mut availability = if enabled { s.sched.availability(&name).await } else { None };
    // What a cloud costs now and has cost this month.
    if b.is_paid()
        && let Some(Value::Object(a)) = availability.as_mut()
    {
        let (rate, spent) = s.sched.backend_spend(&name)?;
        a.insert("usd_per_hour_now".into(), round2(rate).into());
        a.insert("spent_this_month_usd".into(), round2(spent).into());
    }
    Ok(Json(json!({
        "name": name,
        "kind": c.kind.as_str(),
        "transport": c.transport().as_str(),
        "enabled": enabled,
        "enabled_until": fmt_opt(&s.tz, until),
        "reachable": rt.reachable,
        "last_error": rt.last_error,
        "hardware": rt.hardware,
        "availability": availability,
        "restrictions": restrictions,
        "pricing": b.pricing(),
        "refreshed_at": {
            "hardware": fmt_opt(&s.tz, rt.probed_at),
            "availability": fmt_opt(&s.tz, rt.availability_at),
        },
    })))
}

/// The user's jobs in a Slurm backend's queue, with their start estimates; jobs compute
/// submitted carry `compute_job`.
async fn backend_queue(State(s): State<AppState>, sess: Session, Path(name): Path<String>) -> ApiResult<Json<Value>> {
    sess.require_not_guest("read a backend's batch queue")?;
    let b = s.sched.backend(&name).ok_or_else(|| ApiError::not_found(format!("backend {name} not found")))?;
    if b.root().is_none() {
        return Ok(Json(json!({"jobs": [], "note": "not probed yet"})));
    }
    match tokio::time::timeout(Duration::from_secs(30), b.queue()).await {
        Ok(Ok(Some(v))) => Ok(Json(v)),
        Ok(Ok(None)) => Err(ApiError::bad_request(format!("{name} has no batch queue"), "only Slurm backends have one")),
        Ok(Err(e)) => Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "backend_unreachable", format!("{e:#}"), "try again shortly")),
        Err(_) => Err(ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "backend_unreachable", "squeue timed out", "try again shortly")),
    }
}

#[derive(Deserialize, Default)]
struct EnableReq {
    until: Option<String>,
}

/// Parses `until` as `HH:MM` (next occurrence, local time) or RFC 3339.
fn parse_until(tz: &Tz, s: &str) -> Option<DateTime<Utc>> {
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some(t.with_timezone(&Utc));
    }
    let time = NaiveTime::parse_from_str(s, "%H:%M").ok()?;
    let now = Utc::now().with_timezone(tz);
    let mut day = now.date_naive();
    if now.time() >= time {
        day = day.succ_opt()?;
    }
    tz.from_local_datetime(&day.and_time(time)).earliest().map(|t| t.with_timezone(&Utc))
}

async fn enable_backend(
    State(s): State<AppState>,
    sess: Session,
    Path(name): Path<String>,
    body: Option<Json<EnableReq>>,
) -> ApiResult<Json<Value>> {
    sess.require_not_guest("turn backends on or off")?;
    if s.sched.backend(&name).is_none() {
        return Err(ApiError::not_found(format!("backend {name} not found")));
    }
    let until = match body.and_then(|Json(b)| b.until) {
        Some(u) => Some(parse_until(&s.tz, &u).ok_or_else(|| ApiError::bad_request(format!("bad `until` {u:?}"), "use \"18:00\" or an RFC 3339 time"))?),
        None => None,
    };
    s.sched.store.set_backend_override(&name, true, until)?;
    s.sched.probe_now(&name).await;
    s.sched.kick();
    backend_summary(&s, &name).await.map(Json)
}

async fn disable_backend(State(s): State<AppState>, sess: Session, Path(name): Path<String>) -> ApiResult<Json<Value>> {
    sess.require_not_guest("turn backends on or off")?;
    if s.sched.backend(&name).is_none() {
        return Err(ApiError::not_found(format!("backend {name} not found")));
    }
    s.sched.store.set_backend_override(&name, false, None)?;
    let mut v = backend_summary(&s, &name).await?;
    v["note"] = "draining: running jobs finish, no new jobs start".into();
    Ok(Json(v))
}

// ------------------------------------------------------------------ users

impl Session {
    /// Deciding who may use the API takes the owner: a Cloudflare Access login on the
    /// dashboard. SSH keys (including guests') can't add or remove keys.
    fn require_owner(&self) -> ApiResult<()> {
        if self.dashboard() {
            return Ok(());
        }
        Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only the owner manages users, from the dashboard",
            "open the dashboard and sign in through Cloudflare Access",
        ))
    }
}

/// Whether a key named `name` (its allowed_signers principal) is a guest.
fn is_guest(s: &AppState, name: &str) -> bool {
    !s.owners.is_empty() && !s.owners.iter().any(|o| o == name)
}

/// A key's access: its stored policy, the backends it may use, and for each paid backend it may
/// use, its caps and what it has spent there this month.
fn key_access(s: &AppState, fingerprint: &str, guest: bool) -> ApiResult<Value> {
    let policy = s.sched.store.key_policy(fingerprint)?;
    let mut allowed = Vec::new();
    let mut limits = serde_json::Map::new();
    for b in &s.sched.backends {
        if !policy.allows(b.name(), b.is_paid(), guest) {
            continue;
        }
        allowed.push(b.name().to_string());
        if b.is_paid() {
            let l = policy.limits.get(b.name()).cloned().unwrap_or_default();
            let u = s.sched.key_usage(fingerprint, b.name(), 0)?;
            limits.insert(
                b.name().to_string(),
                json!({
                    "usd_per_hour": l.usd_per_hour,
                    "usd_per_month": l.usd_per_month,
                    "in_use_usd_per_hour": round2(u.usd_per_hour),
                    "spent_this_month_usd": round2(u.spent),
                    "committed_this_month_usd": round2(u.committed),
                }),
            );
        }
    }
    Ok(json!({"policy": policy, "allowed": allowed, "limits": limits}))
}

async fn list_users(State(s): State<AppState>, sess: Session) -> ApiResult<Json<Value>> {
    sess.require_owner()?;
    let users = crate::users::list(s.auth.allowed_signers())?;
    let mut out = Vec::with_capacity(users.len());
    for u in users {
        let guest = is_guest(&s, &u.name);
        let access = key_access(&s, &u.fingerprint, guest)?;
        let mut v = json!(u);
        v["owner"] = (!guest).into();
        v["access"] = access;
        out.push(v);
    }
    let backends: Vec<Value> = s.sched.backends.iter().map(|b| json!({"name": b.name(), "paid": b.is_paid()})).collect();
    // Owner keys' secrets, which the owner may share with other keys; names only.
    let mut secrets = Vec::new();
    for u in crate::users::list(s.auth.allowed_signers())? {
        if is_guest(&s, &u.name) {
            continue;
        }
        for i in s.sched.secrets.list(&u.fingerprint)? {
            secrets.push(json!({"key": u.fingerprint, "key_name": u.name, "name": i.name}));
        }
    }
    Ok(Json(json!({"users": out, "backends": backends, "secrets": secrets})))
}

/// Sets which backends a key may use and its spend caps on paid ones. `backends: null` goes
/// back to the default (owners every backend, guests the free ones).
async fn set_user_access(
    State(s): State<AppState>,
    sess: Session,
    Query(q): Query<FingerprintQuery>,
    body: Result<Json<crate::policy::KeyPolicy>, JsonRejection>,
) -> ApiResult<Json<Value>> {
    sess.require_owner()?;
    let Json(mut policy) = body.map_err(json_err)?;
    let users = crate::users::list(s.auth.allowed_signers())?;
    let Some(user) = users.iter().find(|u| u.fingerprint == q.fingerprint) else {
        return Err(ApiError::not_found(format!("no user with key {}", q.fingerprint)));
    };
    let known = |n: &str| s.sched.backend(n);
    if let Some(list) = &mut policy.backends {
        if let Some(bad) = list.iter().find(|n| known(n).is_none()) {
            return Err(ApiError::bad_request(format!("unknown backend {bad:?}"), "use names from GET /v1/backends"));
        }
        list.sort();
        list.dedup();
    }
    for (name, l) in &policy.limits {
        match known(name) {
            None => return Err(ApiError::bad_request(format!("unknown backend {name:?}"), "use names from GET /v1/backends")),
            Some(b) if !b.is_paid() => {
                return Err(ApiError::bad_request(format!("{name} is free"), "spend limits apply to paid backends only"));
            }
            _ => {}
        }
        for v in [l.usd_per_hour, l.usd_per_month].into_iter().flatten() {
            if !v.is_finite() || v < 0.0 {
                return Err(ApiError::bad_request(format!("limit {v} on {name} must be a number of dollars, 0 or more"), "leave it out for no limit"));
            }
        }
    }
    policy.limits.retain(|_, l| !l.is_empty());
    policy.secrets.sort();
    policy.secrets.dedup();
    policy.secrets.retain(|r| r.key != user.fingerprint); // its own needs no share
    for r in &policy.secrets {
        // Only owner keys' secrets can be shared: a guest's stay its own.
        let owner_key = users.iter().any(|u| u.fingerprint == r.key && !is_guest(&s, &u.name));
        if !owner_key || !s.sched.secrets.exists(&r.key, &r.name) {
            return Err(ApiError::bad_request(
                format!("no shareable secret {:?} of key {:?}", r.name, r.key),
                "share one of the `secrets` that GET /v1/users lists, as {\"key\", \"name\"}",
            ));
        }
    }
    s.sched.store.set_key_policy(&user.fingerprint, &policy)?;
    tracing::info!("access of {} ({}) set to {}", user.name, user.fingerprint, serde_json::to_string(&policy).unwrap_or_default());
    // Queued jobs may fit now (or not any more).
    s.sched.kick();
    let guest = is_guest(&s, &user.name);
    let mut v = json!(user);
    v["owner"] = (!guest).into();
    v["access"] = key_access(&s, &user.fingerprint, guest)?;
    Ok(Json(v))
}

#[derive(Deserialize)]
struct AddUserReq {
    name: String,
    public_key: String,
}

async fn add_user(State(s): State<AppState>, sess: Session, body: Result<Json<AddUserReq>, JsonRejection>) -> ApiResult<Json<Value>> {
    sess.require_owner()?;
    let Json(req) = body.map_err(json_err)?;
    let user = crate::users::add(s.auth.allowed_signers(), &req.name, &req.public_key)?;
    s.sched.store.set_key_name(&user.fingerprint, &user.name)?;
    Ok(Json(json!(user)))
}

#[derive(Deserialize)]
struct FingerprintQuery {
    fingerprint: String,
}

/// Removes a key and ends its sessions now, rather than when they expire.
async fn remove_user(State(s): State<AppState>, sess: Session, Query(q): Query<FingerprintQuery>) -> ApiResult<Json<Value>> {
    sess.require_owner()?;
    let removed = crate::users::remove(s.auth.allowed_signers(), &q.fingerprint)?;
    let ended = s.sched.store.delete_sessions(&q.fingerprint)?;
    // Its jobs that haven't started would otherwise still be placed, under the default access
    // once its policy is gone; running ones finish.
    let by = sess.public_name();
    let mut cancelled = 0;
    for j in s.sched.store.jobs_in_states(&[JobState::Waiting, JobState::Queued])? {
        if j.key_fingerprint == q.fingerprint && s.sched.cancel(&j, &by).await.is_ok() {
            s.sched.store.record_cancel(j.id, &by, &sess.public_key())?;
            cancelled += 1;
        }
    }
    s.sched.store.set_key_policy(&q.fingerprint, &Default::default())?;
    s.sched.kick();
    Ok(Json(json!({"removed": removed, "sessions_ended": ended, "jobs_cancelled": cancelled})))
}

/// The one-command setup (`curl -fsSL <url>/v1/install | sh`). Public: it holds no secrets, and
/// signs in with the caller's own key before fetching the skill.
async fn install_script(headers: HeaderMap, OriginalUri(uri): OriginalUri) -> Response {
    let url = crate::users::base_url(&headers, uri.path());
    (
        [(header::CONTENT_TYPE, "text/x-shellscript; charset=utf-8"), (header::CACHE_CONTROL, "no-store")],
        crate::users::install_script(&url),
    )
        .into_response()
}

async fn install_ps1(headers: HeaderMap, OriginalUri(uri): OriginalUri) -> Response {
    let url = crate::users::base_url(&headers, uri.path());
    (
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8"), (header::CACHE_CONTROL, "no-store")],
        crate::users::install_ps1(&url),
    )
        .into_response()
}

/// `<state>/cli/manifest.json`: `{"version", "files": {"<platform>": {"file", "sha256", "size"}}}`.
fn cli_manifest(s: &AppState) -> Option<Value> {
    let text = std::fs::read_to_string(s.sched.paths.cli_dir().join("manifest.json")).ok()?;
    serde_json::from_str::<Value>(&text).ok().filter(|m| m["version"].is_string())
}

fn no_cli() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "no_cli", "this network serves no compute CLI builds", "ask the network's owner to deploy them")
}

/// The CLI's version and builds. Public: the installer fetches the binary before signing in.
async fn cli_builds(State(s): State<AppState>, headers: HeaderMap, OriginalUri(uri): OriginalUri) -> ApiResult<Json<Value>> {
    let m = cli_manifest(&s).ok_or_else(no_cli)?;
    let url = crate::users::base_url(&headers, uri.path());
    let platforms: Vec<Value> = m["files"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(p, f)| json!({"platform": p, "url": format!("{url}/v1/cli/{p}"), "sha256": f["sha256"], "size": f["size"]}))
        .collect();
    Ok(Json(json!({"version": m["version"], "platforms": platforms})))
}

async fn cli_download(State(s): State<AppState>, Path(platform): Path<String>) -> ApiResult<Response> {
    let m = cli_manifest(&s).ok_or_else(no_cli)?;
    let name = m["files"][&platform]["file"].as_str().unwrap_or_default();
    // The manifest names a file in the cli directory, nothing else.
    if name.is_empty() || name.contains(['/', '\\']) || name.starts_with('.') {
        let known: Vec<&String> = m["files"].as_object().map(|f| f.keys().collect()).unwrap_or_default();
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("no compute build for {platform}"),
            format!("builds: {}", known.iter().map(|k| k.as_str()).collect::<Vec<_>>().join(", ")),
        ));
    }
    let file = tokio::fs::File::open(s.sched.paths.cli_dir().join(name)).await.map_err(|_| no_cli())?;
    let len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (header::CONTENT_LENGTH, len.to_string()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}\"")),
            (header::CACHE_CONTROL, "no-store".to_string()),
        ],
        Body::from_stream(ReaderStream::new(file)),
    )
        .into_response())
}

/// The compute skill for people using this network, with its URL filled in.
async fn guest_skill(_sess: Session, headers: HeaderMap, OriginalUri(uri): OriginalUri) -> Response {
    let url = crate::users::base_url(&headers, uri.path());
    (
        [(header::CONTENT_TYPE, "text/markdown; charset=utf-8"), (header::CACHE_CONTROL, "no-store")],
        crate::users::skill(&url),
    )
        .into_response()
}

// ------------------------------------------------------------------ secrets

/// The caller's own secrets, then those shared with it (`shared`: usable, not changeable). An
/// owner also sees the daemon's registry login (`daemon`), which only owners can replace.
async fn list_secrets(State(s): State<AppState>, sess: Session) -> ApiResult<Json<Value>> {
    let mut out = Vec::new();
    let mut seen = Vec::new();
    for i in s.sched.secrets.list(&sess.fingerprint)? {
        seen.push(i.name.clone());
        out.push(json!({"name": i.name, "keys": i.keys, "updated_at": fmt(&s.tz, i.updated_at)}));
    }
    for r in s.sched.secrets.shared_with(&s.sched.store, &sess.fingerprint)? {
        if seen.contains(&r.name) {
            continue; // its own of that name wins
        }
        seen.push(r.name.clone());
        if let Some(i) = s.sched.secrets.list(&r.key)?.into_iter().find(|i| i.name == r.name) {
            out.push(json!({"name": i.name, "keys": i.keys, "updated_at": fmt(&s.tz, i.updated_at), "shared": true}));
        }
    }
    if !sess.guest
        && let Some(n) = &s.sched.registry.secret
        && let Some(i) = s.sched.secrets.list(crate::secrets::DAEMON)?.into_iter().find(|i| &i.name == n)
    {
        out.push(json!({"name": i.name, "keys": i.keys, "updated_at": fmt(&s.tz, i.updated_at), "daemon": true}));
    }
    Ok(Json(json!({"secrets": out})))
}

#[derive(Deserialize)]
struct SecretReq {
    env: BTreeMap<String, String>,
}

/// Where `name` lives for this caller: the daemon's registry login for an owner, else the
/// caller's own namespace. A guest can't name the registry login at all.
fn secret_home(s: &AppState, sess: &Session, name: &str) -> ApiResult<String> {
    if s.sched.registry.secret.as_deref() == Some(name) {
        if sess.guest {
            return Err(ApiError::new(StatusCode::FORBIDDEN, "forbidden", format!("secret {name:?} is the daemon's registry login"), "pick another name"));
        }
        return Ok(crate::secrets::DAEMON.to_string());
    }
    Ok(sess.fingerprint.clone())
}

/// Stores a secret in the caller's own namespace: nobody else can use, see or replace it.
async fn put_secret(
    State(s): State<AppState>,
    sess: Session,
    Path(name): Path<String>,
    body: Result<Json<SecretReq>, JsonRejection>,
) -> ApiResult<Json<Value>> {
    sess.require_full()?;
    let Json(req) = body.map_err(json_err)?;
    let home = secret_home(&s, &sess, &name)?;
    let keys: Vec<String> = req.env.keys().cloned().collect();
    s.sched.secrets.put(&home, &name, req.env)?;
    Ok(Json(json!({"name": name, "keys": keys})))
}

async fn delete_secret(State(s): State<AppState>, sess: Session, Path(name): Path<String>) -> ApiResult<Json<Value>> {
    sess.require_full()?;
    let home = secret_home(&s, &sess, &name)?;
    if s.sched.secrets.delete(&home, &name)? {
        Ok(Json(json!({"deleted": name})))
    } else {
        Err(ApiError::not_found(format!("you have no secret {name}")))
    }
}

// ------------------------------------------------------------------ datasets

fn dataset_json(tz: &Tz, d: &crate::store::DatasetRow) -> Value {
    json!({
        "name": d.name,
        "version": d.version,
        "source": d.source,
        "size_bytes": d.size,
        "files": d.files,
        "description": d.description,
        "created_at": fmt(tz, d.created_at),
    })
}

async fn register_dataset(
    State(s): State<AppState>,
    sess: Session,
    body: Result<Json<crate::datasets::RegisterReq>, JsonRejection>,
) -> ApiResult<Response> {
    sess.require_full()?;
    let Json(req) = body.map_err(json_err)?;
    dataset_name_free(&s, &sess, &req.name)?;
    if sess.guest {
        use crate::datasets::Source;
        let forbid = |m: &str| ApiError::new(StatusCode::FORBIDDEN, "guest_sandbox", m.to_string(), "upload the data, or register it from Hugging Face or your own job's outputs");
        match &req.source {
            Source::HostPath { .. } => return Err(forbid("guest keys can't register directories on the hosts")),
            Source::Rclone { .. } => return Err(forbid("guest keys can't use the hosts' rclone remotes")),
            Source::JobOutputs { job, .. } => sess.require_job(&load_job(&s, *job)?)?,
            _ => {}
        }
    }
    let name = req.name.clone();
    let (row, new) = s.sched.register_dataset(req, &sess.fingerprint).await?;
    s.sched.store.claim("dataset", &name, &sess.fingerprint)?;
    let mut v = dataset_json(&s.tz, &row);
    v["new_version"] = new.into();
    Ok((if new { StatusCode::CREATED } else { StatusCode::OK }, Json(v)).into_response())
}

#[derive(Deserialize)]
struct UploadQuery {
    description: Option<String>,
}

async fn upload_dataset(
    State(s): State<AppState>,
    sess: Session,
    Path(name): Path<String>,
    Query(q): Query<UploadQuery>,
    headers: HeaderMap,
    body: Body,
) -> ApiResult<Response> {
    sess.require_full()?;
    dataset_name_free(&s, &sess, &name)?;
    let (row, new) = s.sched.upload_dataset(&name, q.description.unwrap_or_default(), content_length(&headers), body).await?;
    s.sched.store.claim("dataset", &name, &sess.fingerprint)?;
    let mut v = dataset_json(&s.tz, &row);
    v["new_version"] = new.into();
    Ok((if new { StatusCode::CREATED } else { StatusCode::OK }, Json(v)).into_response())
}

/// A guest may add versions only to dataset names that are new or its own.
fn dataset_name_free(s: &AppState, sess: &Session, name: &str) -> ApiResult<()> {
    if sess.guest && !s.sched.store.dataset_versions(Some(name))?.is_empty() && !sess.may_use(s, "dataset", name)? {
        return Err(ApiError::new(StatusCode::FORBIDDEN, "not_yours", format!("dataset {name} belongs to someone else"), "pick another name"));
    }
    Ok(())
}

async fn list_datasets(State(s): State<AppState>, sess: Session) -> ApiResult<Json<Value>> {
    let versions = s.sched.store.dataset_versions(None)?;
    let copies = s.sched.store.dataset_copies(None, None)?;
    let mut out: Vec<Value> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for d in &versions {
        if !seen.insert(d.name.clone()) {
            continue; // versions are newest first; list each name once
        }
        if !sess.may_use(&s, "dataset", &d.name)? {
            continue;
        }
        let count = versions.iter().filter(|x| x.name == d.name).count();
        let on: Vec<&str> = copies.iter().filter(|c| c.name == d.name && c.version == d.version).map(|c| c.backend.as_str()).collect();
        out.push(json!({
            "name": d.name,
            "latest": d.version,
            "versions": count,
            "size_bytes": d.size,
            "description": d.description,
            "copies_of_latest": on,
            "created_at": fmt(&s.tz, d.created_at),
        }));
    }
    Ok(Json(json!({"datasets": out})))
}

async fn get_dataset(State(s): State<AppState>, sess: Session, Path(name): Path<String>) -> ApiResult<Json<Value>> {
    let versions = s.sched.store.dataset_versions(Some(&name))?;
    if versions.is_empty() || !sess.may_use(&s, "dataset", &name)? {
        return Err(ApiError::not_found(format!("dataset {name} not found")));
    }
    let copies = s.sched.store.dataset_copies(None, Some(&name))?;
    Ok(Json(json!({
        "name": name,
        "versions": versions.iter().map(|d| {
            let mut v = dataset_json(&s.tz, d);
            v["copies"] = copies.iter().filter(|c| c.version == d.version).map(|c| json!({
                "backend": c.backend, "path": c.path, "size_bytes": c.size,
                "managed": c.owned, "last_used": fmt(&s.tz, c.last_used),
            })).collect::<Vec<_>>().into();
            v
        }).collect::<Vec<_>>(),
    })))
}

async fn delete_dataset_copy(State(s): State<AppState>, sess: Session, Path((name, backend)): Path<(String, String)>) -> ApiResult<Json<Value>> {
    sess.require_full()?;
    if !sess.may_use(&s, "dataset", &name)? {
        return Err(ApiError::new(StatusCode::FORBIDDEN, "not_yours", format!("dataset {name} belongs to someone else"), ""));
    }
    let n = s.sched.delete_dataset_copy(&name, &backend).await?;
    Ok(Json(json!({"deleted_copies": n, "backend": backend, "name": name})))
}

// ------------------------------------------------------------------ images

async fn list_images(State(s): State<AppState>, sess: Session) -> ApiResult<Json<Value>> {
    sess.require_not_guest("see image builds")?;
    let rows = s.sched.store.images(100)?;
    Ok(Json(json!({
        "registry": s.sched.registry.prefix(),
        "images": rows.iter().map(|i| json!({
            "tag": i.tag,
            "key": i.tag.rsplit(':').next(),
            "state": i.state,
            "dockerfile": i.dockerfile,
            "context": i.context,
            "builder": i.builder,
            "error": i.error,
            "created_at": fmt(&s.tz, i.created_at),
            "finished_at": fmt_opt(&s.tz, i.finished_at),
        })).collect::<Vec<_>>(),
    })))
}

async fn image_logs(State(s): State<AppState>, sess: Session, Path(key): Path<String>, Query(q): Query<LogQuery>) -> ApiResult<Json<Value>> {
    sess.require_not_guest("see image builds")?;
    if !key.chars().all(|c| c.is_ascii_hexdigit()) || key.is_empty() {
        return Err(ApiError::bad_request("bad image key", "use the `key` from GET /v1/images"));
    }
    let path = s.sched.paths.builds_dir().join(format!("{key}.log"));
    let data = tokio::fs::read(&path).await.unwrap_or_default();
    let offset = (q.offset.unwrap_or(0) as usize).min(data.len());
    let max = q.max_bytes.unwrap_or(65_536).clamp(1, 1_048_576) as usize;
    let end = (offset + max).min(data.len());
    let state = s.sched.store.images(500)?.into_iter().find(|i| i.tag.ends_with(&format!(":{key}"))).map(|i| i.state);
    Ok(Json(json!({
        "data": String::from_utf8_lossy(&data[offset..end]),
        "next_offset": end,
        "size": data.len(),
        "eof": state.as_deref() != Some("building") && end >= data.len(),
        "state": state,
    })))
}

// ------------------------------------------------------------------ reports

const REPORT_KINDS: &[&str] = &["bug", "docs", "feature"];
const REPORTS_PER_DAY: u32 = 30;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportReq {
    #[serde(default)]
    kind: Option<String>,
    title: String,
    body: String,
    #[serde(default)]
    job_id: Option<i64>,
}

fn report_json(tz: &Tz, r: &crate::store::ReportRow, sess: &Session) -> Value {
    let mut v = json!({
        "id": r.id,
        "kind": r.kind,
        "title": r.title,
        "body": r.body,
        "job_id": r.job_id,
        "reported_by": r.reporter,
        "state": r.state,
        "created_at": fmt(tz, r.created_at),
        "closed_at": fmt_opt(tz, r.closed_at),
        "closed_by": r.closed_by,
        "note": r.note,
        "resolution": r.resolution,
    });
    if !sess.guest {
        v["reported_by_key"] = r.fingerprint.clone().into();
    }
    v
}

/// A report about compute itself (the daemon, the API, the skill), for the network's owner.
async fn file_report(State(s): State<AppState>, sess: Session, body: Result<Json<ReportReq>, JsonRejection>) -> ApiResult<Response> {
    let Json(req) = body.map_err(json_err)?;
    let kind = req.kind.unwrap_or_else(|| "bug".into());
    if !REPORT_KINDS.contains(&kind.as_str()) {
        return Err(ApiError::bad_request(format!("unknown kind {kind:?}"), "use bug, docs or feature"));
    }
    let title = req.title.trim().to_string();
    let text = req.body.trim().to_string();
    if title.is_empty() || title.chars().count() > 200 {
        return Err(ApiError::bad_request("`title` must be 1-200 characters", "one line saying what's wrong"));
    }
    if text.is_empty() || text.chars().count() > 20_000 {
        return Err(ApiError::bad_request(
            "`body` must be 1-20000 characters",
            "what you did (the request, without secrets), what came back, what you expected",
        ));
    }
    if let Some(id) = req.job_id {
        sess.require_job(&load_job(&s, id)?)?;
    }
    let filed = s.sched.store.reports_since(&sess.fingerprint, Utc::now() - chrono::Duration::days(1))?;
    if filed >= REPORTS_PER_DAY {
        return Err(ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            format!("this key filed {filed} reports in the last day"),
            "tell the user about the problem instead; the owner reads the open reports",
        ));
    }
    let reporter = sess.public_name();
    let (id, at) = s.sched.store.insert_report(&crate::store::NewReport {
        kind: kind.clone(),
        title: title.clone(),
        body: text,
        job_id: req.job_id,
        reporter: reporter.clone(),
        fingerprint: sess.fingerprint.clone(),
    })?;
    tracing::info!("report {id} ({kind}) from {reporter}: {title}");
    Ok((StatusCode::CREATED, Json(json!({"id": id, "state": "open", "created_at": fmt(&s.tz, at)}))).into_response())
}

#[derive(Deserialize)]
struct ReportsQuery {
    state: Option<String>,
    limit: Option<u32>,
}

/// Owners and the dashboard see every report; a guest sees its own.
async fn list_reports(State(s): State<AppState>, sess: Session, Query(q): Query<ReportsQuery>) -> ApiResult<Json<Value>> {
    let state = match q.state.as_deref().unwrap_or("open") {
        "all" => None,
        st @ ("open" | "closed") => Some(st),
        other => return Err(ApiError::bad_request(format!("unknown state {other:?}"), "open, closed or all")),
    };
    let mine = sess.guest.then_some(sess.fingerprint.as_str());
    let rows = s.sched.store.reports(state, mine, q.limit.unwrap_or(50).min(500))?;
    Ok(Json(json!({"reports": rows.iter().map(|r| report_json(&s.tz, r, &sess)).collect::<Vec<_>>()})))
}

fn load_report(s: &AppState, sess: &Session, id: i64) -> ApiResult<crate::store::ReportRow> {
    match s.sched.store.report(id)? {
        Some(r) if !sess.guest || r.fingerprint == sess.fingerprint => Ok(r),
        _ => Err(ApiError::not_found(format!("report {id} not found"))),
    }
}

async fn get_report(State(s): State<AppState>, sess: Session, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    let r = load_report(&s, &sess, id)?;
    Ok(Json(report_json(&s.tz, &r, &sess)))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CloseReq {
    note: Option<String>,
    /// fixed (default), wont_fix, duplicate or not_a_bug.
    resolution: Option<String>,
}

const RESOLUTIONS: &[&str] = &["fixed", "wont_fix", "duplicate", "not_a_bug"];

async fn close_report(State(s): State<AppState>, sess: Session, Path(id): Path<i64>, body: Option<Json<CloseReq>>) -> ApiResult<Json<Value>> {
    sess.require_not_guest("close reports")?;
    load_report(&s, &sess, id)?;
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let resolution = req.resolution.unwrap_or_else(|| "fixed".into());
    if !RESOLUTIONS.contains(&resolution.as_str()) {
        return Err(ApiError::bad_request(format!("unknown resolution {resolution:?}"), RESOLUTIONS.join(", ")));
    }
    let note = req.note.map(|n| n.trim().chars().take(2000).collect::<String>()).filter(|n| !n.is_empty());
    if !s.sched.store.close_report(id, &sess.public_name(), note.as_deref(), &resolution)? {
        return Err(ApiError::bad_request(format!("report {id} is already closed"), ""));
    }
    let r = load_report(&s, &sess, id)?;
    Ok(Json(report_json(&s.tz, &r, &sess)))
}

#[derive(Deserialize)]
struct ReportWaitQuery {
    timeout: Option<u64>,
}

/// Returns once the report is closed (with the owner's note and resolution), or after
/// `timeout` seconds with `timed_out: true`; the reporter's agent repeats it to watch.
async fn wait_report(
    State(s): State<AppState>,
    sess: Session,
    Path(id): Path<i64>,
    Query(q): Query<ReportWaitQuery>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let max = if headers.contains_key("cf-ray") { PROXIED_WAIT_SECS } else { 900 };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(q.timeout.unwrap_or(600).min(max));
    loop {
        let r = load_report(&s, &sess, id)?;
        let closed = r.state == "closed";
        if closed || tokio::time::Instant::now() >= deadline {
            let mut v = report_json(&s.tz, &r, &sess);
            v["timed_out"] = (!closed).into();
            return Ok(Json(v));
        }
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_secs(2))).await;
    }
}

// ------------------------------------------------------------------ budget

async fn budget(State(s): State<AppState>, _sess: Session) -> ApiResult<Json<Value>> {
    let limit = s.sched.budget.hourly_usd;
    let in_use = s.sched.hourly_in_use()?;
    let since = Utc::now() - chrono::Duration::days(40);
    let rows = s.sched.store.costs_since(since)?;
    Ok(Json(json!({
        "hourly_usd": limit,
        "in_use_usd_per_hour": round2(in_use),
        "remaining_usd_per_hour": round2(limit - in_use),
        "spent_this_month_usd": round2(s.sched.spent_this_month()?),
        "jobs": rows.iter().rev().take(50).map(|(id, b, rate, st, en, cost)| json!({
            "job": id, "backend": b, "usd_per_hour": rate, "started_at": fmt(&s.tz, *st),
            "ended_at": fmt_opt(&s.tz, *en), "cost_usd": cost.map(round2),
        })).collect::<Vec<_>>(),
    })))
}

// ------------------------------------------------------------------ GPU watches

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WatchReq {
    title: Option<String>,
    backends: Option<Vec<String>>,
    gpu_type: Option<String>,
    gpus: Option<u32>,
    cpus: Option<u32>,
    mem_gb: Option<u32>,
    disk_gb: Option<u32>,
    regions: Option<Vec<String>>,
    max_usd_per_hour: Option<f64>,
    image: Option<String>,
    action: Option<String>,
    count: Option<u32>,
    hold_for: Option<String>,
    expires: Option<String>,
    job: Option<Value>,
}

fn watch_json(tz: &Tz, w: &crate::model::Watch) -> Value {
    let mut v = json!({
        "id": w.id,
        "title": w.title,
        "state": w.state,
        "action": w.action,
        "backends": w.backends,
        "want": w.want,
        "count": w.count,
        "left": w.left,
        "hold_for_s": w.hold_s,
        "owner": w.owner,
        "created_at": fmt(tz, w.created_at),
        "expires_at": fmt(tz, w.expires_at),
        "ended_at": fmt_opt(tz, w.ended_at),
        "in_stock": w.in_stock,
        "seen_count": w.seen_count,
        "sightings": w.sightings.iter().rev().map(|x| {
            let mut s = json!({"at": fmt(tz, x.at), "backend": x.backend, "gone_at": fmt_opt(tz, x.gone_at)});
            if let (Some(o), Value::Object(h)) = (s.as_object_mut(), serde_json::to_value(&x.hit).unwrap_or_default()) {
                o.extend(h);
            }
            s
        }).collect::<Vec<_>>(),
        "renting_on": w.renting_on,
        "jobs": w.jobs,
        "note": w.note,
    });
    if let Some(h) = &w.hold {
        let i = &h["instance"];
        v["hold"] = json!({
            "backend": h["backend"],
            "instance": i["name"],
            "gpu_type": i["offer"]["gpu_type"],
            "gpus": i["offer"]["gpus"],
            "region": i["offer"]["region"],
            "usd_per_hour": h["usd_per_hour"],
            "since": h["since"],
            "release_at": h["release_at"],
            "reserved_for": h["reserved_for"],
        });
    }
    if let Some(j) = &w.job {
        v["job"] = json!({"title": j.title, "command": j.command, "max_cost_usd": j.spec.max_cost_usd});
    }
    v
}

/// The job a deploy watch runs, checked as a submit is (owner keys only: no guest rules).
async fn watch_job(s: &AppState, sess: &Session, raw: Value) -> ApiResult<NewJob> {
    let mut req: JobRequest = serde_json::from_value(raw)
        .map_err(|e| ApiError::bad_request(format!("invalid job in the watch: {e}"), "the same fields as POST /v1/jobs"))?;
    if req.title.chars().count() > 80 {
        req.title = format!("{}…", req.title.chars().take(79).collect::<String>().trim_end());
    }
    let res = req.validate()?;
    if req.array.is_some() {
        return Err(ApiError::bad_request("a deploy watch runs one job per machine: no `array`", "set the watch's count instead"));
    }
    if req.max_cost_usd.is_none() {
        return Err(ApiError::bad_request("the watch's job needs max_cost_usd", "it runs on a paid backend"));
    }
    if res.nodes > 1 || res.gpus == 0 {
        return Err(ApiError::bad_request("a deploy watch's job runs on one GPU machine", "nodes 1, gpus 1 or more"));
    }
    if !s.sched.snapshots.exists(&req.snapshot) {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "snapshot_missing", format!("snapshot {} is not stored", req.snapshot), "upload it with POST /v1/snapshots first"));
    }
    s.sched.secrets.check(&s.sched.store, &sess.fingerprint, &req.secrets)?;
    let spec = build_spec(s, &req, false).await?;
    if spec.has_deps() {
        return Err(ApiError::bad_request("a deploy watch's job can't wait for other jobs", "drop after_ok/after_any/inputs"));
    }
    s.sched.snapshots.touch(&req.snapshot)?;
    Ok(NewJob {
        array_id: None,
        array_index: None,
        title: req.title.clone(),
        description: req.description.clone(),
        command: req.command.clone(),
        snapshot: req.snapshot.clone(),
        resources: res,
        backends: None,
        os: req.os.clone(),
        env: req.env.clone(),
        secrets: req.secrets.clone(),
        retries: req.retries,
        priority: req.priority,
        idempotency_key: None,
        key_fingerprint: sess.fingerprint.clone(),
        spec,
    })
}

async fn create_watch(State(s): State<AppState>, sess: Session, body: Result<Json<WatchReq>, JsonRejection>) -> ApiResult<Response> {
    sess.require_full()?;
    sess.require_not_guest("watch GPUs (holds rent machines)")?;
    let Json(req) = body.map_err(json_err)?;
    let action = req.action.clone().unwrap_or_else(|| "notify".into());
    if !crate::model::WATCH_ACTIONS.contains(&action.as_str()) {
        return Err(ApiError::bad_request(format!("unknown action {action:?}"), "notify, hold or deploy"));
    }
    let watchable: Vec<String> = s.sched.backends.iter().filter(|b| b.watchable()).map(|b| b.name().to_string()).collect();
    let backends = match req.backends.clone() {
        Some(list) if !list.is_empty() => {
            for b in &list {
                if !watchable.contains(b) {
                    return Err(ApiError::bad_request(format!("{b} can't be watched"), format!("cloud backends with a stock listing: {}", watchable.join(", "))));
                }
            }
            list
        }
        _ => watchable.clone(),
    };
    if backends.is_empty() {
        return Err(ApiError::bad_request("no backend here can be watched", "GPU watches need a RunPod or Lambda backend"));
    }
    let job = match (&action[..], req.job.clone()) {
        ("deploy", Some(raw)) => Some(watch_job(&s, &sess, raw).await?),
        ("deploy", None) => return Err(ApiError::bad_request("a deploy watch needs `job`", "the job request to run on the machine (as for POST /v1/jobs)")),
        (_, Some(_)) => return Err(ApiError::bad_request("`job` is only for action deploy", "")),
        _ => None,
    };
    let jr = job.as_ref().map(|j| &j.resources);
    let want = crate::model::StockWant {
        gpu_type: req.gpu_type.clone().filter(|t| !t.trim().is_empty()).or_else(|| jr.and_then(|r| r.gpu_type.clone())),
        gpus: req.gpus.or(jr.map(|r| r.gpus)).unwrap_or(1),
        cpus: req.cpus.or(jr.map(|r| r.cpus)).unwrap_or(0),
        mem_gb: req.mem_gb.or(jr.map(|r| r.mem_mb.div_ceil(1024) as u32)).unwrap_or(0),
        disk_gb: req.disk_gb.or(jr.map(|r| r.disk_mb.div_ceil(1024) as u32)).unwrap_or(0),
        regions: req.regions.clone().or(jr.map(|r| r.regions.clone())).unwrap_or_default(),
        max_usd_per_hour: req.max_usd_per_hour,
        image: req.image.clone().or_else(|| job.as_ref().and_then(|j| j.spec.container.as_ref().map(|c| c.image.clone()))),
    };
    if want.gpus == 0 || want.gpus > 16 {
        return Err(ApiError::bad_request("gpus must be 1-16", "GPUs on one machine"));
    }
    if let Some(r) = jr
        && r.gpus != want.gpus
    {
        return Err(ApiError::bad_request(format!("the watch asks for {} GPUs and its job for {}", want.gpus, r.gpus), "leave the watch's gpus out to use the job's"));
    }
    if let Some(i) = &want.image
        && !crate::model::valid_image_ref(i)
    {
        return Err(ApiError::bad_request(format!("invalid image {i:?}"), "registry/name:tag"));
    }
    if action != "notify" && want.max_usd_per_hour.is_none_or(|m| m <= 0.0) {
        return Err(ApiError::bad_request(
            "hold and deploy watches rent machines: set max_usd_per_hour",
            "the most the machine may cost per hour; it bills from the moment it is rented",
        ));
    }
    let dur = |v: &Option<String>, default: u64, max: u64, what: &str| -> ApiResult<u64> {
        match v {
            None => Ok(default),
            Some(t) => match crate::model::parse_duration(t).map(|d| d.as_secs()) {
                Some(secs) if secs > 0 && secs <= max => Ok(secs),
                _ => Err(ApiError::bad_request(format!("invalid {what} {t:?}"), format!("e.g. \"30m\", \"2h\"; at most {}h", max / 3600))),
            },
        }
    };
    let hold_s = dur(&req.hold_for, if action == "deploy" { 1800 } else { 3600 }, 7 * 86_400, "hold_for")?;
    let expires_s = dur(&req.expires, 7 * 86_400, 30 * 86_400, "expires")?;
    let count = req.count.unwrap_or(1);
    if count == 0 || count > 20 {
        return Err(ApiError::bad_request("count must be 1-20", "machines to rent before the watch is done"));
    }
    let now = Utc::now();
    let title = req.title.clone().filter(|t| !t.trim().is_empty()).unwrap_or_else(|| {
        format!("{} x{}", want.gpu_type.clone().unwrap_or_else(|| "any GPU".into()), want.gpus)
    });
    let w = crate::model::Watch {
        id: 0,
        title: title.chars().take(120).collect(),
        owner: sess.public_name(),
        fingerprint: sess.fingerprint.clone(),
        backends,
        want,
        action,
        count,
        left: count,
        hold_s,
        job,
        state: "watching".into(),
        created_at: now,
        expires_at: now + chrono::Duration::seconds(expires_s as i64),
        ended_at: None,
        in_stock: false,
        seen_count: 0,
        sightings: Vec::new(),
        rents: 0,
        renting_on: None,
        hold: None,
        jobs: Vec::new(),
        failures: 0,
        note: None,
    };
    let id = s.sched.store.insert_watch(&w)?;
    tracing::info!("watch {id} ({}) by {}: {}", w.action, w.owner, w.title);
    s.sched.kick();
    let w = s.sched.store.watch(id)?.ok_or_else(|| ApiError::not_found(format!("watch {id} vanished")))?;
    Ok((StatusCode::CREATED, Json(watch_json(&s.tz, &w))).into_response())
}

#[derive(Deserialize)]
struct WatchesQuery {
    state: Option<String>,
    limit: Option<u32>,
}

/// Owners and the dashboard see every watch; guests have none.
async fn list_watches(State(s): State<AppState>, sess: Session, Query(q): Query<WatchesQuery>) -> ApiResult<Json<Value>> {
    if sess.guest {
        return Ok(Json(json!({"watches": []})));
    }
    let all = match q.state.as_deref().unwrap_or("live") {
        "live" => false,
        "all" => true,
        other => return Err(ApiError::bad_request(format!("unknown state {other:?}"), "live or all")),
    };
    let rows = s.sched.store.watches(!all, q.limit.unwrap_or(50).min(500))?;
    Ok(Json(json!({"watches": rows.iter().map(|w| watch_json(&s.tz, w)).collect::<Vec<_>>()})))
}

fn load_watch(s: &AppState, sess: &Session, id: i64) -> ApiResult<crate::model::Watch> {
    match s.sched.store.watch(id)? {
        Some(w) if !sess.guest => Ok(w),
        _ => Err(ApiError::not_found(format!("watch {id} not found"))),
    }
}

async fn get_watch(State(s): State<AppState>, sess: Session, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    Ok(Json(watch_json(&s.tz, &load_watch(&s, &sess, id)?)))
}

/// Cancelling is a safe action: the dashboard may do it too.
async fn cancel_watch(State(s): State<AppState>, sess: Session, Path(id): Path<i64>) -> ApiResult<Json<Value>> {
    sess.require_not_guest("cancel watches")?;
    let w = load_watch(&s, &sess, id)?;
    if !w.live() {
        return Err(ApiError::bad_request(format!("watch {id} has already ended ({})", w.state), ""));
    }
    s.sched.cancel_watch(&w)?;
    tracing::info!("watch {id} cancelled by {}", sess.public_name());
    Ok(Json(watch_json(&s.tz, &load_watch(&s, &sess, id)?)))
}

#[derive(Deserialize)]
struct WatchWaitQuery {
    timeout: Option<u64>,
    /// Return once seen_count is above this (default: its value now).
    seen: Option<u32>,
}

/// Returns once the watched GPU is seen again (seen_count passes `seen`), or the watch changes
/// state or hands a machine to a job, or after `timeout` seconds with `timed_out: true`.
async fn wait_watch(
    State(s): State<AppState>,
    sess: Session,
    Path(id): Path<i64>,
    Query(q): Query<WatchWaitQuery>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let max = if headers.contains_key("cf-ray") { PROXIED_WAIT_SECS } else { 900 };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(q.timeout.unwrap_or(600).min(max));
    let first = load_watch(&s, &sess, id)?;
    let seen = q.seen.unwrap_or(first.seen_count);
    loop {
        let w = load_watch(&s, &sess, id)?;
        let changed = w.seen_count > seen || w.state != first.state || w.jobs.len() != first.jobs.len();
        if changed || tokio::time::Instant::now() >= deadline {
            let mut v = watch_json(&s.tz, &w);
            v["timed_out"] = (!changed).into();
            return Ok(Json(v));
        }
        tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_secs(1))).await;
    }
}

// ------------------------------------------------------------------ adopt

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdoptReq {
    backend: String,
    instance_id: String,
    title: String,
    #[serde(default)]
    description: String,
    running_while: String,
    log: Option<String>,
    outputs: Option<String>,
    exit_code_file: Option<String>,
    terminate: Option<bool>,
    time: Option<String>,
    max_cost_usd: Option<f64>,
    /// The instance's GPUs the run uses (`nvidia-smi` indices); absent: all of them.
    gpus: Option<Vec<u32>>,
}

/// What an adopted run counts as: its GPUs and its share of the instance's CPUs, memory and
/// price (all of them without `gpus`).
struct AdoptShare {
    gpus: u32,
    cpus: u32,
    mem_mb: u64,
    usd_per_hour: f64,
}

fn adopt_share(offer: &Value, gpus: Option<&[u32]>) -> ApiResult<AdoptShare> {
    let total = offer["gpus"].as_u64().unwrap_or(0) as u32;
    let cpus = offer["cpus"].as_u64().unwrap_or(0) as f64;
    let mem_mb = offer["mem_gb"].as_u64().unwrap_or(0) as f64 * 1024.0;
    let rate = offer["usd_per_hour"].as_f64().unwrap_or(0.0);
    let Some(g) = gpus else {
        return Ok(AdoptShare { gpus: total, cpus: cpus as u32, mem_mb: mem_mb as u64, usd_per_hour: rate });
    };
    let hint = "the instance's GPU indices the run uses, as nvidia-smi numbers them, e.g. [0, 1, 2, 3]";
    if g.is_empty() || total == 0 {
        return Err(ApiError::bad_request("`gpus` must list at least one GPU of an instance that has GPUs", hint));
    }
    if let Some(bad) = g.iter().find(|i| **i >= total) {
        return Err(ApiError::bad_request(format!("GPU {bad} isn't on the instance: it has {total} (0-{})", total - 1), hint));
    }
    if g.iter().collect::<HashSet<_>>().len() != g.len() {
        return Err(ApiError::bad_request("`gpus` lists a GPU twice", hint));
    }
    let share = g.len() as f64 / f64::from(total);
    Ok(AdoptShare { gpus: g.len() as u32, cpus: (cpus * share).round() as u32, mem_mb: (mem_mb * share).round() as u64, usd_per_hour: rate * share })
}

/// Refuses a run without `gpus` on an instance another adopted run is on, and GPUs another run
/// already lists. (One that counts the whole instance, from before `gpus`, is left to be set.)
fn adopt_gpus_free(s: &AppState, provider_id: &str, except: i64, gpus: Option<&[u32]>) -> ApiResult<()> {
    let taken = |m: String| ApiError::new(StatusCode::CONFLICT, "gpus_taken", m, "give `gpus`: the GPU indices this run uses, none of another run's");
    for (id, theirs) in crate::backend::cloud::adopted_on(&s.sched.store, provider_id, except)? {
        match (gpus, theirs) {
            (None, _) => return Err(taken(format!("job {id} already follows a run on this instance"))),
            (_, None) => {}
            (Some(g), Some(t)) => {
                if let Some(x) = g.iter().find(|i| t.contains(i)) {
                    return Err(taken(format!("GPU {x} is job {id}'s")));
                }
            }
        }
    }
    Ok(())
}

/// A job that follows a run on an instance launched outside compute.
async fn adopt_job(State(s): State<AppState>, sess: Session, body: Result<Json<AdoptReq>, JsonRejection>) -> ApiResult<Response> {
    sess.require_full()?;
    sess.require_not_guest("adopt instances")?;
    let Json(req) = body.map_err(json_err)?;
    let title = req.title.trim().chars().take(80).collect::<String>();
    if title.is_empty() {
        return Err(ApiError::bad_request("`title` is empty", "what the run is"));
    }
    if req.running_while.trim().is_empty() || req.running_while.len() > 1000 {
        return Err(ApiError::bad_request("`running_while` must be a shell command (1-1000 characters)", "e.g. \"pgrep -f train.py\": succeeds while the run goes on"));
    }
    let path_ok = |p: &Option<String>| p.as_deref().is_none_or(|p| (p.starts_with('/') || p == "~" || p.starts_with("~/")) && !p.contains('\n') && p.len() <= 500);
    if !path_ok(&req.log) || !path_ok(&req.outputs) || !path_ok(&req.exit_code_file) {
        return Err(ApiError::bad_request("log, outputs and exit_code_file must be absolute paths (or start with ~/)", ""));
    }
    if !req.instance_id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') || req.instance_id.is_empty() {
        return Err(ApiError::bad_request(format!("invalid instance_id {:?}", req.instance_id), "the provider's instance or pod id"));
    }
    let Some(b) = s.sched.backend(&req.backend) else {
        return Err(ApiError::bad_request(format!("unknown backend {:?}", req.backend), "GET /v1/backends"));
    };
    let time_s = match &req.time {
        None => 30 * 86_400,
        Some(t) => crate::model::parse_duration(t).map(|d| d.as_secs()).filter(|x| *x > 0).ok_or_else(|| ApiError::bad_request(format!("invalid time {t:?}"), "e.g. \"14h\""))?,
    };
    let spec = json!({
        "running_while": req.running_while,
        "log": req.log,
        "outputs": req.outputs,
        "exit_code_file": req.exit_code_file,
        "terminate": req.terminate.unwrap_or(true),
        "gpus": req.gpus,
    });
    let handle = b.adopt(&req.instance_id, &spec).await.map_err(|e| ApiError::new(StatusCode::UNPROCESSABLE_ENTITY, "cannot_adopt", format!("{e:#}"), "check the instance id, that it runs, and that the coordinator's ssh key is on it"))?;
    let offer = &handle["instance"]["offer"];
    let share = adopt_share(offer, req.gpus.as_deref())?;
    adopt_gpus_free(&s, handle["instance"]["provider_id"].as_str().unwrap_or_default(), 0, req.gpus.as_deref())?;
    let rate = share.usd_per_hour;
    let gpus = share.gpus;
    let nj = NewJob {
        array_id: None,
        array_index: None,
        title,
        description: req.description.clone(),
        command: format!("(adopted) running while: {}", req.running_while),
        snapshot: String::new(),
        resources: crate::model::Resources {
            nodes: 1,
            cpus: share.cpus,
            mem_mb: share.mem_mb,
            gpus,
            gpu_type: (gpus > 0).then(|| offer["gpu_type"].as_str().unwrap_or("").to_string()),
            time_s,
            disk_mb: 0,
            no_time_limit: false,
            regions: Vec::new(),
        },
        backends: Some(vec![req.backend.clone()]),
        os: None,
        env: Default::default(),
        secrets: Vec::new(),
        retries: 0,
        priority: 0,
        idempotency_key: None,
        key_fingerprint: sess.fingerprint.clone(),
        spec: crate::model::JobSpec { max_cost_usd: req.max_cost_usd, ..Default::default() },
    };
    let id = s.sched.store.insert_jobs_as(&[nj], Some(JobState::Running))?[0];
    let now = Utc::now();
    let name = handle["instance"]["name"].as_str().unwrap_or("").to_string();
    s.sched.store.update_job_if(
        id,
        &[JobState::Running],
        crate::store::JobUpdate {
            backend: Some(Some(req.backend.clone())),
            handle: Some(Some(handle.clone())),
            started_at: Some(Some(now)),
            last_seen: Some(Some(now)),
            reason: Some(Some(format!("adopted {name} ({}) on {}", req.instance_id, req.backend))),
            ..Default::default()
        },
    )?;
    s.sched.store.cost_start(id, &req.backend, rate, now)?;
    tracing::info!("job {id}: {} adopted {name} on {}", sess.public_name(), req.backend);
    s.sched.kick();
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": id,
            "state": "running",
            "instance": name,
            "gpu_type": offer["gpu_type"],
            "gpus": gpus,
            "gpu_indices": req.gpus,
            "usd_per_hour": rate,
            "terminate_when_done": req.terminate.unwrap_or(true),
        })),
    )
        .into_response())
}
