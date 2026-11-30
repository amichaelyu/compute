//! `GET /v1/fleet`: what every running job is using right now (CPU, memory, each GPU's load,
//! VRAM, power and temperature, free disk), what it costs, and an estimate of the compute it
//! does, with totals for the whole fleet, per user and per backend. Staging jobs are listed too
//! (a cloud instance bills while it stages) but have no samples yet.
//!
//! Samples are read from the backends (over ssh for most), all jobs at once with a short timeout
//! each, and the result is kept for a few seconds so many open dashboards don't each go to every
//! backend. Past that, the last result is still answered at once (for a few minutes) while a new
//! one is read in the background, so opening the page never waits on the backends unless nothing
//! has been read lately. A job whose read fails keeps its last sample, marked stale.

use crate::api::{AppState, Session};
use crate::error::ApiResult;
use crate::model::{Job, JobState};
use axum::Json;
use axum::extract::State;
use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// How long one job's sample may take to read before the fleet answers without it.
const FETCH_TIMEOUT: Duration = Duration::from_secs(4);
/// How long a computed fleet is served again before the backends are asked anew.
const CACHE_FOR: Duration = Duration::from_secs(5);
/// How long an older fleet is still answered at once while a new one is read in the background.
const SERVE_OLD_FOR: Duration = Duration::from_secs(600);
/// How long a job's last sample stands in when reading a new one fails.
const STALE_FOR: Duration = Duration::from_secs(180);

/// Peak dense BF16/FP16 tensor TFLOPS (FP32 accumulate, no sparsity) per GPU model, from the
/// vendors' spec sheets. Matched against the GPU's name ignoring case, longest name first, as a
/// whole word (so `A10` doesn't match `A100`). The RTX PRO Blackwell figures are the published
/// FP4 sparse "AI TOPS" divided by 8.
const PEAK_TFLOPS: &[(&str, f64)] = &[
    ("GB200", 2500.0),
    ("B200", 2250.0),
    ("GH200", 989.0),
    ("H200", 989.0),
    ("H100 NVL", 835.0),
    ("H100 PCIE", 756.0),
    ("H100 SXM", 989.0),
    ("H100 80GB HBM3", 989.0),
    // Plain "H100" (Modal, some clusters) is the SXM part.
    ("H100", 989.0),
    ("A100", 312.0),
    ("L40S", 362.0),
    ("L40", 181.0),
    ("L4", 121.0),
    ("RTX PRO 6000", 500.0),
    ("RTX PRO 5000", 268.0),
    ("RTX PRO 4500", 211.0),
    ("RTX PRO 4000", 156.0),
    ("RTX 6000 ADA", 364.0),
    ("RTX 2000 ADA", 48.0),
    ("RTX A6000", 155.0),
    ("RTX A5000", 111.0),
    ("RTX A4000", 77.0),
    ("A6000", 155.0),
    ("A40", 150.0),
    ("A10", 125.0),
    ("RTX 4090", 165.0),
    ("RTX 3090", 71.0),
    ("V100", 125.0),
    ("T4", 65.0),
];

/// Peak dense tensor TFLOPS of one GPU of this model; None when the model isn't in the table.
pub fn peak_tflops(model: &str) -> Option<f64> {
    let name = model.to_uppercase().replace(['_', '-'], " ");
    let mut table: Vec<&(&str, f64)> = PEAK_TFLOPS.iter().collect();
    table.sort_by_key(|(k, _)| std::cmp::Reverse(k.len()));
    table.into_iter().find(|(k, _)| word_match(&name, k)).map(|(_, v)| *v)
}

/// Whether `needle` occurs in `hay` with no letter or digit right before or after it.
fn word_match(hay: &str, needle: &str) -> bool {
    hay.match_indices(needle).any(|(i, _)| {
        let before = hay[..i].chars().next_back();
        let after = hay[i + needle.len()..].chars().next();
        !before.is_some_and(|c| c.is_ascii_alphanumeric()) && !after.is_some_and(|c| c.is_ascii_alphanumeric())
    })
}

/// One GPU in a runner sample (nvidia-smi); any field may be missing.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(default)]
struct GpuSample {
    index: Option<u32>,
    util_pct: Option<f64>,
    mem_used_mb: Option<f64>,
    mem_total_mb: Option<f64>,
    power_w: Option<f64>,
    temp_c: Option<f64>,
}

/// The runner's latest sample (`metrics.json`).
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(default)]
struct Sample {
    /// Unix seconds.
    t: i64,
    /// Percent of one core, summed over the job's processes.
    cpu_pct: f64,
    rss_mb: f64,
    gpus: Vec<GpuSample>,
    disk_free_gb: Option<f64>,
    host: Option<String>,
    /// Reading it failed this time; this is the last one that worked.
    stale: bool,
}

#[derive(Serialize, Clone, Debug)]
struct FleetJob {
    id: i64,
    title: String,
    state: JobState,
    /// What a staging job is doing (cloud backends).
    #[serde(skip_serializing_if = "Option::is_none")]
    stage: Option<String>,
    /// The submitting key's name (its fingerprint if the key is gone).
    user: String,
    backend: String,
    backend_kind: &'static str,
    started_at: Option<String>,
    nodes: u32,
    /// Requested per node.
    cpus: u32,
    mem_mb: u64,
    /// GPUs in all (per node × nodes), and their model: the rented offer's on a cloud, else
    /// the one asked for, else the backend's.
    gpus: u32,
    gpu_type: Option<String>,
    /// Peak dense BF16 TFLOPS of one GPU of that model (None: not in the table).
    peak_tflops_per_gpu: Option<f64>,
    sample: Option<Sample>,
    /// Why there's no fresh sample (the backend didn't answer in time, or failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    sample_error: Option<String>,
    cpu_cores_busy: Option<f64>,
    power_w: Option<f64>,
    vram_used_mb: Option<f64>,
    vram_total_mb: Option<f64>,
    /// Σ GPU utilisation × peak: an estimate, not measured FLOPs.
    est_tflops: Option<f64>,
    /// Paid backends: the instance's rate and what it has cost so far (earlier attempts too).
    usd_per_hour: Option<f64>,
    cost_usd: Option<f64>,
}

impl FleetJob {
    fn running(&self) -> bool {
        self.state == JobState::Running
    }

    /// GPUs it holds: as sampled once there's a sample, else as requested.
    fn gpu_count(&self) -> u32 {
        match &self.sample {
            Some(s) if !s.gpus.is_empty() => s.gpus.len() as u32,
            _ => self.gpus,
        }
    }
}

#[derive(Serialize, Default, Debug)]
struct Totals {
    jobs: u32,
    running: u32,
    staging: u32,
    cpus_requested: u32,
    cpu_cores_busy: f64,
    ram_used_mb: f64,
    ram_requested_mb: u64,
    /// GPUs held by running jobs, and how many of them are busy (≥ 5% utilisation).
    gpus: u32,
    gpus_busy: u32,
    vram_used_mb: f64,
    vram_total_mb: f64,
    power_w: f64,
    est_tflops: f64,
    /// What the GPUs could do flat out (known models only).
    peak_tflops: f64,
    /// GPUs whose model isn't in the TFLOPS table: left out of both TFLOPS figures.
    gpus_unknown_model: u32,
    usd_per_hour: f64,
    cost_usd: f64,
    /// Free disk summed over the distinct hosts the jobs run on.
    disk_free_gb: f64,
}

fn round(x: f64, places: i32) -> f64 {
    let m = 10f64.powi(places);
    (x * m).round() / m
}

impl Totals {
    fn of<'a>(jobs: impl IntoIterator<Item = &'a FleetJob>) -> Totals {
        let mut t = Totals::default();
        let mut hosts: HashMap<(String, String), f64> = HashMap::new();
        for j in jobs {
            t.jobs += 1;
            t.usd_per_hour += j.usd_per_hour.unwrap_or(0.0);
            t.cost_usd += j.cost_usd.unwrap_or(0.0);
            if !j.running() {
                t.staging += 1;
                continue;
            }
            t.running += 1;
            t.cpus_requested += j.cpus * j.nodes;
            t.ram_requested_mb += j.mem_mb * j.nodes as u64;
            let gpus = j.gpu_count();
            t.gpus += gpus;
            if j.peak_tflops_per_gpu.is_none() {
                t.gpus_unknown_model += gpus;
            }
            t.peak_tflops += j.peak_tflops_per_gpu.unwrap_or(0.0) * gpus as f64;
            t.cpu_cores_busy += j.cpu_cores_busy.unwrap_or(0.0);
            t.power_w += j.power_w.unwrap_or(0.0);
            t.vram_used_mb += j.vram_used_mb.unwrap_or(0.0);
            t.vram_total_mb += j.vram_total_mb.unwrap_or(0.0);
            t.est_tflops += j.est_tflops.unwrap_or(0.0);
            if let Some(s) = &j.sample {
                t.ram_used_mb += s.rss_mb;
                t.gpus_busy += s.gpus.iter().filter(|g| g.util_pct.unwrap_or(0.0) >= 5.0).count() as u32;
                if let (Some(host), Some(free)) = (&s.host, s.disk_free_gb) {
                    hosts.insert((j.backend.clone(), host.clone()), free);
                }
            }
        }
        t.disk_free_gb = hosts.values().sum();
        t.cpu_cores_busy = round(t.cpu_cores_busy, 1);
        t.ram_used_mb = t.ram_used_mb.round();
        t.vram_used_mb = t.vram_used_mb.round();
        t.vram_total_mb = t.vram_total_mb.round();
        t.power_w = t.power_w.round();
        t.est_tflops = round(t.est_tflops, 1);
        t.peak_tflops = round(t.peak_tflops, 1);
        t.usd_per_hour = round(t.usd_per_hour, 2);
        t.cost_usd = round(t.cost_usd, 2);
        t.disk_free_gb = round(t.disk_free_gb, 1);
        t
    }
}

/// The last computed fleet (each job with its key's fingerprint, for guests' filter) and the
/// last good sample of each job.
#[derive(Default)]
struct Cache {
    at: Option<Instant>,
    generated_at: Option<DateTime<Utc>>,
    jobs: Arc<Vec<(String, FleetJob)>>,
    last: HashMap<i64, (Instant, Sample)>,
}

fn cache() -> &'static Mutex<Cache> {
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Held while the backends are read, so only one read runs at a time (the cache itself stays
/// free for answering meanwhile).
fn reading() -> &'static Mutex<()> {
    static READING: OnceLock<Mutex<()>> = OnceLock::new();
    READING.get_or_init(Default::default)
}

type Snapshot = (DateTime<Utc>, Arc<Vec<(String, FleetJob)>>);

/// The cached fleet if it is younger than `max`.
async fn cached(max: Duration) -> Option<Snapshot> {
    let c = cache().lock().await;
    match (c.at, c.generated_at) {
        (Some(at), Some(gen_at)) if at.elapsed() < max => Some((gen_at, c.jobs.clone())),
        _ => None,
    }
}

/// Every running and staging job with its latest sample and cost: at most `CACHE_FOR` old, or
/// up to `SERVE_OLD_FOR` old while a new one is read in the background.
async fn snapshot(s: &AppState) -> ApiResult<Snapshot> {
    if let Some(fresh) = cached(CACHE_FOR).await {
        return Ok(fresh);
    }
    if let Some(old) = cached(SERVE_OLD_FOR).await {
        if reading().try_lock().is_ok() {
            let s = s.clone();
            tokio::spawn(async move {
                if let Err(e) = read(&s).await {
                    tracing::warn!("fleet: reading the backends failed: {}", e.message);
                }
            });
        }
        return Ok(old);
    }
    read(s).await
}

/// Reads every job's sample from its backend and caches the result. Callers that arrive while a
/// read runs wait for it instead of starting their own.
async fn read(s: &AppState) -> ApiResult<Snapshot> {
    let _reading = reading().lock().await;
    if let Some(fresh) = cached(CACHE_FOR).await {
        return Ok(fresh);
    }
    let jobs = s.sched.store.jobs_in_states(&[JobState::Running, JobState::Staging])?;
    let now = Utc::now();
    // Open cost rows: (rate, cost so far).
    let costs: HashMap<i64, (f64, f64)> = s
        .sched
        .store
        .costs_since(now)?
        .into_iter()
        .filter(|r| r.4.is_none())
        .map(|(id, _, rate, started, _, prior)| {
            (id, (rate, prior.unwrap_or(0.0) + rate * (now - started).num_seconds().max(0) as f64 / 3600.0))
        })
        .collect();

    let reads = jobs.iter().filter(|j| j.state == JobState::Running).filter_map(|j| {
        let b = j.backend.as_deref().and_then(|n| s.sched.backend(n)).filter(|b| b.root().is_some())?;
        Some(async move {
            let r = match tokio::time::timeout(FETCH_TIMEOUT, b.metrics(j, 0)).await {
                Ok(Ok(v)) => match v.get("latest") {
                    Some(l) if !l.is_null() => serde_json::from_value::<Sample>(l.clone()).map(Some).map_err(|e| format!("unreadable sample: {e}")),
                    _ => Ok(None),
                },
                Ok(Err(e)) => Err(format!("{e:#}")),
                Err(_) => Err(format!("{} didn't answer within {} s", b.name(), FETCH_TIMEOUT.as_secs())),
            };
            (j.id, r)
        })
    });
    let reads: HashMap<i64, Result<Option<Sample>, String>> = join_all(reads).await.into_iter().collect();

    let mut c = cache().lock().await;
    let live: HashSet<i64> = jobs.iter().map(|j| j.id).collect();
    c.last.retain(|id, (at, _)| live.contains(id) && at.elapsed() < STALE_FOR);
    let mut names: HashMap<String, String> = HashMap::new();
    let mut out = Vec::with_capacity(jobs.len());
    for j in &jobs {
        let (sample, sample_error) = match reads.get(&j.id) {
            Some(Ok(Some(sm))) => {
                c.last.insert(j.id, (Instant::now(), sm.clone()));
                (Some(sm.clone()), None)
            }
            Some(Ok(None)) => (None, None),
            Some(Err(e)) => (c.last.get(&j.id).map(|(_, sm)| Sample { stale: true, ..sm.clone() }), Some(e.clone())),
            None => (None, None),
        };
        let user = match names.get(&j.key_fingerprint) {
            Some(n) => n.clone(),
            None => {
                let n = s.sched.store.key_name(&j.key_fingerprint)?.unwrap_or_else(|| j.key_fingerprint.clone());
                names.insert(j.key_fingerprint.clone(), n.clone());
                n
            }
        };
        out.push((j.key_fingerprint.clone(), fleet_job(s, j, user, sample, sample_error, costs.get(&j.id).copied())));
    }
    c.at = Some(Instant::now());
    c.generated_at = Some(now);
    c.jobs = Arc::new(out);
    Ok((now, c.jobs.clone()))
}

fn fleet_job(s: &AppState, j: &Job, user: String, sample: Option<Sample>, sample_error: Option<String>, cost: Option<(f64, f64)>) -> FleetJob {
    let backend = j.backend.as_deref().and_then(|n| s.sched.backend(n));
    let r = &j.resources;
    let gpu_type = if r.gpus == 0 {
        None
    } else {
        j.handle
            .as_ref()
            .and_then(|h| h.pointer("/instance/offer/gpu_type"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| r.gpu_type.clone())
            .or_else(|| backend.as_ref().and_then(|b| b.config().gpu_type.clone()))
    };
    let peak = gpu_type.as_deref().and_then(peak_tflops);
    let gpus = &sample.as_ref().map(|s| s.gpus.clone()).unwrap_or_default();
    let sum = |f: fn(&GpuSample) -> Option<f64>| -> Option<f64> {
        let vals: Vec<f64> = gpus.iter().filter_map(f).collect();
        (!vals.is_empty()).then(|| vals.iter().sum())
    };
    let est_tflops = peak.and_then(|p| sum(|g| g.util_pct).map(|u| round(u / 100.0 * p, 1)));
    FleetJob {
        id: j.id,
        title: j.title.clone(),
        state: j.state,
        stage: if j.state == JobState::Staging { backend.as_ref().and_then(|b| b.staging_step(j.id)) } else { None },
        user,
        backend: j.backend.clone().unwrap_or_default(),
        backend_kind: backend.as_ref().map(|b| b.config().kind.as_str()).unwrap_or("unknown"),
        started_at: j.started_at.map(|t| t.with_timezone(&s.tz).to_rfc3339_opts(SecondsFormat::Secs, false)),
        nodes: r.nodes.max(1),
        cpus: r.cpus,
        mem_mb: r.mem_mb,
        gpus: r.gpus * r.nodes.max(1),
        gpu_type,
        peak_tflops_per_gpu: peak,
        cpu_cores_busy: sample.as_ref().map(|s| round(s.cpu_pct / 100.0, 2)),
        power_w: sum(|g| g.power_w).map(f64::round),
        vram_used_mb: sum(|g| g.mem_used_mb),
        vram_total_mb: sum(|g| g.mem_total_mb),
        est_tflops,
        usd_per_hour: cost.map(|(rate, _)| round(rate, 2)),
        cost_usd: cost.map(|(_, so_far)| round(so_far, 2)),
        sample,
        sample_error,
    }
}

/// `GET /v1/fleet`. Owners and dashboard sessions see every job; guest keys only their own.
pub async fn fleet(State(s): State<AppState>, sess: Session) -> ApiResult<Json<Value>> {
    let (generated_at, all) = snapshot(&s).await?;
    let jobs: Vec<&FleetJob> = all.iter().filter(|(fp, _)| !sess.guest || *fp == sess.fingerprint).map(|(_, j)| j).collect();
    let mut by_user: BTreeMap<&str, Vec<&FleetJob>> = BTreeMap::new();
    let mut by_backend: BTreeMap<&str, Vec<&FleetJob>> = BTreeMap::new();
    for j in &jobs {
        by_user.entry(&j.user).or_default().push(j);
        by_backend.entry(&j.backend).or_default().push(j);
    }
    let group = |name: &str, kind: Option<&str>, js: &[&FleetJob]| {
        let mut v = serde_json::to_value(Totals::of(js.iter().copied())).unwrap_or_default();
        v["name"] = name.into();
        if let Some(k) = kind {
            v["kind"] = k.into();
        }
        v
    };
    Ok(Json(json!({
        "generated_at": generated_at.with_timezone(&s.tz).to_rfc3339_opts(SecondsFormat::Secs, false),
        "jobs": jobs,
        "totals": Totals::of(jobs.iter().copied()),
        "by_user": by_user.iter().map(|(n, js)| group(n, None, js)).collect::<Vec<_>>(),
        "by_backend": by_backend.iter().map(|(n, js)| group(n, js.first().map(|j| j.backend_kind), js)).collect::<Vec<_>>(),
    })))
}
