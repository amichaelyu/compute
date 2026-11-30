//! GPU watches: the scheduler polls cloud backends' stock for a GPU (through each backend's
//! capacity watcher, as fast as the provider's rate limits allow) and, when it comes into stock:
//!
//! - `notify`: records the sighting (and when it went again), shown in the API and dashboard;
//! - `hold`: rents the machine and keeps it idle, for up to `hold_s`, until a job of the same key
//!   that fits it is placed: that job takes it without waiting for capacity or a boot;
//! - `deploy`: rents the machine, then submits the watch's job onto it.
//!
//! Holds bill from the moment they're rented, count against `budget.hourly_usd`, and show in
//! `GET /v1/budget` under negative ids (a watch's id x 1000 + its rent number, negated).

use crate::backend::{Backend, NoCapacity};
use crate::model::{JobState, Sighting, StockHit, Watch};
use crate::scheduler::Scheduler;
use anyhow::Result;
use chrono::Utc;
use std::sync::Arc;

/// Failed rentals (other than for lack of capacity) before a watch gives up.
const MAX_FAILURES: u32 = 3;
/// Sightings kept per watch.
const MAX_SIGHTINGS: usize = 50;

impl Scheduler {
    /// One pass over the live watches; called every scheduler tick, before placement, so a
    /// machine rented for a watch is offered to queued jobs in the same tick.
    pub(crate) async fn tick_watches(self: &Arc<Self>) -> Result<()> {
        let now = Utc::now();
        for w in self.store.watches(true, 500)? {
            match w.state.as_str() {
                "watching" => {
                    if now >= w.expires_at {
                        self.end_watch(w.id, "expired", None)?;
                        continue;
                    }
                    let hit = self.watch_stock(&w).await;
                    self.record_sighting(&w, hit.as_ref().map(|(b, h)| (b.name().to_string(), h.clone())))?;
                    if w.action == "notify" {
                        continue;
                    }
                    let Some((b, h)) = hit else { continue };
                    let in_use = self.hourly_in_use()?;
                    if in_use + h.usd_per_hour > self.budget.hourly_usd {
                        let note = format!(
                            "{} x{} is in stock on {} at ${:.2}/h, but ${in_use:.2}/h of the ${:.2}/h cloud limit is in use",
                            h.gpu_type,
                            h.gpus,
                            b.name(),
                            h.usd_per_hour,
                            self.budget.hourly_usd
                        );
                        if w.note.as_deref() != Some(note.as_str()) {
                            self.store.update_watch(w.id, |w| w.note = Some(note))?;
                        }
                        continue;
                    }
                    self.spawn_rent(w, b);
                }
                "renting" => {
                    // Its rental task is gone: the daemon restarted while it ran.
                    if !self.watch_busy(w.id, None) {
                        let _ = self.store.cost_end(w.cost_id(w.rents), now);
                        self.store.update_watch(w.id, |w| {
                            w.state = "watching".into();
                            w.renting_on = None;
                            w.note = Some("the daemon restarted while renting; watching again".into());
                        })?;
                    }
                }
                "holding" => self.tick_hold(&w).await?,
                _ => {}
            }
        }
        Ok(())
    }

    /// The first backend (in the watch's order) with the GPU in stock now.
    async fn watch_stock(&self, w: &Watch) -> Option<(Arc<dyn Backend>, StockHit)> {
        for name in &w.backends {
            let Some(b) = self.backend(name) else { continue };
            if !b.watchable() || !self.enabled(name).map(|e| e.0).unwrap_or(false) {
                continue;
            }
            match b.stock(&w.want).await {
                Ok(Some(h)) => return Some((b, h)),
                Ok(None) => {}
                Err(e) => tracing::debug!("watch {} on {name}: {e:#}", w.id),
            }
        }
        None
    }

    /// Records the GPU coming into stock, or going, when that changed since the last poll.
    fn record_sighting(&self, w: &Watch, seen: Option<(String, StockHit)>) -> Result<()> {
        if seen.is_some() == w.in_stock {
            return Ok(());
        }
        let now = Utc::now();
        self.store.update_watch(w.id, |w| match seen {
            Some((backend, hit)) => {
                tracing::info!("watch {}: {} x{} in stock on {backend} at ${:.2}/h", w.id, hit.gpu_type, hit.gpus, hit.usd_per_hour);
                w.in_stock = true;
                w.seen_count += 1;
                w.sightings.push(Sighting { at: now, backend, hit, gone_at: None });
                let extra = w.sightings.len().saturating_sub(MAX_SIGHTINGS);
                w.sightings.drain(..extra);
            }
            None => {
                w.in_stock = false;
                if let Some(s) = w.sightings.last_mut() {
                    s.gone_at = Some(now);
                }
            }
        })?;
        Ok(())
    }

    /// In-memory record of watches with a task running (renting or releasing).
    fn watch_busy(&self, id: i64, set: Option<bool>) -> bool {
        let mut t = self.watch_tasks.lock().unwrap_or_else(|e| e.into_inner());
        match set {
            Some(true) => !t.insert(id),
            Some(false) => t.remove(&id),
            None => t.contains(&id),
        }
    }

    /// Rents a machine for `w` on `b` in the background.
    fn spawn_rent(self: &Arc<Self>, w: Watch, b: Arc<dyn Backend>) {
        if self.watch_busy(w.id, Some(true)) {
            return;
        }
        let me = self.clone();
        tokio::spawn(async move {
            let backend = b.name().to_string();
            let started = me.store.update_watch(w.id, |w| {
                if w.state == "watching" {
                    w.state = "renting".into();
                    w.rents += 1;
                    w.renting_on = Some(backend.clone());
                    w.note = Some(format!("renting {} x{} on {backend}", w.want.gpu_type.as_deref().unwrap_or("GPU"), w.want.gpus));
                }
            });
            let w = match started {
                Ok(Some(w)) if w.state == "renting" => w,
                _ => {
                    me.watch_busy(w.id, Some(false));
                    return;
                }
            };
            tracing::info!("watch {}: renting on {backend}", w.id);
            let r = b.rent_hold(&w, w.hold_s).await;
            match r {
                Ok(hold) => {
                    let name = hold["instance"]["name"].as_str().unwrap_or("").to_string();
                    let kept = me.store.update_watch(w.id, |w| {
                        if w.state == "renting" {
                            w.state = "holding".into();
                            w.hold = Some(hold.clone());
                            w.failures = 0;
                            w.note = Some(format!("holding {name} on {backend}"));
                        }
                    });
                    // Cancelled (or expired) while it booted: give it back.
                    if !matches!(kept, Ok(Some(ref w)) if w.state == "holding")
                        && let Err(e) = b.release_hold(&hold).await
                    {
                        tracing::warn!("watch {}: releasing {name}: {e:#}", w.id);
                    }
                }
                Err(e) => {
                    let no_capacity = e.chain().any(|c| c.is::<NoCapacity>());
                    let msg = crate::backend::tail(&format!("{e:#}"), 600);
                    tracing::warn!("watch {}: renting on {backend} failed: {msg}", w.id);
                    let _ = me.store.update_watch(w.id, |w| {
                        if w.state != "renting" {
                            return;
                        }
                        w.renting_on = None;
                        if !no_capacity {
                            w.failures += 1;
                        }
                        if w.failures >= MAX_FAILURES {
                            w.state = "failed".into();
                            w.ended_at = Some(Utc::now());
                            w.note = Some(format!("renting failed {} times; last: {msg}", w.failures));
                        } else {
                            w.state = "watching".into();
                            w.note = Some(format!("renting on {backend} failed ({msg}); watching again"));
                        }
                    });
                }
            }
            me.watch_busy(w.id, Some(false));
            me.kick();
        });
    }

    async fn tick_hold(self: &Arc<Self>, w: &Watch) -> Result<()> {
        let Some(hold) = w.hold.clone() else {
            self.store.update_watch(w.id, |w| w.state = "watching".into())?;
            return Ok(());
        };
        let Some(b) = hold["backend"].as_str().and_then(|n| self.backend(n)) else {
            self.end_watch(w.id, "failed", Some("its backend is gone from hosts.toml".into()))?;
            return Ok(());
        };
        // After a restart: the backend learns about the hold again (or finds it gone).
        let first = lock_set(&self.watch_restored, w.id);
        if first && !b.restore_hold(&hold).await {
            self.store.update_watch(w.id, |w| {
                w.hold = None;
                w.renting_on = None;
                w.state = "watching".into();
                w.note = Some("the held machine was gone after a restart; watching again".into());
            })?;
            return Ok(());
        }
        let now = Utc::now();
        let release_at = hold["release_at"].as_str().and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok()).map(|t| t.with_timezone(&Utc));
        if release_at.is_some_and(|t| now >= t) || now >= w.expires_at {
            let why = if now >= w.expires_at { "the watch expired" } else { "no job took the held machine in time" };
            self.release(w, b, "expired", why.to_string());
            return Ok(());
        }
        if w.action != "deploy" {
            return Ok(());
        }
        match hold["reserved_for"].as_i64().filter(|j| *j > 0) {
            None => {
                let Some(mut nj) = w.job.clone() else { return Ok(()) };
                nj.backends = Some(vec![b.name().to_string()]);
                nj.idempotency_key = None;
                let snapshot = nj.snapshot.clone();
                let id = self.store.insert_jobs(&[nj])?[0];
                let _ = self.snapshots.touch(&snapshot);
                b.reserve_hold(w.id, id).await;
                self.store.update_watch(w.id, |w| {
                    if let Some(h) = w.hold.as_mut() {
                        h["reserved_for"] = id.into();
                    }
                    w.note = Some(format!("deployed job {id} onto the held machine"));
                })?;
                tracing::info!("watch {}: deployed job {id} onto its machine on {}", w.id, b.name());
                self.kick();
            }
            Some(job) => {
                // The deploy job ended (cancelled, failed in staging) without taking it.
                if self.store.get_job(job)?.is_none_or(|j| j.state.is_terminal() && j.state != JobState::Succeeded) {
                    self.release(w, b, "failed", format!("deploy job {job} ended before it took the machine"));
                }
            }
        }
        Ok(())
    }

    /// Releases `w`'s held machine in the background and ends the watch as `state`.
    fn release(self: &Arc<Self>, w: &Watch, b: Arc<dyn Backend>, state: &str, why: String) {
        if self.watch_busy(w.id, Some(true)) {
            return;
        }
        let me = self.clone();
        let (id, hold, state) = (w.id, w.hold.clone(), state.to_string());
        tokio::spawn(async move {
            if let Some(h) = &hold
                && let Err(e) = b.release_hold(h).await
            {
                tracing::warn!("watch {id}: releasing its machine: {e:#} (the sweep will retry)");
            }
            let _ = me.store.update_watch(id, |w| {
                w.hold = None;
                w.renting_on = None;
            });
            let _ = me.end_watch(id, &state, Some(why));
            me.watch_busy(id, Some(false));
        });
    }

    /// Ends a watch (expired, cancelled, failed, done) unless it has ended already.
    pub(crate) fn end_watch(&self, id: i64, state: &str, note: Option<String>) -> Result<Option<Watch>> {
        self.store.update_watch(id, |w| {
            if w.live() || w.state == state {
                w.state = state.to_string();
                w.ended_at.get_or_insert_with(Utc::now);
                if note.is_some() {
                    w.note = note;
                }
            }
        })
    }

    /// Cancels a watch: a machine it holds is released (renting stops at the next check).
    pub(crate) fn cancel_watch(self: &Arc<Self>, w: &Watch) -> Result<()> {
        match (w.state.as_str(), w.hold.as_ref().and_then(|h| h["backend"].as_str()).and_then(|n| self.backend(n))) {
            ("holding", Some(b)) => self.release(w, b, "cancelled", "cancelled".into()),
            _ => {
                self.end_watch(w.id, "cancelled", Some("cancelled".into()))?;
            }
        }
        Ok(())
    }

    /// Keeps deploy watches' snapshots from the snapshot GC.
    pub(crate) fn touch_watch_snapshots(&self) {
        for w in self.store.watches(true, 500).unwrap_or_default() {
            if let Some(j) = &w.job {
                let _ = self.snapshots.touch(&j.snapshot);
            }
        }
    }
}

/// Adds `id` to the set; true if it wasn't there.
fn lock_set(m: &std::sync::Mutex<std::collections::HashSet<i64>>, id: i64) -> bool {
    m.lock().unwrap_or_else(|e| e.into_inner()).insert(id)
}
