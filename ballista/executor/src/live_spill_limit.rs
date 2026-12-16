// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Refreshes automatic spill limits for live executor disk managers

use std::sync::{Arc, Weak};
use std::time::Duration;

use ballista_core::RuntimeProducer;
use ballista_core::shutdown::ShutdownNotifier;
use datafusion::execution::{DiskManager, disk_manager::DEFAULT_MAX_TEMP_DIRECTORY_SIZE};
use datafusion::prelude::SessionConfig;
use log::warn;
use parking_lot::Mutex;

use crate::executor_process::free_disk_space;

/// `used + free` instead of just `free`. If we use only `free`,
/// a query's own spills shrink its limit as they grow and it fails early.
///
/// Use the result when it exceeds DataFusion's default cap of 100 GiB.
/// Otherwise, restore the disk manager's original cap. That is 100 GiB for
/// a standard runtime, but a custom runtime may supply a different cap.
fn apply_limit(disk_manager: &DiskManager, free: u64, original_cap: u64) {
    let capacity = disk_manager.used_disk_space().saturating_add(free);
    let limit = if capacity > DEFAULT_MAX_TEMP_DIRECTORY_SIZE {
        capacity
    } else {
        original_cap
    };

    if let Err(e) = disk_manager.set_max_temp_directory_size(limit) {
        warn!("Could not set the spill limit: {e}");
    }
}

pub(crate) struct LiveSpillLimit {
    work_dir: String,

    /// `track()` and `refresh()` can run at the same time and cause the new runtime
    /// to have different free space than the other disk managers in the Vector. So
    /// we wrap both the free space and the vector in one mutex.
    live_spill_limit_state: Mutex<LiveSpillLimitState>,
}

struct LiveSpillLimitState {
    /// At startup, the reading of free space can fail. In such cases,
    /// we set `last_free` as `None`.
    last_free: Option<u64>,
    tracked_disk_managers: Vec<(Weak<DiskManager>, u64)>,
}

const REFRESH_INTERVAL: Duration = Duration::from_secs(10);

impl LiveSpillLimit {
    pub(crate) fn new(work_dir: String) -> Self {
        let free = free_disk_space(&work_dir);
        if free.is_none() {
            warn!(
                "Could not read free space for {work_dir}. \
     Runtimes keep their original spill limits until a sample is available."
            );
        };
        Self {
            work_dir,
            live_spill_limit_state: Mutex::new(LiveSpillLimitState {
                last_free: free,
                tracked_disk_managers: Vec::new(),
            }),
        }
    }

    fn track(&self, disk_manager: &Arc<DiskManager>) {
        if !disk_manager.tmp_files_enabled() {
            return;
        }

        let candidate = Arc::downgrade(disk_manager);
        let mut state = self.live_spill_limit_state.lock();

        state
            .tracked_disk_managers
            .retain(|(manager, _)| manager.strong_count() > 0);

        if state
            .tracked_disk_managers
            .iter()
            .any(|(manager, _)| manager.ptr_eq(&candidate))
        {
            return;
        }

        let original_cap = disk_manager.max_temp_directory_size();
        if let Some(free) = state.last_free {
            apply_limit(disk_manager, free, original_cap);
        }

        state.tracked_disk_managers.push((candidate, original_cap));
    }

    /// Stores a successful free-space sample and updates the live disk managers.
    fn refresh(&self, free_space: u64) {
        let mut state = self.live_spill_limit_state.lock();
        state.last_free = Some(free_space);
        state
            .tracked_disk_managers
            .retain(|(manager, original_cap)| {
                let Some(disk_manager) = manager.upgrade() else {
                    return false;
                };

                apply_limit(&disk_manager, free_space, *original_cap);
                true
            });
    }
    pub(crate) fn start_refreshing(self: Arc<Self>, shutdown: &ShutdownNotifier) {
        let mut stop = shutdown.subscribe_for_shutdown();
        let done = shutdown.shutdown_complete_tx.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(REFRESH_INTERVAL);
            while !stop.is_shutdown() {
                tokio::select! {
                    _ = ticker.tick() => {
                        if let Some(free) = free_disk_space(&self.work_dir) {
                            self.refresh(free);
                        }
                    }
                    _ = stop.recv() => { drop(done); return; }
                }
            }
        });
    }
}

pub(crate) fn with_live_spill_limit(
    producer: RuntimeProducer,
    live_spill_limit: Arc<LiveSpillLimit>,
) -> RuntimeProducer {
    Arc::new(move |config: &SessionConfig| {
        let runtime_env = producer(config)?;
        live_spill_limit.track(&runtime_env.disk_manager);
        Ok(runtime_env)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::fresh_runtime_producer;
    use datafusion::execution::SpillFile;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use std::io::Write;

    const GB: u64 = 1024 * 1024 * 1024;
    const MB: u64 = 1024 * 1024;

    /// A tracker and a producer whose runtimes it tracks.
    fn tracked_producer() -> (Arc<LiveSpillLimit>, RuntimeProducer) {
        let work_dir = std::env::temp_dir().to_string_lossy().into_owned();
        let live_spill_limit = Arc::new(LiveSpillLimit::new(work_dir));
        let producer = with_live_spill_limit(
            fresh_runtime_producer(),
            Arc::clone(&live_spill_limit),
        );
        (live_spill_limit, producer)
    }

    /// Spills `bytes` through `disk_manager`. They count as used only while
    /// the returned file is alive.
    fn spill(disk_manager: &Arc<DiskManager>, bytes: u64) -> Arc<dyn SpillFile> {
        let file = disk_manager.create_tmp_file("test").unwrap();
        file.open_writer()
            .unwrap()
            .write_all(&vec![0; bytes as usize])
            .unwrap();
        file
    }

    #[test]
    fn tracked_disk_managers_follow_used_plus_free() {
        let (live_spill_limit, producer) = tracked_producer();
        let spilling = producer(&SessionConfig::new()).unwrap();
        let idle = producer(&SessionConfig::new()).unwrap();
        let _spill_file = spill(&spilling.disk_manager, MB);
        assert_eq!(spilling.disk_manager.used_disk_space(), MB);

        for free in [500 * GB, 200 * GB] {
            live_spill_limit.refresh(free);
            assert_eq!(spilling.disk_manager.max_temp_directory_size(), MB + free);
            assert_eq!(idle.disk_manager.max_temp_directory_size(), free);
        }
    }

    #[test]
    fn new_runtime_uses_the_latest_sample() {
        let (live_spill_limit, producer) = tracked_producer();
        live_spill_limit.refresh(500 * GB);

        let runtime = producer(&SessionConfig::new()).unwrap();
        assert_eq!(runtime.disk_manager.max_temp_directory_size(), 500 * GB);
    }

    #[test]
    fn freed_disk_managers_are_forgotten() {
        let (live_spill_limit, producer) = tracked_producer();
        drop(producer(&SessionConfig::new()).unwrap());

        live_spill_limit.refresh(500 * GB);
        assert!(
            live_spill_limit
                .live_spill_limit_state
                .lock()
                .tracked_disk_managers
                .is_empty()
        );
    }

    #[test]
    fn a_disk_manager_is_tracked_once() {
        // Like standalone.rs: every call returns the same runtime.
        let runtime = Arc::new(RuntimeEnv::default());
        let same_runtime: RuntimeProducer = Arc::new(move |_| Ok(Arc::clone(&runtime)));

        let work_dir = std::env::temp_dir().to_string_lossy().into_owned();
        let live_spill_limit = Arc::new(LiveSpillLimit::new(work_dir));
        let producer = with_live_spill_limit(same_runtime, Arc::clone(&live_spill_limit));

        for _ in 0..3 {
            producer(&SessionConfig::new()).unwrap();
        }
        assert_eq!(
            live_spill_limit
                .live_spill_limit_state
                .lock()
                .tracked_disk_managers
                .len(),
            1
        );
    }

    #[test]
    fn disk_manager_outliving_its_runtime_is_still_refreshed() {
        let (live_spill_limit, producer) = tracked_producer();
        let runtime = producer(&SessionConfig::new()).unwrap();
        let disk_manager = Arc::clone(&runtime.disk_manager);
        drop(runtime);

        live_spill_limit.refresh(500 * GB);
        assert_eq!(disk_manager.max_temp_directory_size(), 500 * GB);
    }

    #[test]
    fn missing_startup_sample_preserves_existing_limit_until_refresh() {
        let tracker = LiveSpillLimit {
            work_dir: String::new(),
            live_spill_limit_state: Mutex::new(LiveSpillLimitState {
                last_free: None,
                tracked_disk_managers: Vec::new(),
            }),
        };
        let runtime = RuntimeEnv::default();
        let disk_manager = &runtime.disk_manager;
        disk_manager.set_max_temp_directory_size(20 * GB).unwrap();

        tracker.track(disk_manager);
        assert_eq!(disk_manager.max_temp_directory_size(), 20 * GB);

        tracker.refresh(500 * GB);
        assert_eq!(disk_manager.max_temp_directory_size(), 500 * GB);

        tracker.refresh(80 * GB);
        assert_eq!(disk_manager.max_temp_directory_size(), 20 * GB);
    }

    #[test]
    fn registering_a_runtime_prunes_dropped_disk_managers() {
        let (tracker, producer) = tracked_producer();
        let config = SessionConfig::new();

        let first = producer(&config).unwrap();
        assert_eq!(
            tracker
                .live_spill_limit_state
                .lock()
                .tracked_disk_managers
                .len(),
            1
        );
        drop(first);

        let second = producer(&config).unwrap();
        let state = tracker.live_spill_limit_state.lock();
        let tracked = &state.tracked_disk_managers;

        assert_eq!(tracked.len(), 1);
        assert!(tracked[0].0.ptr_eq(&Arc::downgrade(&second.disk_manager)));
    }

    #[tokio::test]
    async fn refresh_task_lets_shutdown_complete() {
        let (live_spill_limit, _producer) = tracked_producer();
        let shutdown = ShutdownNotifier::new();
        live_spill_limit.start_refreshing(&shutdown);

        let ShutdownNotifier {
            notify_shutdown,
            mut shutdown_complete_rx,
            shutdown_complete_tx,
        } = shutdown;
        notify_shutdown.send(()).unwrap();
        drop(shutdown_complete_tx);

        // `None` once every component has released its sender. A timeout
        // turns a hang into a failure.
        let released =
            tokio::time::timeout(Duration::from_secs(5), shutdown_complete_rx.recv())
                .await;
        assert!(matches!(released, Ok(None)));
    }
}
