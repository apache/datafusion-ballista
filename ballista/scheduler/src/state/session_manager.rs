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

use crate::scheduler_server::SessionBuilder;
use ballista_core::error::Result;
use ballista_core::extension::SessionConfigExt;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::cache::TableScopedPath;
use datafusion::execution::cache::cache_manager::{CachedFileList, ListFilesCache};
use datafusion::execution::cache::default_cache::DefaultCache;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::cluster::JobState;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Manages DataFusion session contexts for the Ballista scheduler.
///
/// Sessions hold configuration and state for query execution.
#[derive(Clone)]
pub struct SessionManager {
    /// Job state storage for persisting session information.
    state: Arc<dyn JobState>,
}

impl SessionManager {
    /// Creates a new `SessionManager` with the given job state backend.
    pub fn new(state: Arc<dyn JobState>) -> Self {
        Self { state }
    }

    /// Removes a session from the state store.
    pub async fn remove_session(&self, session_id: &str) -> Result<()> {
        self.state.remove_session(session_id).await
    }

    /// Creates a new session or updates an existing one with the given configuration.
    ///
    /// Returns the session context that can be used for query execution.
    pub async fn create_or_update_session(
        &self,
        session_id: &str,
        config: &SessionConfig,
    ) -> Result<Arc<SessionContext>> {
        self.state
            .create_or_update_session(session_id, config)
            .await
    }

    /// Creates a context for work the scheduler starts on behalf of a running
    /// job, from the job's configuration, without touching any session; see
    /// [`JobState::new_context`].
    pub(crate) async fn new_context(
        &self,
        session_id: &str,
        config: &SessionConfig,
    ) -> Result<Arc<SessionContext>> {
        self.state.new_context(session_id, config).await
    }

    pub(crate) fn produce_config(&self) -> SessionConfig {
        self.state.produce_config()
    }
}

/// Creates a DataFusion session context that is compatible with Ballista configuration.
///
/// This function disables round-robin repartitioning if it was enabled, as Ballista
/// handles partitioning differently.
pub fn create_datafusion_context(
    session_config: &SessionConfig,
    session_builder: SessionBuilder,
) -> datafusion::common::Result<Arc<SessionContext>> {
    let session_state = if session_config.round_robin_repartition() {
        let session_config = session_config
            .clone()
            // should we disable catalog on the scheduler side
            .with_round_robin_repartition(false);

        log::warn!(
            "session manager will override `datafusion.optimizer.enable_round_robin_repartition` to `false` "
        );
        session_builder(session_config)?
    } else {
        session_builder(session_config.clone())?
    };

    Ok(Arc::new(SessionContext::new_with_state(session_state)))
}

/// Wraps `session_builder` so that every session it builds shares one file
/// statistics cache. [`BallistaCluster::new_memory`] applies this to the
/// session builder it is given.
///
/// The scheduler builds a new session, with its own runtime, for every query.
/// Planning a scan of a listing table collects statistics by reading the
/// footer of every file in it, so with a cache per session every job pays for
/// that again, which on large tables takes seconds. Cached statistics are
/// checked against the size and modification time from each job's own file
/// listing, so a file that has changed is read again. That check is why the
/// listing cache must stay per session: sharing it too would serve stale
/// statistics, and `COUNT(*)` is answered from them.
///
/// Sharing keeps statistics for the scheduler's lifetime instead of one job's.
/// Entries are keyed by table and store-relative path, and the check compares
/// neither e-tags nor versions. So a file rewritten in place at the same size,
/// quickly enough that its modification time does not change, can still be
/// served stale statistics, and so can a file in another store with the same
/// path, size and modification time. `ListingTable` makes that check, not the
/// cache, so comparing e-tags and versions has to happen in DataFusion, which
/// apache/datafusion#25841 tracks.
///
/// A session whose config sets `ballista.scheduler.share_file_statistics_cache`
/// to `false` is returned as `session_builder` built it, and takes no part in
/// sharing.
///
/// The shared cache is the one the first session to share was built with, so
/// the builder's configured limit applies, and a builder that disables the
/// cache also disables sharing.
///
/// [`BallistaCluster::new_memory`]: crate::cluster::BallistaCluster::new_memory
pub fn share_file_statistics_cache(session_builder: SessionBuilder) -> SessionBuilder {
    share_runtime_caches(session_builder, SharedCacheConfig::default())
}

/// Sizes of the runtime caches that [`share_runtime_caches`] shares across
/// the scheduler's sessions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SharedCacheConfig {
    /// Limit of the shared file statistics cache, in bytes. `None` keeps the
    /// limit of the cache the first session was built with (DataFusion's
    /// default is 20 MiB, which holds the statistics of only a few thousand
    /// Parquet files).
    pub file_statistics_cache_limit: Option<usize>,
    /// When set, every session also shares one list files cache whose entries
    /// expire after this long. `None` keeps a listing cache per session.
    ///
    /// A shared listing does not see files added or removed until its entry
    /// expires, and [`share_file_statistics_cache`] explains why statistics
    /// checked against a stale listing can be stale too: use it only for
    /// tables that change less often than the time to live.
    pub list_files_cache_ttl: Option<Duration>,
    /// Limit of the shared list files cache, in bytes, when
    /// `list_files_cache_ttl` is set.
    pub list_files_cache_limit: usize,
}

/// Default limit of the list files cache that [`share_runtime_caches`]
/// shares: 256 MiB, enough for the listings of a few million files.
pub const DEFAULT_SHARED_LIST_FILES_CACHE_LIMIT: usize = 256 * 1024 * 1024;

/// Wraps `session_builder` so that every session it builds shares one file
/// statistics cache, of `caches.file_statistics_cache_limit` bytes if set, and,
/// if `caches.list_files_cache_ttl` is set, one list files cache. See
/// [`share_file_statistics_cache`] and [`SharedCacheConfig`].
pub fn share_runtime_caches(
    session_builder: SessionBuilder,
    caches: SharedCacheConfig,
) -> SessionBuilder {
    let shared_statistics = OnceLock::new();
    let shared_list_files: Option<Arc<ListFilesCache>> =
        caches.list_files_cache_ttl.map(|ttl| {
            Arc::new(
                DefaultCache::<TableScopedPath, CachedFileList>::new_with_ttl(
                    caches.list_files_cache_limit,
                    Some(ttl),
                )
                .with_name("BallistaSharedListFilesCache"),
            ) as Arc<ListFilesCache>
        });
    Arc::new(move |config| {
        if !config.ballista_config().share_file_statistics_cache() {
            return session_builder(config);
        }
        let state = session_builder(config)?;
        let runtime = state.runtime_env();
        let own = runtime.cache_manager.get_file_statistic_cache();
        let statistics = shared_statistics
            .get_or_init(|| {
                if let (Some(cache), Some(limit)) =
                    (&own, caches.file_statistics_cache_limit)
                {
                    cache.update_cache_limit(limit);
                }
                own.clone()
            })
            .clone();
        // The first session already has the shared caches, and so does every
        // session from a builder that reuses one runtime.
        let statistics_shared = match (&own, &statistics) {
            (Some(own), Some(shared)) => Arc::ptr_eq(own, shared),
            // A builder that disables the statistics cache also disables
            // sharing it.
            (_, None) => true,
            (None, Some(_)) => false,
        };
        let own_list_files = runtime.cache_manager.get_list_files_cache();
        let list_files_shared = match (&own_list_files, &shared_list_files) {
            (_, None) => true,
            (Some(own), Some(shared)) => Arc::ptr_eq(own, shared),
            (None, Some(_)) => false,
        };
        if statistics_shared && list_files_shared {
            return Ok(state);
        }

        let mut runtime = RuntimeEnvBuilder::from_runtime_env(runtime);
        // Building the runtime sets each cache's limit to the configured one,
        // so pass the caches' own limits rather than this session's.
        if let Some(cache) = statistics {
            runtime.cache_manager = runtime
                .cache_manager
                .with_file_statistics_cache_limit(cache.cache_limit())
                .with_file_statistics_cache(Some(cache));
        }
        if let Some(cache) = &shared_list_files {
            runtime.cache_manager = runtime
                .cache_manager
                .with_list_files_cache_limit(cache.cache_limit())
                .with_list_files_cache_ttl(cache.cache_ttl())
                .with_list_files_cache(Some(Arc::clone(cache)));
        }

        // `new_from_existing` would otherwise give the session a new ID.
        let session_id = state.session_id().to_string();
        Ok(SessionStateBuilder::new_from_existing(state)
            .with_session_id(session_id)
            .with_runtime_env(runtime.build_arc()?)
            .build())
    })
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_share_file_statistics_cache_keeps_session_id() -> Result<()> {
        let session_builder: SessionBuilder = Arc::new(|config| {
            Ok(SessionStateBuilder::new()
                .with_config(config)
                .with_session_id("session_0".to_string())
                .build())
        });
        let session_builder = share_file_statistics_cache(session_builder);

        // Only sessions after the first are rebuilt around the shared cache.
        session_builder(SessionConfig::new())?;
        let state = session_builder(SessionConfig::new())?;
        assert_eq!("session_0", state.session_id());

        Ok(())
    }

    /// A builder that hands out states sharing one runtime, as the standalone
    /// scheduler built from a client's state does, already shares its cache.
    #[test]
    fn test_share_file_statistics_cache_skips_rebuild_when_shared() -> Result<()> {
        let state = SessionStateBuilder::new().build();
        let runtime = Arc::clone(state.runtime_env());
        let session_builder =
            share_file_statistics_cache(Arc::new(move |_: SessionConfig| {
                Ok(state.clone())
            }));

        for _ in 0..2 {
            let state = session_builder(SessionConfig::new())?;
            assert!(Arc::ptr_eq(&runtime, state.runtime_env()));
        }

        Ok(())
    }

    fn fresh_runtime_builder() -> SessionBuilder {
        Arc::new(|config| {
            Ok(SessionStateBuilder::new()
                .with_config(config)
                .with_runtime_env(RuntimeEnvBuilder::new().build_arc()?)
                .build())
        })
    }

    #[test]
    fn test_share_runtime_caches_applies_the_statistics_limit() -> Result<()> {
        let limit = 512 * 1024 * 1024;
        let session_builder = share_runtime_caches(
            fresh_runtime_builder(),
            SharedCacheConfig {
                file_statistics_cache_limit: Some(limit),
                ..Default::default()
            },
        );

        let first = session_builder(SessionConfig::new())?;
        let second = session_builder(SessionConfig::new())?;
        let first = first.runtime_env().cache_manager.get_file_statistic_cache();
        let second = second
            .runtime_env()
            .cache_manager
            .get_file_statistic_cache();
        let (first, second) = (first.unwrap(), second.unwrap());
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(limit, second.cache_limit());

        Ok(())
    }

    #[test]
    fn test_share_runtime_caches_shares_listings_only_with_a_ttl() -> Result<()> {
        let session_builder =
            share_runtime_caches(fresh_runtime_builder(), SharedCacheConfig::default());
        let first = session_builder(SessionConfig::new())?;
        let second = session_builder(SessionConfig::new())?;
        let (first, second) = (
            first
                .runtime_env()
                .cache_manager
                .get_list_files_cache()
                .unwrap(),
            second
                .runtime_env()
                .cache_manager
                .get_list_files_cache()
                .unwrap(),
        );
        assert!(!Arc::ptr_eq(&first, &second));

        let ttl = Duration::from_secs(600);
        let session_builder = share_runtime_caches(
            fresh_runtime_builder(),
            SharedCacheConfig {
                list_files_cache_ttl: Some(ttl),
                list_files_cache_limit: DEFAULT_SHARED_LIST_FILES_CACHE_LIMIT,
                ..Default::default()
            },
        );
        let first = session_builder(SessionConfig::new())?;
        let second = session_builder(SessionConfig::new())?;
        let (first, second) = (
            first
                .runtime_env()
                .cache_manager
                .get_list_files_cache()
                .unwrap(),
            second
                .runtime_env()
                .cache_manager
                .get_list_files_cache()
                .unwrap(),
        );
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(Some(ttl), second.cache_ttl());
        assert_eq!(DEFAULT_SHARED_LIST_FILES_CACHE_LIMIT, second.cache_limit());

        Ok(())
    }
}
