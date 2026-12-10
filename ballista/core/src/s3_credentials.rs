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

//! # Pluggable S3 credential providers
//!
//! Lets an embedder supply S3 credentials from its own source (a broker, a
//! token exchange, a vault) instead of the ambient AWS chain or static
//! `s3.*` session keys. Credentials are produced where they are used, so they
//! never travel in session config, plans or task properties, and they can be
//! refreshed during a long job.
//!
//! 1. Implement [`S3CredentialProvider`] and [`S3CredentialProviderFactory`].
//! 2. Register the factory by name, once per process, in the client,
//!    scheduler and executor processes that touch S3, with
//!    [`register_s3_credential_provider_factory`].
//! 3. Select it per session:
//!
//! ```sql
//! SET s3.credential.provider = 'acme';
//! SET s3.credential.option.tenant = 'finance';
//! ```
//!
//! Only the provider name and its options travel in session config. Options
//! are client-asserted, so a provider that vends per-tenant credentials must
//! authenticate what it is given, not trust a bare `tenant=finance`. Option
//! values are redacted from logs.
//!
//! A provider that is selected but not registered is an error. It never falls
//! back to the ambient credential chain, since that would silently read as
//! the process's own identity.

use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Debug};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use datafusion::error::{DataFusionError, Result};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use object_store::CredentialProvider;
use object_store::aws::AwsCredential;
use parking_lot::{Mutex, RwLock};

/// A credential is replaced this long before its reported expiry, so a request
/// signed with it does not arrive after it has expired.
const DEFAULT_REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

/// Describes what a credential is requested for.
///
/// More fields can be added, so it is built with [`S3CredentialContext::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct S3CredentialContext {
    /// The bucket the credentials are for.
    pub bucket: String,
}

impl S3CredentialContext {
    /// Creates the context for a request against `bucket`.
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
        }
    }
}

/// Temporary or static S3 credentials returned by an [`S3CredentialProvider`].
#[derive(Clone, PartialEq, Eq)]
pub struct S3Credentials {
    /// AWS access key id.
    pub access_key_id: String,
    /// AWS secret access key.
    pub secret_access_key: String,
    /// Session token, for temporary credentials.
    pub session_token: Option<String>,
    /// When the credentials stop working. Credentials without an expiry are
    /// not reused: the provider is asked again for every request.
    pub expiry: Option<SystemTime>,
}

/// Leaves the secret key and session token out, as this is what gets logged.
impl Debug for S3Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Credentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expiry", &self.expiry)
            .finish()
    }
}

/// Supplies S3 credentials on demand.
///
/// The contract is "returns or errors": there is no "I don't know" value and
/// no fall-through to another credential source. An error fails the request
/// that needed the credentials.
#[async_trait]
pub trait S3CredentialProvider: Debug + Send + Sync {
    /// Returns credentials for `ctx`, or an error.
    ///
    /// Ballista reuses the result until shortly before
    /// [`S3Credentials::expiry`] and makes at most one call at a time per
    /// store, so implementations need not cache.
    async fn credentials(&self, ctx: &S3CredentialContext) -> Result<S3Credentials>;
}

/// Creates the [`S3CredentialProvider`] a session selects by name.
pub trait S3CredentialProviderFactory: Send + Sync {
    /// Creates a provider from the session's `s3.credential.option.*` entries,
    /// keyed without that prefix.
    fn create(
        &self,
        options: &BTreeMap<String, String>,
    ) -> Result<Arc<dyn S3CredentialProvider>>;
}

type FactoryRegistry = HashMap<String, Arc<dyn S3CredentialProviderFactory>>;

static FACTORIES: LazyLock<RwLock<FactoryRegistry>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Registers `factory` under `name` for the whole process.
///
/// A name can be registered once: stores already built from a factory are
/// cached for the process, so replacing it would not take effect for them.
pub fn register_s3_credential_provider_factory(
    name: impl Into<String>,
    factory: Arc<dyn S3CredentialProviderFactory>,
) -> Result<()> {
    let name = name.into();
    if name.is_empty() {
        return Err(DataFusionError::Configuration(
            "S3 credential provider name must not be empty".to_string(),
        ));
    }

    match FACTORIES.write().entry(name) {
        std::collections::hash_map::Entry::Occupied(entry) => {
            Err(DataFusionError::Configuration(format!(
                "S3 credential provider '{}' is already registered",
                entry.key()
            )))
        }
        std::collections::hash_map::Entry::Vacant(entry) => {
            entry.insert(factory);
            Ok(())
        }
    }
}

/// Creates the provider registered as `name`, wrapped to cache and share its
/// credentials.
pub(crate) fn create_credential_provider(
    name: &str,
    options: &BTreeMap<String, String>,
    ctx: S3CredentialContext,
) -> Result<Arc<dyn CredentialProvider<Credential = AwsCredential>>> {
    let factory = FACTORIES.read().get(name).cloned().ok_or_else(|| {
        DataFusionError::Configuration(format!(
            "S3 credential provider '{name}' is not registered in this process"
        ))
    })?;
    let provider = factory.create(options)?;

    Ok(Arc::new(CachingCredentialProvider::new(provider, ctx)))
}

/// What one provider call produced, in a form every waiter can share.
type SharedOutcome = std::result::Result<Arc<AwsCredential>, Arc<DataFusionError>>;
type InFlight = Shared<BoxFuture<'static, SharedOutcome>>;

struct CachedCredential {
    credential: Arc<AwsCredential>,
    expiry: SystemTime,
}

#[derive(Default)]
struct CacheState {
    cached: Option<CachedCredential>,
    in_flight: Option<InFlight>,
}

struct Inner {
    provider: Arc<dyn S3CredentialProvider>,
    ctx: S3CredentialContext,
    refresh_margin: Duration,
    state: Mutex<CacheState>,
}

/// Adapts an [`S3CredentialProvider`] to `object_store`, which asks for a
/// credential on every request.
///
/// A credential is reused until [`DEFAULT_REFRESH_MARGIN`] before its expiry.
/// Concurrent requests that need a new one share a single provider call and
/// its outcome, whether a credential or an error. An error is not cached: the
/// next request asks the provider again.
pub(crate) struct CachingCredentialProvider {
    inner: Arc<Inner>,
}

impl Debug for CachingCredentialProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachingCredentialProvider")
            .field("provider", &self.inner.provider)
            .field("ctx", &self.inner.ctx)
            .finish()
    }
}

impl CachingCredentialProvider {
    fn new(provider: Arc<dyn S3CredentialProvider>, ctx: S3CredentialContext) -> Self {
        Self::with_refresh_margin(provider, ctx, DEFAULT_REFRESH_MARGIN)
    }

    fn with_refresh_margin(
        provider: Arc<dyn S3CredentialProvider>,
        ctx: S3CredentialContext,
        refresh_margin: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                provider,
                ctx,
                refresh_margin,
                state: Mutex::new(CacheState::default()),
            }),
        }
    }
}

impl Inner {
    /// Returns a reusable credential, or the call to wait on for a new one.
    fn cached_or_in_flight(
        self: &Arc<Self>,
    ) -> std::result::Result<Arc<AwsCredential>, InFlight> {
        let mut state = self.state.lock();

        if let Some(cached) = &state.cached
            && cached.expiry > SystemTime::now() + self.refresh_margin
        {
            return Ok(Arc::clone(&cached.credential));
        }

        let call = state
            .in_flight
            .get_or_insert_with(|| Arc::clone(self).fetch().boxed().shared());
        Err(call.clone())
    }

    /// Calls the provider once, then publishes the outcome to the cache.
    async fn fetch(self: Arc<Self>) -> SharedOutcome {
        let outcome = self.provider.credentials(&self.ctx).await;

        let mut state = self.state.lock();
        state.in_flight = None;

        let credentials = outcome.map_err(Arc::new)?;
        let credential = Arc::new(AwsCredential {
            key_id: credentials.access_key_id,
            secret_key: credentials.secret_access_key,
            token: credentials.session_token,
        });
        state.cached = credentials.expiry.map(|expiry| CachedCredential {
            credential: Arc::clone(&credential),
            expiry,
        });

        Ok(credential)
    }
}

#[async_trait]
impl CredentialProvider for CachingCredentialProvider {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let call = match self.inner.cached_or_in_flight() {
            Ok(credential) => return Ok(credential),
            Err(call) => call,
        };

        call.await.map_err(|source| object_store::Error::Generic {
            store: "S3",
            source: Box::new(source),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    /// Counts calls and hands out credentials expiring `lifetime` from now.
    #[derive(Debug)]
    struct CountingProvider {
        calls: AtomicUsize,
        lifetime: Option<Duration>,
        fail: bool,
        release: Option<Arc<Notify>>,
    }

    impl CountingProvider {
        fn new(lifetime: Option<Duration>) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                lifetime,
                fail: false,
                release: None,
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl S3CredentialProvider for CountingProvider {
        async fn credentials(&self, ctx: &S3CredentialContext) -> Result<S3Credentials> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(release) = &self.release {
                release.notified().await;
            }
            if self.fail {
                return Err(DataFusionError::Execution(format!(
                    "no credentials for {}",
                    ctx.bucket
                )));
            }
            Ok(S3Credentials {
                access_key_id: format!("KEY_{call}"),
                secret_access_key: "SECRET".to_string(),
                session_token: None,
                expiry: self.lifetime.map(|lifetime| SystemTime::now() + lifetime),
            })
        }
    }

    fn bridge(
        provider: &Arc<CountingProvider>,
        margin: Duration,
    ) -> CachingCredentialProvider {
        CachingCredentialProvider::with_refresh_margin(
            provider.clone(),
            S3CredentialContext::new("bucket"),
            margin,
        )
    }

    #[tokio::test]
    async fn reuses_credential_until_the_refresh_margin() {
        let provider = Arc::new(CountingProvider::new(Some(Duration::from_secs(3600))));
        let bridge = bridge(&provider, Duration::from_secs(60));

        let first = bridge.get_credential().await.unwrap();
        let second = bridge.get_credential().await.unwrap();

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(provider.calls(), 1);
    }

    #[tokio::test]
    async fn refreshes_a_credential_inside_the_refresh_margin() {
        let provider = Arc::new(CountingProvider::new(Some(Duration::from_secs(30))));
        let bridge = bridge(&provider, Duration::from_secs(60));

        let first = bridge.get_credential().await.unwrap();
        let second = bridge.get_credential().await.unwrap();

        assert_eq!(first.key_id, "KEY_1");
        assert_eq!(second.key_id, "KEY_2");
    }

    #[tokio::test]
    async fn does_not_reuse_a_credential_without_expiry() {
        let provider = Arc::new(CountingProvider::new(None));
        let bridge = bridge(&provider, Duration::from_secs(60));

        bridge.get_credential().await.unwrap();
        bridge.get_credential().await.unwrap();

        assert_eq!(provider.calls(), 2);
    }

    #[tokio::test]
    async fn concurrent_requests_share_one_provider_call() {
        let release = Arc::new(Notify::new());
        let provider = Arc::new(CountingProvider {
            release: Some(release.clone()),
            ..CountingProvider::new(Some(Duration::from_secs(3600)))
        });
        let bridge = Arc::new(bridge(&provider, Duration::from_secs(60)));

        let waiters: Vec<_> = (0..8)
            .map(|_| {
                let bridge = bridge.clone();
                tokio::spawn(async move { bridge.get_credential().await })
            })
            .collect();
        while provider.calls() == 0 {
            tokio::task::yield_now().await;
        }
        release.notify_one();

        for waiter in waiters {
            assert_eq!(waiter.await.unwrap().unwrap().key_id, "KEY_1");
        }
        assert_eq!(provider.calls(), 1);
    }

    #[tokio::test]
    async fn provider_error_reaches_every_waiter_and_is_not_cached() {
        let release = Arc::new(Notify::new());
        let provider = Arc::new(CountingProvider {
            fail: true,
            release: Some(release.clone()),
            ..CountingProvider::new(None)
        });
        let bridge = Arc::new(bridge(&provider, Duration::from_secs(60)));

        let waiters: Vec<_> = (0..4)
            .map(|_| {
                let bridge = bridge.clone();
                tokio::spawn(async move { bridge.get_credential().await })
            })
            .collect();
        while provider.calls() == 0 {
            tokio::task::yield_now().await;
        }
        release.notify_one();

        for waiter in waiters {
            let error = waiter.await.unwrap().unwrap_err();
            assert!(error.to_string().contains("no credentials for bucket"));
        }
        assert_eq!(provider.calls(), 1);

        // The failure is not remembered: the next request asks again.
        release.notify_one();
        assert!(bridge.get_credential().await.is_err());
        assert_eq!(provider.calls(), 2);
    }

    struct FixedFactory;

    impl S3CredentialProviderFactory for FixedFactory {
        fn create(
            &self,
            options: &BTreeMap<String, String>,
        ) -> Result<Arc<dyn S3CredentialProvider>> {
            let tenant = options.get("tenant").cloned().unwrap_or_default();
            Ok(Arc::new(TenantProvider { tenant }))
        }
    }

    #[derive(Debug)]
    struct TenantProvider {
        tenant: String,
    }

    #[async_trait]
    impl S3CredentialProvider for TenantProvider {
        async fn credentials(&self, _: &S3CredentialContext) -> Result<S3Credentials> {
            Ok(S3Credentials {
                access_key_id: self.tenant.clone(),
                secret_access_key: "SECRET".to_string(),
                session_token: None,
                expiry: None,
            })
        }
    }

    #[tokio::test]
    async fn registered_factory_receives_the_session_options() {
        register_s3_credential_provider_factory(
            "unit-test-tenant",
            Arc::new(FixedFactory),
        )
        .unwrap();
        let options = BTreeMap::from([("tenant".to_string(), "finance".to_string())]);

        let provider = create_credential_provider(
            "unit-test-tenant",
            &options,
            S3CredentialContext::new("bucket"),
        )
        .unwrap();

        assert_eq!(provider.get_credential().await.unwrap().key_id, "finance");
    }

    #[test]
    fn unregistered_provider_is_an_error_not_a_fallback() {
        let error = create_credential_provider(
            "unit-test-missing",
            &BTreeMap::new(),
            S3CredentialContext::new("bucket"),
        )
        .unwrap_err();

        assert!(error.to_string().contains("not registered"), "{error}");
    }

    #[test]
    fn a_name_is_registered_once() {
        let register = || {
            register_s3_credential_provider_factory(
                "unit-test-twice",
                Arc::new(FixedFactory),
            )
        };

        register().unwrap();
        assert!(
            register()
                .unwrap_err()
                .to_string()
                .contains("already registered")
        );
    }

    #[test]
    fn credentials_debug_output_has_no_secrets() {
        let credentials = S3Credentials {
            access_key_id: "KEY".to_string(),
            secret_access_key: "TOP_SECRET".to_string(),
            session_token: Some("TOKEN_VALUE".to_string()),
            expiry: None,
        };

        let debug = format!("{credentials:?}");

        assert!(debug.contains("KEY"));
        assert!(!debug.contains("TOP_SECRET") && !debug.contains("TOKEN_VALUE"));
    }
}
