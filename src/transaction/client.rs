// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::ops::Range;
use std::str::FromStr;
use std::sync::Arc;

use log::debug;
use log::info;

use crate::backoff::{DEFAULT_REGION_BACKOFF, DEFAULT_STORE_BACKOFF};
use crate::config::Config;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::metapb;
use crate::proto::pdpb::Timestamp;
use crate::raw::lowering::new_raw_coprocessor_keys_request;
use crate::raw::lowering::new_raw_coprocessor_request;
use crate::request::plan::CleanupLocksResult;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::request::TruncateKeyspace;
use crate::timestamp::TimestampExt;
use crate::transaction::lock::ResolveLocksOptions;
use crate::transaction::lowering::new_scan_lock_request;
use crate::transaction::lowering::new_unsafe_destroy_range_request;
use crate::transaction::resolve_locks;
use crate::transaction::ResolveLocksContext;
use crate::transaction::Snapshot;
use crate::transaction::Transaction;
use crate::transaction::TransactionOptions;
use crate::Backoff;
use crate::BoundRange;
use crate::Key;
use crate::Result;

/// Protobuf-generated lock information returned by TiKV.
///
/// This type is generated from TiKV's protobuf definitions and may change in a
/// future release even if the wire format is compatible.
#[doc(inline)]
pub use crate::proto::kvrpcpb::LockInfo as ProtoLockInfo;

/// Per-request TiKV context flags for `coprocessor_v2` RPCs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoprocessorOptions {
    /// Bypass TiKV RocksDB block cache fill on reads (useful for large blob
    /// scans such as `PREFIX_TREE_BLOB` so they do not evict hot metadata).
    pub not_fill_cache: bool,
    /// Allow TiKV followers to serve the read.
    pub replica_read: bool,
    /// Allow stale reads from the nearest replica when safe-ts permits.
    pub stale_read: bool,
}

impl CoprocessorOptions {
    pub fn with_not_fill_cache(mut self, not_fill_cache: bool) -> Self {
        self.not_fill_cache = not_fill_cache;
        self
    }

    pub fn with_replica_read(mut self, replica_read: bool) -> Self {
        self.replica_read = replica_read;
        self
    }

    pub fn with_stale_read(mut self, stale_read: bool) -> Self {
        self.stale_read = stale_read;
        self
    }
}

// FIXME: cargo-culted value
const SCAN_LOCK_BATCH_SIZE: u32 = 1024;

/// The TiKV transactional `Client` is used to interact with TiKV using transactional requests.
///
/// Transactions support optimistic and pessimistic modes. For more details see the SIG-transaction
/// [docs](https://github.com/tikv/sig-transaction/tree/master/doc/tikv#optimistic-and-pessimistic-transactions).
///
/// Begin a [`Transaction`] by calling [`begin_optimistic`](Client::begin_optimistic) or
/// [`begin_pessimistic`](Client::begin_pessimistic). A transaction must be rolled back or committed.
///
/// Besides transactions, the client provides some further functionality:
/// - `gc`: trigger a GC process which clears stale data in the cluster.
/// - `current_timestamp`: get the current `Timestamp` from PD.
/// - `snapshot`: get a [`Snapshot`] of the database at a specified timestamp.
///   A `Snapshot` is a read-only transaction.
///
/// The returned results of transactional requests are [`Future`](std::future::Future)s that must be
/// awaited to execute.
pub struct Client {
    pd: Arc<PdRpcClient>,
    keyspace: Keyspace,
}

impl Clone for Client {
    fn clone(&self) -> Self {
        Self {
            pd: self.pd.clone(),
            keyspace: self.keyspace,
        }
    }
}

impl Client {
    /// Create a transactional [`Client`] and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// # });
    /// ```
    pub async fn new<S: Into<String>>(pd_endpoints: Vec<S>) -> Result<Client> {
        Self::new_with_config(pd_endpoints, Config::default()).await
    }

    /// Create a transactional [`Client`] with a custom configuration, and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::time::Duration;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new_with_config(
    ///     vec!["192.168.0.100"],
    ///     Config::default().with_timeout(Duration::from_secs(60)),
    /// )
    /// .await
    /// .unwrap();
    /// # });
    /// ```
    pub async fn new_with_config<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Client> {
        debug!("creating new transactional client");
        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        let pd = Arc::new(PdRpcClient::connect(&pd_endpoints, config.clone(), true).await?);
        let keyspace = match config.keyspace {
            Some(name) => {
                let keyspace = pd.load_keyspace(&name).await?;
                Keyspace::Enable {
                    keyspace_id: keyspace.id,
                }
            }
            None => Keyspace::Disable,
        };
        Ok(Client { pd, keyspace })
    }

    /// Create a transactional [`Client`] that uses API V2 without adding or removing any API V2
    /// keyspace/key-mode prefix, with a custom configuration.
    ///
    /// This is intended for **server-side embedding** use cases. `config.keyspace` must be unset.
    pub async fn new_with_config_api_v2_no_prefix<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Client> {
        if config.keyspace.is_some() {
            return Err(crate::Error::StringError(
                "config.keyspace must be unset when using api-v2-no-prefix mode".to_owned(),
            ));
        }

        debug!("creating new transactional client (api-v2-no-prefix)");
        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        let pd = Arc::new(PdRpcClient::connect(&pd_endpoints, config.clone(), true).await?);
        Ok(Client {
            pd,
            keyspace: Keyspace::ApiV2NoPrefix,
        })
    }

    /// Creates a new optimistic [`Transaction`].
    ///
    /// Use the transaction to issue requests like [`get`](Transaction::get) or
    /// [`put`](Transaction::put).
    ///
    /// Write operations do not lock data in TiKV, thus the commit request may fail due to a write
    /// conflict.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client.begin_optimistic().await.unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_optimistic(&self) -> Result<Transaction> {
        let timestamp = self.current_timestamp().await?;
        debug!(
            "began optimistic transaction, start_ts: {}",
            timestamp.version()
        );
        Ok(self.new_transaction(timestamp, TransactionOptions::new_optimistic()))
    }

    /// Creates a new pessimistic [`Transaction`].
    ///
    /// Write operations will lock the data until committed, thus commit requests should not suffer
    /// from write conflicts.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client.begin_pessimistic().await.unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_pessimistic(&self) -> Result<Transaction> {
        let timestamp = self.current_timestamp().await?;
        debug!(
            "began pessimistic transaction, start_ts: {}",
            timestamp.version()
        );
        Ok(self.new_transaction(timestamp, TransactionOptions::new_pessimistic()))
    }

    /// Create a new customized [`Transaction`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient, TransactionOptions};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client
    ///     .begin_with_options(TransactionOptions::default().use_async_commit())
    ///     .await
    ///     .unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_with_options(&self, options: TransactionOptions) -> Result<Transaction> {
        let timestamp = self.current_timestamp().await?;
        debug!("began transaction, start_ts: {}", timestamp.version());
        Ok(self.new_transaction(timestamp, options))
    }

    /// Create a new [`Snapshot`](Snapshot) at the given [`Timestamp`](Timestamp).
    pub fn snapshot(&self, timestamp: Timestamp, options: TransactionOptions) -> Snapshot {
        debug!("creating new snapshot");
        Snapshot::new(self.new_transaction(timestamp, options.read_only()))
    }

    /// Retrieve the current [`Timestamp`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let timestamp = client.current_timestamp().await.unwrap();
    /// # });
    /// ```
    pub async fn current_timestamp(&self) -> Result<Timestamp> {
        self.pd.clone().get_timestamp().await
    }

    /// Request garbage collection (GC) of the TiKV cluster.
    ///
    /// GC deletes MVCC records whose timestamp is lower than the given `safepoint`. We must guarantee
    ///  that all transactions started before this timestamp had committed. We can keep an active
    /// transaction list in application to decide which is the minimal start timestamp of them.
    ///
    /// For each key, the last mutation record (unless it's a deletion) before `safepoint` is retained.
    ///
    /// GC is performed by:
    /// 1. resolving all locks with timestamp <= `safepoint`
    /// 2. updating PD's known safepoint
    ///
    /// This is a simplified version of [GC in TiDB](https://docs.pingcap.com/tidb/stable/garbage-collection-overview).
    /// We skip the second step "delete ranges" which is an optimization for TiDB.
    pub async fn gc(&self, safepoint: Timestamp) -> Result<bool> {
        debug!("invoking transactional gc request");

        let options = ResolveLocksOptions {
            batch_size: SCAN_LOCK_BATCH_SIZE,
            ..Default::default()
        };
        self.cleanup_locks(.., &safepoint, options).await?;

        // update safepoint to PD
        let res: bool = self
            .pd
            .clone()
            .update_safepoint(safepoint.version())
            .await?;
        if !res {
            info!(
                "GC safepoint not updated: PD already holds a safepoint newer than the requested {}",
                safepoint.version()
            );
        }
        Ok(res)
    }

    pub async fn cleanup_locks(
        &self,
        range: impl Into<BoundRange>,
        safepoint: &Timestamp,
        options: ResolveLocksOptions,
    ) -> Result<CleanupLocksResult> {
        debug!("invoking cleanup async commit locks");
        // scan all locks with ts <= safepoint
        let ctx = ResolveLocksContext::default();
        let backoff = Backoff::equal_jitter_backoff(100, 10000, 50);
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_scan_lock_request(range, safepoint, options.batch_size);
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .cleanup_locks(ctx.clone(), options, backoff, self.keyspace)
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .extract_error()
            .merge(crate::request::Collect)
            .plan();
        plan.execute().await
    }

    // Note: `batch_size` must be >= expected number of locks.
    pub async fn scan_locks(
        &self,
        safepoint: &Timestamp,
        range: impl Into<BoundRange>,
        batch_size: u32,
    ) -> Result<Vec<ProtoLockInfo>> {
        use crate::request::TruncateKeyspace;

        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_scan_lock_request(range, safepoint, batch_size);
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .merge(crate::request::Collect)
            .plan();
        Ok(plan.execute().await?.truncate_keyspace(self.keyspace))
    }

    /// Resolves the given locks and returns any that remain live.
    ///
    /// This method retries until either all locks are resolved or the provided
    /// `backoff` is exhausted. The `timestamp` is used as the caller start
    /// timestamp when checking transaction status.
    pub async fn resolve_locks(
        &self,
        locks: Vec<ProtoLockInfo>,
        timestamp: Timestamp,
        mut backoff: Backoff,
    ) -> Result<Vec<ProtoLockInfo>> {
        use crate::request::TruncateKeyspace;

        let mut live_locks = locks;
        loop {
            let resolved_locks = resolve_locks(
                live_locks.encode_keyspace(self.keyspace, KeyMode::Txn),
                timestamp.clone(),
                self.pd.clone(),
                self.keyspace,
            )
            .await?;
            live_locks = resolved_locks.truncate_keyspace(self.keyspace);
            if live_locks.is_empty() {
                return Ok(live_locks);
            }

            match backoff.next_delay_duration() {
                None => return Ok(live_locks),
                Some(delay_duration) => {
                    tokio::time::sleep(delay_duration).await;
                }
            }
        }
    }

    /// Cleans up all keys in a range and quickly reclaim disk space.
    ///
    /// The range can span over multiple regions.
    ///
    /// Note that the request will directly delete data from RocksDB, and all MVCC will be erased.
    ///
    /// This interface is intended for special scenarios that resemble operations like "drop table" or "drop database" in TiDB.
    pub async fn unsafe_destroy_range(&self, range: impl Into<BoundRange>) -> Result<()> {
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_unsafe_destroy_range_request(range);
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .all_stores(DEFAULT_STORE_BACKOFF)
            .merge(crate::request::Collect)
            .plan();
        plan.execute().await
    }

    /// Locate the TiKV region covering `key` via PD's region cache.
    ///
    /// Returns `(leader_store_id, region_start_key, region_end_key)` with
    /// keyspace prefix stripped. An empty `region_end_key` means unbounded.
    pub async fn locate_region(&self, key: impl Into<Key>) -> Result<(u64, Key, Key)> {
        let encoded = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let region = self.pd.region_for_key(&encoded).await?;
        let store_id = region.get_store_id()?;
        let start = region.start_key().truncate_keyspace(self.keyspace);
        let end = region.end_key().truncate_keyspace(self.keyspace);
        Ok((store_id, start, end))
    }

    /// Dispatch a `coprocessor_v2` `RawCoprocessorRequest` over transactional
    /// key ranges using this client's PD region cache and `RegionError` retry.
    pub async fn coprocessor(
        &self,
        copr_name: impl Into<String>,
        copr_version_req: impl Into<String>,
        ranges: impl IntoIterator<Item = impl Into<BoundRange>>,
        request_builder: impl Fn(metapb::Region, Vec<Range<Key>>) -> Vec<u8> + Send + Sync + 'static,
    ) -> Result<Vec<(Vec<Range<Key>>, Vec<u8>)>> {
        self.coprocessor_with_options(
            copr_name,
            copr_version_req,
            ranges,
            CoprocessorOptions::default(),
            request_builder,
        )
        .await
    }

    /// Dispatch a `coprocessor_v2` `RawCoprocessorRequest` over transactional
    /// key ranges with explicit [`CoprocessorOptions`] (`not_fill_cache`,
    /// `replica_read`, `stale_read`).
    pub async fn coprocessor_with_options(
        &self,
        copr_name: impl Into<String>,
        copr_version_req: impl Into<String>,
        ranges: impl IntoIterator<Item = impl Into<BoundRange>>,
        options: CoprocessorOptions,
        request_builder: impl Fn(metapb::Region, Vec<Range<Key>>) -> Vec<u8> + Send + Sync + 'static,
    ) -> Result<Vec<(Vec<Range<Key>>, Vec<u8>)>> {
        let copr_version_req = copr_version_req.into();
        semver::VersionReq::from_str(&copr_version_req)?;
        let ranges = ranges
            .into_iter()
            .map(|range| range.into().encode_keyspace(self.keyspace, KeyMode::Txn));
        let keyspace = self.keyspace;
        let request_builder = move |region, ranges: Vec<Range<Key>>| {
            request_builder(
                region,
                ranges
                    .into_iter()
                    .map(|range| range.truncate_keyspace(keyspace))
                    .collect(),
            )
        };
        let mut req = new_raw_coprocessor_request(
            copr_name.into(),
            copr_version_req,
            ranges,
            request_builder,
        );
        req.set_context_flags(
            options.not_fill_cache,
            options.replica_read,
            options.stale_read,
        );
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .preserve_shard()
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .post_process_default()
            .plan();
        Ok(plan
            .execute()
            .await?
            .into_iter()
            .map(|(ranges, data)| (ranges.truncate_keyspace(keyspace), data))
            .collect())
    }

    /// Dispatch a `coprocessor_v2` `RawCoprocessorRequest` over point keys,
    /// grouping keys by TiKV region and running per-region RPCs in parallel.
    pub async fn coprocessor_keys(
        &self,
        copr_name: impl Into<String>,
        copr_version_req: impl Into<String>,
        keys: impl IntoIterator<Item = impl Into<Key>>,
        request_builder: impl Fn(metapb::Region, Vec<Key>) -> Vec<u8> + Send + Sync + 'static,
    ) -> Result<Vec<(Vec<Key>, Vec<u8>)>> {
        self.coprocessor_keys_with_options(
            copr_name,
            copr_version_req,
            keys,
            CoprocessorOptions::default(),
            request_builder,
        )
        .await
    }

    /// Dispatch a `coprocessor_v2` `RawCoprocessorRequest` over point keys with
    /// explicit [`CoprocessorOptions`] (`not_fill_cache`, `replica_read`,
    /// `stale_read`).
    pub async fn coprocessor_keys_with_options(
        &self,
        copr_name: impl Into<String>,
        copr_version_req: impl Into<String>,
        keys: impl IntoIterator<Item = impl Into<Key>>,
        options: CoprocessorOptions,
        request_builder: impl Fn(metapb::Region, Vec<Key>) -> Vec<u8> + Send + Sync + 'static,
    ) -> Result<Vec<(Vec<Key>, Vec<u8>)>> {
        let copr_version_req = copr_version_req.into();
        semver::VersionReq::from_str(&copr_version_req)?;
        let encoded_keys: Vec<Vec<u8>> = keys
            .into_iter()
            .map(|k| {
                let encoded: Key = k.into().encode_keyspace(self.keyspace, KeyMode::Txn);
                encoded.into()
            })
            .collect();
        if encoded_keys.is_empty() {
            return Ok(Vec::new());
        }
        let keyspace = self.keyspace;
        let mut req = new_raw_coprocessor_keys_request(
            copr_name.into(),
            copr_version_req,
            encoded_keys,
            move |region: metapb::Region, shard_keys: Vec<Key>| {
                let truncated = shard_keys
                    .into_iter()
                    .map(|k| k.truncate_keyspace(keyspace))
                    .collect();
                request_builder(region, truncated)
            },
        );
        req.set_context_flags(
            options.not_fill_cache,
            options.replica_read,
            options.stale_read,
        );
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .preserve_shard()
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .post_process_default()
            .plan();
        Ok(plan
            .execute()
            .await?
            .into_iter()
            .map(|(shard_keys, data)| {
                (
                    shard_keys
                        .into_iter()
                        .map(|k| k.truncate_keyspace(keyspace))
                        .collect(),
                    data,
                )
            })
            .collect())
    }

    /// Resolve a single protobuf-encoded `kvrpcpb::LockInfo` returned by a
    /// `coprocessor_v2` plugin envelope.
    pub async fn resolve_encoded_lock(
        &self,
        lock_info_bytes: &[u8],
        timestamp: Timestamp,
        backoff: Backoff,
    ) -> Result<Vec<ProtoLockInfo>> {
        use prost::Message;
        let lock = ProtoLockInfo::decode(lock_info_bytes).map_err(|e| {
            crate::Error::StringError(format!("invalid protobuf LockInfo payload: {e}"))
        })?;
        self.resolve_locks(vec![lock], timestamp, backoff).await
    }

    fn new_transaction(&self, timestamp: Timestamp, options: TransactionOptions) -> Transaction {
        Transaction::new(timestamp, self.pd.clone(), options, self.keyspace)
    }
}

#[cfg(test)]
mod coprocessor_tests {
    use prost::Message;

    use super::*;

    #[test]
    fn decode_proto_lock_info_roundtrip() {
        let lock = ProtoLockInfo {
            key: b"k1".to_vec(),
            primary_lock: b"p1".to_vec(),
            lock_version: 42,
            ..Default::default()
        };
        let encoded = lock.encode_to_vec();
        let decoded = ProtoLockInfo::decode(encoded.as_slice()).expect("decode");
        assert_eq!(decoded.key, b"k1");
        assert_eq!(decoded.primary_lock, b"p1");
        assert_eq!(decoded.lock_version, 42);
    }

    #[test]
    fn coprocessor_options_builders_set_context_flags() {
        let opts = CoprocessorOptions::default()
            .with_not_fill_cache(true)
            .with_replica_read(true)
            .with_stale_read(true);
        assert!(opts.not_fill_cache);
        assert!(opts.replica_read);
        assert!(opts.stale_read);
    }

    #[tokio::test]
    async fn coprocessor_keys_groups_keys_by_region_and_propagates_options() {
        use crate::mock::{MockKvClient, MockPdClient};
        use crate::proto::kvrpcpb;
        use std::any::Any;
        use std::sync::{Arc, Mutex};

        let observed: Arc<Mutex<Vec<(Vec<Vec<u8>>, bool, bool, bool)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let observed_cb = observed.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let req = req
                    .downcast_ref::<kvrpcpb::RawCoprocessorRequest>()
                    .expect("RawCoprocessorRequest");
                let ctx = req.context.as_ref().expect("context");
                let keys: Vec<Vec<u8>> = req.ranges.iter().map(|r| r.start_key.clone()).collect();
                observed_cb.lock().unwrap().push((
                    keys,
                    ctx.not_fill_cache,
                    ctx.replica_read,
                    ctx.stale_read,
                ));
                let mut resp = kvrpcpb::RawCoprocessorResponse::default();
                resp.data = req.data.clone();
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));

        let mut req = new_raw_coprocessor_keys_request(
            "knot-coproc".to_string(),
            ">=0.3.0".to_string(),
            vec![vec![1u8], vec![5u8], vec![20u8]],
            |_region, keys| vec![keys.len() as u8],
        );
        let opts = CoprocessorOptions::default()
            .with_not_fill_cache(true)
            .with_replica_read(true);
        req.set_context_flags(opts.not_fill_cache, opts.replica_read, opts.stale_read);
        let plan = crate::request::PlanBuilder::new(pd, Keyspace::Disable, req)
            .preserve_shard()
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .post_process_default()
            .plan();
        let res = plan.execute().await.expect("execute");

        assert_eq!(res.len(), 2, "expected 2 region shards");
        let calls = observed.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for (keys, not_fill_cache, replica_read, stale_read) in calls.iter() {
            assert!(!keys.is_empty());
            assert!(*not_fill_cache);
            assert!(*replica_read);
            assert!(!*stale_read);
        }
    }
}
