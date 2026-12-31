//! Initial copy of a collection.
//!
//! Record cluster time T with one majority `find` on the collection that is
//! copied, then scan with a majority read. The mark is read there and not
//! from a collection of `admin`: whoever copies a collection can read it,
//! and a hosted service gives its users nothing on `admin` (issue #25).
//! The scan is a cursor in batches of [`SEED_BATCH`]. It is not loaded into one `Vec`.
//! The caller opens the change stream with `startAtOperationTime: T` and applies the
//! overlap as whole-document replaces.

use ce_stream_core::error::{Error, Result};
use ce_stream_core::event::{ChangeOp, CloudEvent, PayloadMode, TableRef};
use futures_util::StreamExt;
use mongodb::bson::{doc, Document};
use mongodb::options::ReadConcern;
use mongodb::{Client, Cursor};
use serde_json::json;

use crate::bson_json::document_image;
use crate::checkpoint::ClusterTime;
use crate::source::map_mongo;

/// Documents per `getMore`. Large enough to cut round trips, small enough to bound memory.
pub const SEED_BATCH: u32 = 512;

/// The seed cut on MongoDB, on the consumer's client: a majority read at the
/// cluster time holds everything before it, so there is nothing to wait for.
/// `database` and `collection` name the collection that is copied, or one of
/// them when a mark serves several: the time is the cluster's.
pub struct MongoSeedCut {
    pub client: Client,
    pub database: String,
    pub collection: String,
}

#[async_trait::async_trait]
impl ce_stream_core::SeedCut for MongoSeedCut {
    async fn mark(&self) -> Result<ce_stream_core::SourcePosition> {
        let time = note_cluster_time(&self.client, &self.database, &self.collection).await?;
        let payload = crate::checkpoint::MongoCheckpoint {
            resume_token: serde_json::Value::Null,
            cluster_time: Some(time),
            seed_cluster_time: Some(time),
        }
        .to_checkpoint()
        .payload;
        Ok(ce_stream_core::SourcePosition {
            adapter: crate::checkpoint::ADAPTER.into(),
            at: payload.clone(),
            after: payload,
        })
    }

    async fn wait_settled(&self, _mark: &ce_stream_core::SourcePosition) -> Result<()> {
        Ok(())
    }
}

/// The mark of a seed: a cluster time such that a majority scan started
/// after it holds everything written before it, and a change stream opened
/// at it shows everything written after it. Read from `collection`, which
/// may be empty or not exist yet.
pub async fn note_cluster_time(
    client: &Client,
    database: &str,
    collection: &str,
) -> Result<ClusterTime> {
    let mut session = client.start_session().await.map_err(map_mongo)?;
    // `ping` rejects readConcern. A majority find is the smallest command that returns one.
    client
        .database(database)
        .run_command(doc! {
            "find": collection,
            "filter": {},
            "limit": 1,
            "batchSize": 1,
            "readConcern": { "level": "majority" }
        })
        .session(&mut session)
        .await
        .map_err(map_mongo)?;
    let ts = session
        .operation_time()
        .ok_or_else(|| Error::Source("majority find did not return an operationTime".into()))?;
    Ok(ClusterTime {
        t: ts.time,
        i: ts.increment,
    })
}

pub async fn open_seed_cursor(
    client: &Client,
    database: &str,
    collection: &str,
) -> Result<Cursor<Document>> {
    client
        .database(database)
        .collection::<Document>(collection)
        .find(doc! {})
        .read_concern(ReadConcern::majority())
        .batch_size(SEED_BATCH)
        .await
        .map_err(map_mongo)
}

/// Next [`SEED_BATCH`] documents as row events. An empty vec means the cursor is done.
pub async fn read_seed_batch(
    cursor: &mut Cursor<Document>,
    source_id: &str,
    table: &TableRef,
    cluster_time: ClusterTime,
    mode: PayloadMode,
) -> Result<Vec<CloudEvent>> {
    let mut events = Vec::with_capacity(SEED_BATCH as usize);
    let mut ext = serde_json::Map::new();
    ext.insert(
        "clusterTime".into(),
        json!({"t": cluster_time.t, "i": cluster_time.i}),
    );
    while events.len() < SEED_BATCH as usize {
        let Some(doc) = cursor.next().await.transpose().map_err(map_mongo)? else {
            break;
        };
        let data = match mode {
            PayloadMode::Signal => json!({"op": "insert", "signal": true}),
            PayloadMode::Full => document_image(&doc).row_data("insert", "after"),
        };
        events.push(CloudEvent::row_change(
            source_id,
            table,
            ChangeOp::Insert,
            data,
            ext.clone(),
        ));
    }
    Ok(events)
}
