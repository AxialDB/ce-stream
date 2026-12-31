//! The seed's mark, read from the collection that is copied (issue #25),
//! against a real replica set. Ignored by default:
//!
//! ```text
//! CE_STREAM_MONGO_URI=mongodb://127.0.0.1:27017/?replicaSet=rs0 \
//!   cargo test -p ce-stream-mongo --test seed_mark_live -- --ignored
//! ```
//!
//! `CE_STREAM_MONGO_DB` names the database the test writes to (default
//! `ce_stream_seed_mark_live`). With a hosted service's URI and the one
//! database its user may write, this is the case the issue is about: a user
//! with nothing on `admin`.

use std::time::Duration;

use ce_stream_core::SeedCut;
use ce_stream_mongo::{note_cluster_time, open_seed_cursor, MongoSeedCut};
use futures_util::StreamExt;
use mongodb::bson::{doc, Document, Timestamp};
use mongodb::Client;

const WITH_DOCUMENTS: &str = "seed_mark_with_documents";
const EMPTY: &str = "seed_mark_empty";
const NOT_THERE: &str = "seed_mark_not_there";

#[tokio::test]
#[ignore = "needs CE_STREAM_MONGO_URI (a MongoDB 8.0+ replica set)"]
async fn the_mark_is_read_from_the_copied_collection() {
    let Ok(uri) = std::env::var("CE_STREAM_MONGO_URI") else {
        eprintln!("SKIPPED: CE_STREAM_MONGO_URI is not set, no MongoDB was reached");
        return;
    };
    let name =
        std::env::var("CE_STREAM_MONGO_DB").unwrap_or_else(|_| "ce_stream_seed_mark_live".into());
    let client = Client::with_uri_str(&uri).await.unwrap();
    let db = client.database(&name);
    for collection in [WITH_DOCUMENTS, EMPTY, NOT_THERE] {
        db.collection::<Document>(collection).drop().await.unwrap();
    }
    db.collection::<Document>(WITH_DOCUMENTS)
        .insert_many((0..3).map(|n| doc! { "_id": n, "v": n }))
        .await
        .unwrap();
    db.create_collection(EMPTY).await.unwrap();

    for (collection, before) in [(WITH_DOCUMENTS, 3), (EMPTY, 0), (NOT_THERE, 0)] {
        // The mark, both ways a consumer takes it.
        let mark = note_cluster_time(&client, &name, collection)
            .await
            .unwrap_or_else(|err| panic!("{collection}: the mark: {err}"));
        assert!(mark.t > 0, "{collection}: {mark:?}");
        let cut = MongoSeedCut {
            client: client.clone(),
            database: name.clone(),
            collection: collection.into(),
        };
        let position = cut.mark().await.unwrap();
        cut.wait_settled(&position).await.unwrap();
        assert_eq!(position.adapter, "mongo");

        // A change stream opened at the mark shows what is written after it.
        let mut stream = db
            .collection::<Document>(collection)
            .watch()
            .start_at_operation_time(Timestamp {
                time: mark.t,
                increment: mark.i,
            })
            .await
            .unwrap_or_else(|err| panic!("{collection}: the stream at the mark: {err}"));
        db.collection::<Document>(collection)
            .insert_one(doc! { "_id": 100, "v": 100 })
            .await
            .unwrap();
        let shown = tokio::time::timeout(Duration::from_secs(30), stream.next())
            .await
            .unwrap_or_else(|_| panic!("{collection}: the stream shows nothing after the mark"))
            .expect("the stream ended")
            .unwrap();
        assert_eq!(
            shown.document_key,
            Some(doc! { "_id": 100 }),
            "{collection}"
        );

        // The majority scan holds what was written before the mark.
        let mut cursor = open_seed_cursor(&client, &name, collection).await.unwrap();
        let mut held = 0;
        while let Some(document) = cursor.next().await {
            if document.unwrap().get_i32("_id").unwrap() != 100 {
                held += 1;
            }
        }
        assert_eq!(held, before, "{collection}");
    }
    for collection in [WITH_DOCUMENTS, EMPTY, NOT_THERE] {
        db.collection::<Document>(collection).drop().await.unwrap();
    }
}
