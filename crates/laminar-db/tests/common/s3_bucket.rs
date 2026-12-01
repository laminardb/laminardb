//! The `warehouse` bucket of the S3 on localhost:9000 that `tests/docker/iceberg-compose.yml`
//! provides (start it with its own `-p` project name), read by a files source.

use std::sync::Arc;

use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};

const ENDPOINT: &str = "http://localhost:9000";
const BUCKET: &str = "warehouse";

pub fn bucket() -> Arc<dyn ObjectStore> {
    Arc::new(
        AmazonS3Builder::new()
            .with_bucket_name(BUCKET)
            .with_endpoint(ENDPOINT)
            .with_access_key_id("minioadmin")
            .with_secret_access_key("minioadmin")
            .with_region("us-east-1")
            .with_allow_http(true)
            .build()
            .expect("S3 client"),
    )
}

/// Put `ids` at `key` as JSON lines.
pub async fn put_ids(store: &dyn ObjectStore, key: &str, ids: impl IntoIterator<Item = i64>) {
    let body: String = ids
        .into_iter()
        .map(|id| format!("{{\"id\":{id}}}\n"))
        .collect();
    store
        .put(&ObjectPath::from(key), PutPayload::from(body.into_bytes()))
        .await
        .expect("put object");
}

/// The options of a files source reading the directory `prefix` of the bucket. The secret is
/// named by `secret_variable`, a config or environment variable, since durable DDL may not hold
/// it.
pub fn files_source_options(prefix: &str, secret_variable: &str) -> String {
    format!(
        "'path' = 's3://{BUCKET}/{prefix}', 'storage.aws_endpoint' = '{ENDPOINT}', \
         'storage.aws_access_key_id' = 'minioadmin', \
         'storage.aws_secret_access_key' = '${{{secret_variable}}}', \
         'storage.aws_region' = 'us-east-1', 'storage.aws_allow_http' = 'true'"
    )
}
