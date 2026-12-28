//! MongoDB servers in containers that one test owns.

use std::time::Duration;

use mongodb::bson::doc;
use mongodb::options::ClientOptions;
use testcontainers::core::{ExecCommand, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ContainerRequest, GenericImage, ImageExt};
use tokio::time::sleep;

/// A standalone MongoDB 8.0.
pub fn mongo_image() -> ContainerRequest<GenericImage> {
    GenericImage::new("mongo", "8.0")
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
        .with_exposed_port(27017.into())
        // MongoDB 8.0's per-CPU allocator caches break on Linux 6.19 to 7.0.13, where mongod refuses
        // to start; glibc's rseq registration keeps the caches off on every kernel.
        .with_env_var("GLIBC_TUNABLES", "glibc.pthread.rseq=1")
}

/// Creates a testcontainers MongoDB 8.0 instance and returns the connection URI.
pub async fn start_mongo() -> (ContainerAsync<GenericImage>, String) {
    start_mongo_with(&[]).await
}

/// The same with more `mongod` arguments.
pub async fn start_mongo_with(arguments: &[&str]) -> (ContainerAsync<GenericImage>, String) {
    let container = mongo_image()
        // Replica set required for change streams.
        .with_cmd(
            [
                "mongod",
                "--replSet",
                "rs0",
                "--setParameter",
                "enableTestCommands=1",
            ]
            .iter()
            .chain(arguments)
            .copied(),
        )
        .start()
        .await
        .expect("failed to start MongoDB container");

    let host_port = container.get_host_port_ipv4(27017).await.expect("get port");

    let uri = format!("mongodb://127.0.0.1:{host_port}/?directConnection=true&tls=false");

    // Initialize the replica set.
    let client_options = ClientOptions::parse(&uri).await.unwrap();
    let client = mongodb::Client::with_options(client_options).unwrap();
    let admin = client.database("admin");
    admin
        .run_command(doc! { "replSetInitiate": {} })
        .await
        .expect("init replica set");

    // Wait until the node actually accepts writes. With directConnection=true
    // the driver sends writes straight to this node rather than doing its own
    // primary selection, so `stateStr: PRIMARY` from replSetGetStatus is not
    // enough — a freshly elected primary briefly rejects writes with
    // NotWritablePrimary until catch-up completes. `hello.isWritablePrimary`
    // is the authoritative "ready for writes" signal.
    let mut writable = false;
    for _ in 0..40 {
        if let Ok(hello) = admin.run_command(doc! { "hello": 1 }).await {
            if hello.get_bool("isWritablePrimary").unwrap_or(false) {
                writable = true;
                break;
            }
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert!(writable, "replica set did not become writable in time");

    (container, uri)
}

/// The sharded cluster of `tests/docker/mongodb-sharded.sh` on a MongoDB `version`, and the URI of
/// each mongos.
pub async fn start_sharded_mongo(version: &str) -> (ContainerAsync<GenericImage>, [String; 2]) {
    const MONGOS_PORTS: [u16; 2] = [27401, 27402];
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/docker/mongodb-sharded.sh");
    let container = GenericImage::new("mongo", version)
        .with_wait_for(WaitFor::message_on_stdout("sharded cluster ready"))
        .with_exposed_port(MONGOS_PORTS[0].into())
        .with_exposed_port(MONGOS_PORTS[1].into())
        .with_entrypoint("bash")
        .with_copy_to("/start.sh", script)
        .with_env_var("GLIBC_TUNABLES", "glibc.pthread.rseq=1")
        .with_startup_timeout(Duration::from_secs(120))
        .with_cmd(["/start.sh".to_string(), MONGOS_PORTS[0].to_string()])
        .start()
        .await
        .expect("failed to start the sharded MongoDB container");
    let mut uris = Vec::new();
    for port in MONGOS_PORTS {
        let host_port = container.get_host_port_ipv4(port).await.expect("get port");
        uris.push(format!("mongodb://127.0.0.1:{host_port}/?tls=false"));
    }
    (container, uris.try_into().expect("two mongos"))
}

pub async fn admin_command(client: &mongodb::Client, command: mongodb::bson::Document) {
    client
        .database("admin")
        .run_command(command.clone())
        .await
        .unwrap_or_else(|error| panic!("{command}: {error}"));
}

/// Run `script` on shard sh1; returns what it printed.
pub async fn mongosh_on_sh1(container: &ContainerAsync<GenericImage>, script: &str) -> String {
    let mut mongosh = container
        .exec(ExecCommand::new([
            "mongosh",
            "--quiet",
            "mongodb://127.0.0.1:27021,127.0.0.1:27022,127.0.0.1:27023/?replicaSet=sh1",
            "--eval",
            script,
        ]))
        .await
        .expect("run mongosh on sh1");
    let output = String::from_utf8(mongosh.stdout_to_vec().await.unwrap()).unwrap();
    assert_eq!(mongosh.exit_code().await.unwrap(), Some(0), "{output}");
    output
}

/// Make another member of shard sh1 its primary.
pub async fn step_down_sh1(container: &ContainerAsync<GenericImage>) {
    const STEP_DOWN: &str = r#"
        const before = db.hello().primary;
        db.adminCommand({replSetStepDown: 30, secondaryCatchUpPeriodSecs: 20});
        for (let i = 0; i < 300; i++) {
            const primary = db.hello().primary;
            if (primary && primary !== before) quit(0);
            sleep(100);
        }
        quit(1);"#;
    mongosh_on_sh1(container, STEP_DOWN).await;
}
