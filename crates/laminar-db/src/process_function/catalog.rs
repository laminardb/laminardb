//! Process bindings are sealed as typed stream DDL; code is supplied by the deployment.

use laminar_sql::parser::StreamingStatement;

use super::statement::defines_process_stream;
use crate::db::DbState;
use crate::{DbError, DdlInfo, ExecuteResult, LaminarDB};

impl LaminarDB {
    /// The statements that a bootstrap adds for a registered function.
    #[cfg(all(test, feature = "cluster"))]
    pub(crate) fn process_function_bootstrap_sql(
        &self,
        output_name: &str,
    ) -> Result<Vec<String>, DbError> {
        let manager = self.connector_manager.lock();
        let registration = manager
            .registered_process_function(output_name)
            .ok_or_else(|| DbError::InvalidOperation("process binding does not exist".into()))?;
        registration.catalog_statements()
    }

    /// Create the stream of a registered function that `sql`, a statement of the catalog, defines:
    /// with all its other outputs on one node, and alone in a cluster, whose catalog names each.
    /// `None` for a statement that defines anything else.
    pub(crate) async fn create_bound_process_stream(
        &self,
        sql: &str,
        statement: &StreamingStatement,
        stream: &str,
    ) -> Result<Option<ExecuteResult>, DbError> {
        if !defines_process_stream(statement)? {
            return Ok(None);
        }
        let registered = {
            let manager = self.connector_manager.lock();
            let mut functions = manager.registered_process_functions();
            functions.find_map(|function| {
                let mut outputs = function.output_streams();
                let output = outputs.find(|output| output.name == stream)?;
                Some((function.clone(), output))
            })
        };
        let Some((registration, output)) = registered else {
            return Err(DbError::Unsupported(format!(
                "the catalog names '{stream}' as an output of a process function, and no function \
                 that is registered here publishes it: register the function before its \
                 definitions"
            )));
        };
        self.require_topology_change_of_function(stream)?;
        if crate::pipeline_identity::canonical_sql(sql)
            != crate::pipeline_identity::canonical_sql(&registration.stream_ddl(&output)?)
        {
            return Err(DbError::Unsupported(format!(
                "process function '{}' differs from the catalog in its input, function id, \
                 `pipeline_state_id`, schemas, key, event-time columns or state format: it is \
                 another function, which needs a name of its own",
                registration.output_name
            )));
        }
        let main_output = &registration.output_name;
        let published = self
            .connector_manager
            .lock()
            .process_event_time(main_output)
            .filter(|_| stream != main_output);
        let event_time = match published {
            Some(event_time) => event_time,
            None => self.admit_process_input(&registration).await?,
        };
        #[cfg(feature = "cluster")]
        if stream == main_output {
            self.validate_cluster_process_depth(stream, &registration.input_name)
                .await?;
        }
        let outputs = if self.is_cluster_runtime() {
            vec![output]
        } else {
            registration.output_streams().collect()
        };
        self.publish_process_streams(
            &registration.output_name,
            &outputs,
            event_time.max_out_of_orderness,
        )?;
        Ok(Some(ExecuteResult::Ddl(DdlInfo {
            statement_type: "CREATE STREAM".into(),
            object_name: stream.into(),
            #[cfg(feature = "cluster")]
            topology_operation: None,
            applied: true,
        })))
    }

    /// The catalog of a cluster and a topology change create functions. Before its first
    /// checkpoint, a database on one node runs each function that is registered.
    fn require_topology_change_of_function(&self, stream: &str) -> Result<(), DbError> {
        let is_allowed = self.applies_topology_change()
            || (self.is_cluster_runtime() && DbState::load(&self.state) == DbState::Created);
        if is_allowed {
            return Ok(());
        }
        Err(DbError::Unsupported(format!(
            "process function '{stream}' can be created only by a topology change of a database \
             that has committed a checkpoint; before that, registering it is enough"
        )))
    }
}

#[cfg(all(test, feature = "cluster"))]
mod tests {
    use super::*;
    use crate::process_function::named_output_tests::{triage_descriptor, Triage};
    use crate::process_function::tests::{descriptor, AccountActivity};
    use laminar_connectors::connector::DeliveryGuarantee;
    use laminar_core::cluster::control::{ClusterController, InMemoryKv};
    use laminar_core::cluster::discovery::NodeId;
    use std::sync::Arc;

    async fn database() -> Arc<LaminarDB> {
        let (_, membership) = tokio::sync::watch::channel(Vec::new());
        let controller = Arc::new(ClusterController::new(
            NodeId(7),
            Arc::new(InMemoryKv::new(NodeId(7))),
            None,
            membership,
        ));
        controller
            .set_process_lease_deadline(Arc::new(
                laminar_core::cluster::control::LeaseDeadline::live_for(
                    std::time::Duration::from_secs(30),
                ),
            ))
            .unwrap();
        LaminarDB::builder()
            .cluster_controller(controller)
            .cluster_checkpoint_object_store(Arc::new(object_store::memory::InMemory::new()))
            .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
            .build()
            .await
            .unwrap()
    }

    async fn create(
        db: &LaminarDB,
        sql: &str,
        stream: &str,
    ) -> Result<Option<ExecuteResult>, DbError> {
        let statement = &laminar_sql::parse_streaming_sql(sql).unwrap()[0];
        db.create_bound_process_stream(sql, statement, stream).await
    }

    #[tokio::test]
    async fn each_output_has_a_definition_that_binds_its_schema() {
        let db = database().await;
        db.register_native_process_function(
            "activity",
            "events",
            triage_descriptor(),
            Arc::new(Triage),
        )
        .await
        .unwrap();
        let statements = db.process_function_bootstrap_sql("activity").unwrap();
        let [_, alerts, dead_letters] = &statements[..] else {
            panic!("a definition for each output: {statements:?}");
        };
        let schema_sha256 = alerts.rsplit('\'').nth(1).unwrap();
        let other_schema = alerts.replace(schema_sha256, &"0".repeat(64));
        for changed in [&other_schema, dead_letters] {
            let error = create(&db, changed, "activity_alerts").await.unwrap_err();
            assert!(
                error.to_string().contains("differs from the catalog"),
                "{error}"
            );
        }
        let error = db
            .register_native_process_function(
                "activity_alerts",
                "events",
                descriptor(),
                Arc::new(AccountActivity),
            )
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("already publishes 'activity_alerts'"),
            "{error}"
        );
        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_catalog_definition_must_match_the_registered_state_contract() {
        let db = database().await;
        db.register_native_process_function(
            "activity",
            "events",
            descriptor(),
            Arc::new(AccountActivity),
        )
        .await
        .unwrap();
        let [ddl] = db
            .process_function_bootstrap_sql("activity")
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(laminar_sql::parse_streaming_sql(&ddl).unwrap().len(), 1);
        let contract_sha256 = descriptor().state_contract_sha256().unwrap();
        let other_contract = ddl.replace(&contract_sha256, &"0".repeat(64));
        for (changed, reason) in [
            (
                format!("{ddl} WHERE amount > 0"),
                "without any other clause",
            ),
            (format!("{ddl} LIMIT 1"), "without any other clause"),
            (other_contract, "differs from the catalog"),
        ] {
            let error = create(&db, &changed, "activity").await.unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
            assert!(db.catalog.get_stream_entry("activity").is_none());
        }
        assert!(db
            .register_native_process_function(
                "activity",
                "events",
                descriptor(),
                Arc::new(AccountActivity)
            )
            .await
            .is_err());
        assert!(db.process_function_bootstrap_sql("unknown").is_err());
        db.shutdown().await.unwrap();
    }
}
