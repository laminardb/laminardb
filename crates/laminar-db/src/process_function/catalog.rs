//! Process bindings are sealed as typed stream DDL; code is supplied by the deployment.

use super::named_outputs::OutputStream;
use super::ProcessFunctionRegistration;
use crate::db::DbState;
use crate::{DbError, DdlInfo, ExecuteResult, LaminarDB};

const MAIN_OUTPUT: &str = "laminar_process";
const SIDE_OUTPUT: &str = "laminar_process_output";

impl ProcessFunctionRegistration {
    /// The statement that defines one of the function's streams. It binds only what the stored state
    /// and the output depend on, so that a new handler version can start over a sealed catalog.
    pub(crate) fn stream_ddl(&self, output: &OutputStream) -> Result<String, DbError> {
        let definition = if output.name == self.output_name {
            format!(
                "{MAIN_OUTPUT}('{}', '{}')",
                self.input_name,
                self.descriptor.state_contract_sha256()?
            )
        } else {
            format!(
                "{SIDE_OUTPUT}('{}', '{}')",
                self.output_name,
                output.contract_sha256()?
            )
        };
        Ok(format!(
            "CREATE STREAM {} AS SELECT * FROM {definition}",
            output.name
        ))
    }

    /// The statement that defines the main output, then one for each other output.
    #[cfg(feature = "cluster")]
    pub(crate) fn catalog_statements(&self) -> Result<Vec<String>, DbError> {
        let outputs = self.output_streams();
        outputs.map(|output| self.stream_ddl(&output)).collect()
    }
}

impl LaminarDB {
    /// Return the canonical DDL of a registered cluster process binding: a statement for the main
    /// output, then one for each other output. [`Self::execute_cluster_bootstrap_batch`] adds them
    /// after the function's input, unless the batch has them after it and before their consumers.
    /// Every node must register the same handler before it bootstraps or replays that catalog: nodes
    /// with different handlers refuse to exchange rows. After every node has stopped, all of them
    /// may register a new handler version over the same state and outputs. SQL never loads code.
    ///
    /// # Errors
    /// Rejects an unknown binding.
    #[cfg(feature = "cluster")]
    pub fn process_function_bootstrap_sql(
        &self,
        output_name: &str,
    ) -> Result<Vec<String>, DbError> {
        let manager = self.connector_manager.lock();
        let registration = manager
            .process_functions()
            .get(output_name)
            .ok_or_else(|| DbError::InvalidOperation("process binding does not exist".into()))?;
        registration.catalog_statements()
    }

    pub(crate) async fn create_bound_process_stream(
        &self,
        sql: &str,
        stream: &str,
    ) -> Result<Option<ExecuteResult>, DbError> {
        let registered = {
            let manager = self.connector_manager.lock();
            let mut functions = manager.process_functions().values();
            functions.find_map(|function| {
                let mut outputs = function.output_streams();
                let output = outputs.find(|output| output.name == stream)?;
                Some((function.clone(), output))
            })
        };
        let Some((registration, output)) = registered else {
            let is_process_output = [MAIN_OUTPUT, SIDE_OUTPUT].iter().any(|function| {
                sql.starts_with(&format!(
                    "CREATE STREAM {stream} AS SELECT * FROM {function}("
                ))
            });
            if is_process_output {
                return Err(DbError::Unsupported(format!(
                    "no process function that this node has registered publishes '{stream}'; a \
                     cluster keeps the outputs of its functions until it starts with a new \
                     checkpoint location"
                )));
            }
            return Ok(None);
        };
        if !self.is_cluster_runtime() || DbState::load(&self.state) != DbState::Created {
            return Err(DbError::Unsupported(
                "process invocation DDL requires cluster startup bootstrap".into(),
            ));
        }
        if crate::pipeline_identity::canonical_sql(sql)
            != crate::pipeline_identity::canonical_sql(&registration.stream_ddl(&output)?)
        {
            return Err(DbError::Unsupported(format!(
                "process function '{}' differs from the catalog of the cluster in its source, \
                 function id, `pipeline_state_id`, schemas, key, event-time columns or state \
                 format; such a change needs a new checkpoint location",
                registration.output_name
            )));
        }
        let input = self.admit_process_input(&registration).await?;
        #[cfg(feature = "cluster")]
        if stream == registration.output_name {
            self.validate_cluster_process_depth(stream, &registration.input_name)
                .await?;
        }
        self.publish_process_streams(&registration.output_name, &[output], &input)?;
        Ok(Some(ExecuteResult::Ddl(DdlInfo {
            statement_type: "CREATE STREAM".into(),
            object_name: stream.into(),
            #[cfg(feature = "cluster")]
            topology_operation: None,
            applied: true,
        })))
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
            let error = db
                .create_bound_process_stream(changed, "activity_alerts")
                .await
                .unwrap_err();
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
        for changed in [
            format!("{ddl} WHERE amount > 0"),
            format!("{ddl} LIMIT 1"),
            ddl.replace(
                &descriptor().state_contract_sha256().unwrap(),
                &"0".repeat(64),
            ),
        ] {
            assert!(db
                .create_bound_process_stream(&changed, "activity")
                .await
                .unwrap_err()
                .to_string()
                .contains("differs from the catalog of the cluster"));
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
