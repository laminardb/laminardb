//! The statements that define the streams of a process function. The code that runs is the
//! registered one: a statement names only the input, and what the stored state depends on.

use laminar_sql::parser::{parse_streaming_sql, StreamingStatement};
use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, SetExpr, Statement, TableFactor, Value};

use super::named_outputs::OutputStream;
use super::{ProcessFunctionDescriptor, ProcessFunctionRegistration};
use crate::db::canonical_object_name;
use crate::{DbError, LaminarDB};

const MAIN_OUTPUT: &str = "laminar_process";
const SIDE_OUTPUT: &str = "laminar_process_output";

/// `CREATE STREAM <stream> AS SELECT * FROM laminar_process('<input>')`, or the same over
/// `laminar_process_output('<main output>')`, with or without the contract that the catalog adds.
struct ProcessStreamStatement {
    stream: String,
    function: &'static str,
    argument: String,
    contract_sha256: Option<String>,
}

impl ProcessStreamStatement {
    /// `None` for a statement that defines anything else.
    fn of(statement: &StreamingStatement) -> Result<Option<Self>, DbError> {
        let StreamingStatement::CreateStream { name, query, .. } = statement else {
            return Ok(None);
        };
        let Some((function, arguments)) = called_function(query) else {
            return Ok(None);
        };
        let stream = canonical_object_name(name)?;
        let refused = || {
            DbError::InvalidOperation(format!(
                "a process function is created by CREATE STREAM {stream} AS SELECT * FROM \
                 {MAIN_OUTPUT}('<input>'), without any other clause"
            ))
        };
        let arguments = arguments.ok_or_else(refused)?;
        let canonical = process_stream_ddl(&name.to_string(), function, &arguments);
        let canonical = parse_one(&canonical).map(StreamingStatement::into_definition);
        if canonical != Some(statement.clone().into_definition()) {
            return Err(refused());
        }
        let mut arguments = arguments.into_iter();
        match (arguments.next(), arguments.next(), arguments.next()) {
            (Some(argument), contract_sha256, None) => Ok(Some(Self {
                stream,
                function,
                argument,
                contract_sha256,
            })),
            _ => Err(refused()),
        }
    }
}

fn process_stream_ddl<S: AsRef<str>>(stream: &str, function: &str, arguments: &[S]) -> String {
    let arguments = arguments.iter().map(AsRef::as_ref);
    let arguments = arguments.collect::<Vec<_>>().join("', '");
    format!("CREATE STREAM {stream} AS SELECT * FROM {function}('{arguments}')")
}

/// The statement with which a user creates the function of `main_output` over `input`.
pub(crate) fn creation_statement(main_output: &str, input: &str) -> String {
    process_stream_ddl(main_output, MAIN_OUTPUT, &[input])
}

fn parse_one(sql: &str) -> Option<StreamingStatement> {
    let [statement] = parse_streaming_sql(sql).ok()?.try_into().ok()?;
    Some(statement)
}

/// The function of a process stream that `query` reads first, with its arguments if they are all
/// strings.
fn called_function(query: &StreamingStatement) -> Option<(&'static str, Option<Vec<String>>)> {
    let StreamingStatement::Standard(query) = query else {
        return None;
    };
    let Statement::Query(query) = query.as_ref() else {
        return None;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let TableFactor::Table {
        name,
        args: Some(call),
        ..
    } = &select.from.first()?.relation
    else {
        return None;
    };
    let name = name.to_string();
    let functions = [MAIN_OUTPUT, SIDE_OUTPUT];
    let function = functions
        .into_iter()
        .find(|function| name.eq_ignore_ascii_case(function))?;
    let arguments = call.args.iter().map(|argument| match argument {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => match &value.value {
            Value::SingleQuotedString(argument) if !argument.contains('\'') => {
                Some(argument.clone())
            }
            _ => None,
        },
        _ => None,
    });
    Some((function, arguments.collect()))
}

/// The definition that `statement` gives its object. One of a process function leaves out the
/// contract, which the catalog adds to the statement of a user.
pub(crate) fn definition_without_contract(statement: StreamingStatement) -> StreamingStatement {
    if let Ok(Some(process_stream)) = ProcessStreamStatement::of(&statement) {
        let ProcessStreamStatement {
            stream,
            function,
            argument,
            ..
        } = process_stream;
        let sql = process_stream_ddl(&stream, function, &[argument]);
        if let Some(statement) = parse_one(&sql) {
            return statement.into_definition();
        }
    }
    statement.into_definition()
}

/// Whether `statement` defines a stream of a process function.
pub(crate) fn defines_process_stream(statement: &StreamingStatement) -> Result<bool, DbError> {
    Ok(ProcessStreamStatement::of(statement)?.is_some())
}

/// Whether `statement` creates a process function as a user writes it, without the contract that the
/// catalog adds.
#[cfg(feature = "cluster")]
pub(crate) fn lacks_contract(statement: &StreamingStatement) -> Result<bool, DbError> {
    let created = ProcessStreamStatement::of(statement)?;
    Ok(created.is_some_and(|created| created.contract_sha256.is_none()))
}

impl ProcessFunctionRegistration {
    /// The function that the catalog entry `ddl` creates with `descriptor`, without code to run.
    pub(crate) fn without_handler(
        ddl: &str,
        descriptor: ProcessFunctionDescriptor,
    ) -> Result<Self, DbError> {
        let created = parse_one(ddl).map(|statement| ProcessStreamStatement::of(&statement));
        let created = created.transpose()?.flatten().ok_or_else(|| {
            DbError::Checkpoint(format!("'{ddl}' does not create a process function"))
        })?;
        Ok(Self {
            output_name: created.stream,
            input_name: created.argument,
            descriptor,
            handler: None,
            catalog_generation: 1,
        })
    }

    /// The statement that creates the function.
    pub(crate) fn main_output_ddl(&self) -> Result<String, DbError> {
        let arguments = [&self.input_name, &self.descriptor.state_contract_sha256()?];
        Ok(process_stream_ddl(
            &self.output_name,
            MAIN_OUTPUT,
            &arguments,
        ))
    }

    /// The statement that defines one of the function's streams in the catalog. It binds only what
    /// the stored state and the output depend on, so that a new handler version can start with it.
    pub(crate) fn stream_ddl(&self, output: &OutputStream) -> Result<String, DbError> {
        if output.name == self.output_name {
            return self.main_output_ddl();
        }
        let arguments = [&self.output_name, &output.contract_sha256()?];
        Ok(process_stream_ddl(&output.name, SIDE_OUTPUT, &arguments))
    }

    /// The statement that defines the main output, then one for each other output.
    pub(crate) fn catalog_statements(&self) -> Result<Vec<String>, DbError> {
        let outputs = self.output_streams();
        outputs.map(|output| self.stream_ddl(&output)).collect()
    }
}

impl LaminarDB {
    /// The registered function that a user's `statement` creates, or `None` for a statement that
    /// creates anything else, or nothing because its name is taken.
    pub(crate) fn process_function_created_by(
        &self,
        statement: &StreamingStatement,
    ) -> Result<Option<ProcessFunctionRegistration>, DbError> {
        let Some(created) = ProcessStreamStatement::of(statement)? else {
            return Ok(None);
        };
        let ProcessStreamStatement {
            stream,
            argument,
            contract_sha256,
            ..
        } = &created;
        if created.function != MAIN_OUTPUT {
            return Err(DbError::InvalidOperation(format!(
                "'{stream}' cannot be created alone: creating process function '{argument}' \
                 creates all its outputs"
            )));
        }
        if self.leaves_catalog_unchanged(statement)? {
            return Ok(None);
        }
        let manager = self.connector_manager.lock();
        let function = manager
            .registered_process_function(stream)
            .filter(|function| function.handler.is_some())
            .ok_or_else(|| {
                DbError::InvalidOperation(format!(
                    "no process function with the output '{stream}' is registered: register it, \
                     then create it"
                ))
            })?;
        if *argument != function.input_name {
            return Err(DbError::InvalidOperation(format!(
                "process function '{stream}' is registered to read '{}', not '{argument}'",
                function.input_name
            )));
        }
        let registered = function.descriptor.state_contract_sha256()?;
        if contract_sha256
            .as_ref()
            .is_some_and(|named| *named != registered)
        {
            return Err(DbError::InvalidOperation(format!(
                "process function '{stream}' is registered with another contract than the \
                 statement names; write {MAIN_OUTPUT}('{argument}')"
            )));
        }
        Ok(Some(function.clone()))
    }
}
