//! Process functions and the streams that the catalog holds for them.
//!
//! A registered function runs once the catalog holds its streams. Until then it is only known.

use std::collections::BTreeSet;
use std::time::Duration;

use laminar_core::catalog::CatalogManifestEntry;

use super::ConnectorManager;
use crate::exchange_plan::{EventTime, EventTimeOrigin};
use crate::process_function::{OutputStream, ProcessFunctionRegistration};

/// What enters the streams of a registered function in the catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FunctionStart {
    /// The creation of its input.
    Input,
    /// The statement that creates the function, which the catalog then keeps.
    Statement,
}

#[derive(Clone)]
pub(super) struct RegisteredFunction {
    registration: ProcessFunctionRegistration,
    start: FunctionStart,
}

/// A stream that the catalog holds for a process function.
pub(super) struct ProcessStream {
    main_output: String,
    /// The bound of the watermark of the function's input, `None` when that has none.
    max_out_of_orderness: Option<Duration>,
    /// Which creation of the stream the catalog holds.
    catalog_generation: u64,
}

impl ConnectorManager {
    pub(crate) fn register_process_function(
        &mut self,
        registration: ProcessFunctionRegistration,
        start: FunctionStart,
    ) {
        let name = registration.output_name.clone();
        let function = RegisteredFunction {
            registration,
            start,
        };
        self.process_functions.insert(name, function);
    }

    /// Forget the function whose main output is `main_output`.
    pub(crate) fn unregister_process_function(&mut self, main_output: &str) {
        self.process_functions.remove(main_output);
    }

    /// Register the functions of `live`, whose definitions this database compiles.
    pub(crate) fn copy_process_functions(&mut self, live: &Self) {
        self.process_functions.clone_from(&live.process_functions);
    }

    /// Let the creation of its input start each function of `main_outputs`, and a statement each
    /// other one.
    pub(crate) fn start_with_input(&mut self, main_outputs: &BTreeSet<String>) {
        for (name, function) in &mut self.process_functions {
            function.start = if main_outputs.contains(name) {
                FunctionStart::Input
            } else {
                FunctionStart::Statement
            };
        }
    }

    /// Every registered function, in the order of their main outputs.
    pub(crate) fn registered_process_functions(
        &self,
    ) -> impl Iterator<Item = &ProcessFunctionRegistration> {
        let functions = self.process_functions.values();
        functions.map(|function| &function.registration)
    }

    /// The registered function whose main output is `main_output`, whether it runs or not.
    pub(crate) fn registered_process_function(
        &self,
        main_output: &str,
    ) -> Option<&ProcessFunctionRegistration> {
        let function = self.process_functions.get(main_output)?;
        Some(&function.registration)
    }

    /// The functions that this topology runs, in the order of their main outputs.
    pub(crate) fn running_process_functions(
        &self,
    ) -> impl Iterator<Item = &ProcessFunctionRegistration> {
        let functions = self.registered_process_functions();
        functions.filter(|function| self.runs_process_function(&function.output_name))
    }

    /// The registered functions that `start` starts, whether they run or not.
    pub(crate) fn process_functions_started_by(
        &self,
        start: FunctionStart,
    ) -> impl Iterator<Item = &ProcessFunctionRegistration> {
        let functions = self.process_functions.values();
        functions
            .filter(move |function| function.start == start)
            .map(|function| &function.registration)
    }

    /// The registered functions that wait for their `start`: the catalog holds no stream of them.
    pub(crate) fn waiting_process_functions(
        &self,
        start: FunctionStart,
    ) -> impl Iterator<Item = &ProcessFunctionRegistration> {
        let functions = self.process_functions_started_by(start);
        functions.filter(|function| !self.runs_process_function(&function.output_name))
    }

    /// The main outputs of the functions that run, each before those of the functions that it reads.
    pub(crate) fn process_functions_from_last_reader(&self) -> Vec<String> {
        let mut functions = self
            .running_process_functions()
            .map(|function| {
                let mut functions_below = 0;
                let mut input = &function.input_name;
                while let Some(below) = self
                    .process_function_of(input)
                    .and_then(|main_output| self.registered_process_function(main_output))
                {
                    functions_below += 1;
                    input = &below.input_name;
                }
                (functions_below, function.output_name.clone())
            })
            .collect::<Vec<_>>();
        functions.sort_unstable();
        functions.into_iter().rev().map(|(_, name)| name).collect()
    }

    /// The registered functions among `main_outputs` that read the object `input`, any output of
    /// it if it is a function, or an output of a function found so. Each stands after the one that
    /// it reads.
    pub(crate) fn process_functions_over(
        &self,
        input: &str,
        main_outputs: &BTreeSet<String>,
    ) -> Vec<&ProcessFunctionRegistration> {
        let streams_of = |function: &ProcessFunctionRegistration| {
            let outputs = function.output_streams();
            outputs.map(|output| output.name).collect::<Vec<_>>()
        };
        let mut inputs = self
            .registered_process_function(input)
            .map_or_else(|| vec![input.to_owned()], streams_of);
        let mut functions = Vec::new();
        while let Some(input) = inputs.pop() {
            let named = main_outputs.iter();
            let named = named.filter_map(|name| self.registered_process_function(name));
            for function in named.filter(|function| function.input_name == input) {
                inputs.extend(streams_of(function));
                functions.push(function);
            }
        }
        functions
    }

    pub(crate) fn runs_process_function(&self, main_output: &str) -> bool {
        self.process_function_of(main_output) == Some(main_output)
    }

    /// The process function whose main output is the stream `name`. A function that does not run
    /// publishes nothing, and another object can have that name.
    pub(crate) fn process_function_publishing(
        &self,
        name: &str,
    ) -> Option<&ProcessFunctionRegistration> {
        self.runs_process_function(name)
            .then(|| self.registered_process_function(name))
            .flatten()
    }

    /// Enter a stream of the function `main_output`, whose input has a watermark that trails its
    /// rows by at most `max_out_of_orderness`.
    pub(crate) fn register_process_stream(
        &mut self,
        stream: &str,
        main_output: &str,
        max_out_of_orderness: Option<Duration>,
    ) {
        let process_stream = ProcessStream {
            main_output: main_output.into(),
            max_out_of_orderness,
            catalog_generation: 1,
        };
        self.process_streams.insert(stream.into(), process_stream);
    }

    /// The streams of process functions that the catalog holds.
    pub(crate) fn process_stream_names(&self) -> impl Iterator<Item = &String> {
        self.process_streams.keys()
    }

    /// The main output of the process function that publishes `stream`.
    pub(crate) fn process_function_of(&self, stream: &str) -> Option<&str> {
        let process_stream = self.process_streams.get(stream)?;
        Some(&process_stream.main_output)
    }

    /// The streams that the catalog holds of the function whose main output is `main_output`.
    pub(crate) fn published_process_streams(&self, main_output: &str) -> Vec<String> {
        let published = self.process_streams.iter();
        published
            .filter(|(_, stream)| stream.main_output == main_output)
            .map(|(stream, _)| stream.clone())
            .collect()
    }

    /// The output of a process function that the catalog holds as `stream`.
    pub(crate) fn process_output(&self, stream: &str) -> Option<OutputStream> {
        let main_output = self.process_function_of(stream)?;
        let mut outputs = self
            .registered_process_function(main_output)?
            .output_streams();
        outputs.find(|output| output.name == stream)
    }

    /// The event time that an output of a process function carries. Dead letters carry none.
    pub(crate) fn process_event_time(&self, stream: &str) -> Option<EventTime> {
        Some(EventTime {
            column: self.process_output(stream)?.event_time_column?,
            max_out_of_orderness: self.process_streams.get(stream)?.max_out_of_orderness,
            origin: EventTimeOrigin::ProcessFunction,
        })
    }

    /// What a stream of a process function reads: the function's input, for the main output, or the
    /// main output, for each other one.
    pub(crate) fn process_stream_input(&self, stream: &str) -> Option<String> {
        let main_output = self.process_function_of(stream)?;
        if stream != main_output {
            return Some(main_output.to_owned());
        }
        self.process_function_input(stream).map(str::to_owned)
    }

    pub(super) fn process_stream_generation(&self, stream: &str) -> Option<u64> {
        let process_stream = self.process_streams.get(stream)?;
        Some(process_stream.catalog_generation)
    }

    pub(super) fn set_process_stream_generation(&mut self, entry: &CatalogManifestEntry) {
        let name = &entry.canonical_name;
        if let Some(stream) = self.process_streams.get_mut(name) {
            stream.catalog_generation = entry.catalog_generation;
        }
        if let Some(function) = self.process_functions.get_mut(name) {
            function.registration.catalog_generation = entry.catalog_generation;
        }
    }

    /// The input of the process function that publishes `stream`.
    pub(crate) fn process_function_input(&self, stream: &str) -> Option<&str> {
        let main_output = self.process_function_of(stream)?;
        Some(&self.registered_process_function(main_output)?.input_name)
    }
}
