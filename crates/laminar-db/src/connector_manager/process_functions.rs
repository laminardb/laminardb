//! Process functions and the streams that the catalog holds for them.
//!
//! A registered function runs once the catalog holds its streams. Until then it is only known.

use std::time::Duration;

use super::ConnectorManager;
use crate::exchange_plan::{EventTime, EventTimeOrigin};
use crate::process_function::{OutputStream, ProcessFunctionRegistration};

/// A stream that the catalog holds for a process function.
pub(super) struct ProcessStream {
    main_output: String,
    /// The bound of the watermark of the function's input, `None` when that has none.
    max_out_of_orderness: Option<Duration>,
}

impl ConnectorManager {
    pub(crate) fn register_process_function(&mut self, registration: ProcessFunctionRegistration) {
        self.process_functions
            .insert(registration.output_name.clone(), registration);
    }

    /// Forget the function whose main output is `main_output`, which was dropped.
    pub(crate) fn unregister_process_function(&mut self, main_output: &str) {
        self.process_functions.remove(main_output);
    }

    /// Register the functions of `live`, whose definitions this database compiles.
    pub(crate) fn copy_process_functions(&mut self, live: &Self) {
        self.process_functions.clone_from(&live.process_functions);
    }

    /// Every registered function, in the order of their main outputs.
    pub(crate) fn registered_process_functions(
        &self,
    ) -> impl Iterator<Item = &ProcessFunctionRegistration> {
        self.process_functions.values()
    }

    /// The registered function whose main output is `main_output`, whether it runs or not.
    pub(crate) fn registered_process_function(
        &self,
        main_output: &str,
    ) -> Option<&ProcessFunctionRegistration> {
        self.process_functions.get(main_output)
    }

    /// The functions that this topology runs, in the order of their main outputs.
    pub(crate) fn running_process_functions(
        &self,
    ) -> impl Iterator<Item = &ProcessFunctionRegistration> {
        let functions = self.registered_process_functions();
        functions.filter(|function| self.runs_process_function(&function.output_name))
    }

    /// The registered functions that the catalog holds no stream of.
    pub(crate) fn waiting_process_functions(
        &self,
    ) -> impl Iterator<Item = &ProcessFunctionRegistration> {
        let functions = self.registered_process_functions();
        functions.filter(|function| !self.runs_process_function(&function.output_name))
    }

    fn runs_process_function(&self, main_output: &str) -> bool {
        self.process_function_of(main_output) == Some(main_output)
    }

    /// The process function whose main output is the stream `name`. A function that does not run
    /// publishes nothing, and another object can have that name.
    pub(crate) fn process_function_publishing(
        &self,
        name: &str,
    ) -> Option<&ProcessFunctionRegistration> {
        self.runs_process_function(name)
            .then(|| self.process_functions.get(name))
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
        let mut outputs = self.process_functions.get(main_output)?.output_streams();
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

    /// The input of the process function that publishes `stream`.
    pub(crate) fn process_function_input(&self, stream: &str) -> Option<&str> {
        let function = self
            .process_functions
            .get(self.process_function_of(stream)?)?;
        Some(&function.input_name)
    }
}
