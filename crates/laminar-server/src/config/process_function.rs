//! `[[process_function]]` sections.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

/// `[[process_function]]` binds a source or a stream to a Python process manifest.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessFunctionConfig {
    /// The source or, on a single node, the stream that the function reads.
    pub source: String,
    pub output: String,
    /// One `CREATE SOURCE` statement for `source`, when nothing else in the configuration defines it.
    pub source_sql: Option<String>,
    pub manifest: PathBuf,
    /// Makes the server run the worker itself.
    pub handler_file: Option<PathBuf>,
    /// The Python that runs `handler_file`; `python` when it is not set.
    pub python: Option<PathBuf>,
    #[serde(default)]
    pub python_paths: Vec<PathBuf>,
    /// Socket of a worker that something else runs, such as a sidecar: `unix:/path/to/socket`.
    pub endpoint: Option<String>,
    #[serde(default = "default_process_max_in_flight")]
    pub max_in_flight: usize,
    #[serde(default = "default_process_timeout", with = "humantime_serde")]
    pub timeout: Duration,
}

/// Who runs the worker of a process function.
#[cfg_attr(not(feature = "process-remote"), allow(dead_code))]
pub enum ProcessWorkerConfig<'a> {
    /// The server starts it, and restarts it when it is lost.
    Local {
        handler_file: &'a Path,
        python: &'a Path,
        python_paths: &'a [PathBuf],
    },
    /// Something else runs it behind this Unix socket.
    External { endpoint: &'a str },
}

impl ProcessFunctionConfig {
    /// # Errors
    /// Rejects settings that do not name exactly one worker.
    pub fn worker(&self) -> Result<ProcessWorkerConfig<'_>, &'static str> {
        match (&self.handler_file, &self.endpoint) {
            (Some(handler_file), None) => Ok(ProcessWorkerConfig::Local {
                handler_file,
                python: self.python.as_deref().unwrap_or("python".as_ref()),
                python_paths: &self.python_paths,
            }),
            (None, Some(_)) if self.python.is_some() || !self.python_paths.is_empty() => {
                Err("python and python_paths need handler_file")
            }
            // Any local user could take over a port.
            (None, Some(endpoint))
                if !endpoint.starts_with("unix:/") || endpoint.starts_with("unix://") =>
            {
                Err("endpoint must be unix: and the absolute path of a socket")
            }
            (None, Some(endpoint)) => Ok(ProcessWorkerConfig::External { endpoint }),
            _ => Err("set either handler_file or endpoint"),
        }
    }
}

fn default_process_max_in_flight() -> usize {
    2
}

fn default_process_timeout() -> Duration {
    Duration::from_secs(15)
}
