//! The verified files and the command line of a worker process.

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::process::Command;

use super::LocalPythonWorkerConfig;
use crate::error::DbError;
use crate::process_function::descriptor::MAX_MANIFEST_BYTES;
use crate::process_function::{ProcessFunctionDescriptor, ProcessRuntime};

const MAX_PYTHON_PATHS: usize = 15;

pub(super) struct VerifiedLaunch {
    python: PathBuf,
    manifest: PathBuf,
    handler_file: PathBuf,
    /// The handler's directory, then the configured roots.
    import_roots: Vec<PathBuf>,
    pub(super) descriptor: ProcessFunctionDescriptor,
    pub(super) max_in_flight: usize,
    pub(super) timeout: Duration,
}

/// Read a canonical manifest file, which may end with one line break.
///
/// # Errors
/// Rejects an unreadable, oversized or invalid manifest, and one that is not canonical.
pub fn read_manifest(path: &Path) -> Result<ProcessFunctionDescriptor, DbError> {
    let mut bytes = Vec::new();
    let limit = u64::try_from(MAX_MANIFEST_BYTES)
        .map_err(|error| DbError::Config(format!("process manifest size limit: {error}")))?;
    File::open(path)
        .and_then(|file| file.take(limit + 3).read_to_end(&mut bytes))
        .map_err(|error| DbError::Config(format!("read process manifest: {error}")))?;
    let canonical = bytes
        .strip_suffix(b"\r\n")
        .or_else(|| bytes.strip_suffix(b"\n"))
        .unwrap_or(&bytes);
    let descriptor = ProcessFunctionDescriptor::from_manifest_json(canonical)?;
    if descriptor.to_manifest_json()? != canonical {
        return Err(DbError::InvalidOperation(
            "Python worker manifest is not canonical".into(),
        ));
    }
    Ok(descriptor)
}

impl VerifiedLaunch {
    pub(super) fn verify(config: LocalPythonWorkerConfig) -> Result<Self, DbError> {
        if config.python_paths.len() > MAX_PYTHON_PATHS {
            return Err(DbError::InvalidOperation(format!(
                "a local Python worker takes at most {MAX_PYTHON_PATHS} import roots"
            )));
        }
        let manifest = resolve(&config.manifest, "process manifest")?;
        let handler_file = resolve(&config.handler_file, "process handler")?;
        if handler_file.extension().and_then(|ext| ext.to_str()) != Some("py") {
            return Err(DbError::InvalidOperation(
                "local Python handler must be a .py file".into(),
            ));
        }
        let descriptor = read_manifest(&manifest)?;
        if !matches!(descriptor.runtime, ProcessRuntime::RemotePython { .. }) {
            return Err(DbError::Unsupported(
                "local Python worker requires a Python process descriptor".into(),
            ));
        }
        if handler_sha256(&handler_file)? != descriptor.implementation_digest {
            return Err(DbError::InvalidOperation(
                "Python handler file digest differs from its manifest".into(),
            ));
        }
        let handler_directory = handler_file
            .parent()
            .ok_or_else(|| DbError::InvalidOperation("Python handler has no parent".into()))?;
        let mut import_roots = vec![handler_directory.to_path_buf()];
        for root in &config.python_paths {
            import_roots.push(resolve(root, "Python import root")?);
        }
        Ok(Self {
            python: config.python,
            manifest,
            handler_file,
            import_roots,
            descriptor,
            max_in_flight: config.max_in_flight,
            timeout: config.timeout,
        })
    }

    pub(super) fn command(&self) -> Result<Command, DbError> {
        let mut command = Command::new(&self.python);
        let paths = std::env::join_paths(&self.import_roots)
            .map_err(|error| DbError::Config(format!("Python import path: {error}")))?;
        command
            .args(["-s", "-P", "-m", "laminardb_process.worker"])
            .env("PYTHONPATH", paths)
            .current_dir(&self.import_roots[0])
            .arg("--manifest")
            .arg(&self.manifest)
            .arg("--handler-file")
            .arg(&self.handler_file)
            .args(["--bind", "127.0.0.1:0", "--max-in-flight"])
            .arg(self.max_in_flight.to_string())
            .arg("--exit-on-stdin-close")
            .env_remove("PYTHONHOME")
            .env("OMP_NUM_THREADS", "1")
            .env("OPENBLAS_NUM_THREADS", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        Ok(command)
    }
}

fn resolve(path: &Path, what: &str) -> Result<PathBuf, DbError> {
    path.canonicalize()
        .map_err(|error| DbError::Config(format!("resolve {what} '{}': {error}", path.display())))
}

fn handler_sha256(path: &Path) -> Result<String, DbError> {
    let handler = std::fs::read(path)
        .map_err(|error| DbError::Config(format!("read Python handler: {error}")))?;
    Ok(format!("{:x}", Sha256::digest(handler)))
}
