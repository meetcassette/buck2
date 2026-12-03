/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! `buck2-bes-forwarder`: an event forwarding helper that publishes a command's events to a
//! Bazel Build Event Service.
//!
//! The daemon starts it for each command whose client metadata names one of the
//! `event_forwarding.trigger_client_metadata` keys, and writes it the command's event log on
//! standard input (see `buck2_event_forwarding`). It reads the header, offers each event the
//! in-daemon sink would have sent to the BES client, and once the input closes waits for the
//! server to acknowledge the stream, then exits. The daemon kills a helper 300 seconds after
//! the input closes, so the wait is bounded below that.
//!
//! The settings are the project's `[bes]` buckconfig, read with buck2's own loader in the
//! project root the daemon starts the helper in, with the command's `-c` and `--config-file`
//! from the header's command line applied; see `buck2_bes::config`. These variables, from the
//! daemon's environment, win over the buckconfig when set:
//!
//! - `BUCK2_BES_BACKEND`: the server, as `grpc://host:port` or `grpcs://host:port`.
//! - `BUCK2_BES_HEADERS`: request headers, one `NAME=VALUE` per line, with `$VAR` and `${VAR}`
//!   expanded from the environment.
//! - `BUCK2_BES_TLS_CA_CERTS`: a PEM file of the certificates a `grpcs://` server's chain must
//!   lead to, relative to the project root.
//! - `BUCK2_BES_EVENT_FORMAT`: `bazel` or `buck`.
//!
//! and these only say where the helper writes:
//!
//! - `BUCK2_BES_FORWARDER_LOG_DIR`: where the helper writes one summary (`<trace id>.json`) and
//!   one log (`<trace id>.log`) per command, by default `buck-out/v2/log/bes-forwarder`. The
//!   daemon discards the helper's standard error, so the log holds what it would have said, and
//!   what its BES client logs, such as why a connection failed. The summary lists each stream
//!   the drain did not see acknowledged, with the error that ended it.
//! - `BUCK2_BES_FORWARDER_LOG`: which of the BES client's messages the log keeps, as a
//!   `tracing` filter, by default `info`.
//! - `BUCK2_BES_FORWARDER_TEE`: when set, the helper also saves its input there as
//!   `<trace id>.pb.zst`, a log `buck2 log` commands read.
//!
//! A Bazel-format stream's files, such as the command profile and test logs, are written to the remote execution CAS that `[buck2_re_client] cas_address` (or `address`) names, over TLS with its `tls_ca_certs` and `tls_client_cert`, as the remote execution client reaches it; or to `[bes] bazel_artifact_upload_backend` when that is set.
//! They carry the stream's headers: under `[bes] connection = re_client`, with no `[bes] header`, those are the remote execution client's `http_headers`.
//! `[bes] bazel_artifact_upload = false` keeps them in the stream.
//!
//! A client metadata entry whose key starts with `bes_meta_` becomes build metadata on the
//! stream, under the rest of the key in upper case: `--client-metadata bes_meta_role=CI` sends
//! `ROLE=CI`, the key BuildBuddy reads. Client metadata keys are snake_case, and BuildBuddy's
//! build metadata keys are upper case.
//!
//! The events of `buck2 lsp`, `buck2 starlark` and `buck2 starlark debug-attach` are not
//! published: an editor runs them for hours or on every save, and none of them builds.

use std::fs;
use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use buck2_bes::bes_client::BesClient;
use buck2_bes::bes_client::BesEventFormat;
use buck2_bes::bes_client::Message;
use buck2_bes::config::EnvOverrides;
use buck2_bes::config::Resolved;
use buck2_bes::config::config_args_from_argv;
use buck2_bes::config::load_root_config;
use buck2_bes::config::project_root;
use buck2_bes::config::resolve;
use buck2_bes::drain::DrainReport;
use buck2_bes::drain::DrainScope;
use buck2_bes::drain::StreamDrainOutcome;
use buck2_bes::filter::command_start;
use buck2_bes::filter::publishes_command;
use buck2_bes::filter::should_send_event_data;
use buck2_cli_proto::command_progress::Progress;
use buck2_wrapper_common::invocation_id::TraceId;
use prost::Message as _;

/// Below the 300 seconds after which the daemon kills a helper whose input closed.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(240);

const CATEGORY: &str = "buck2_events";

/// The most events held while the command's start has not said whether it is published. The
/// start is among a command's first events; past this many, the command is published.
const MAX_HELD_EVENTS: usize = 10_000;

/// Whether the command's events go to the stream, which its start decides.
enum Publish {
    /// Not known yet: the events so far, offered once the command's start says to.
    Undecided(Vec<Message>),
    Yes,
    No,
}

impl Publish {
    fn offer(&mut self, client: &BesClient, message: Message) -> bool {
        match self {
            Publish::Undecided(held) => {
                held.push(message);
                if held.len() >= MAX_HELD_EVENTS {
                    let _ = self.decide(client, true);
                }
                true
            }
            Publish::Yes => {
                client.offer(message);
                true
            }
            Publish::No => false,
        }
    }

    /// Decides, once, and returns how many held events that drops.
    fn decide(&mut self, client: &BesClient, publish: bool) -> u64 {
        let Publish::Undecided(held) = std::mem::replace(self, Publish::No) else {
            return 0;
        };
        if !publish {
            return held.len() as u64;
        }
        for message in held {
            client.offer(message);
        }
        *self = Publish::Yes;
        0
    }
}

struct Paths {
    log_dir: PathBuf,
    tee_dir: Option<PathBuf>,
}

fn paths() -> Paths {
    Paths {
        log_dir: std::env::var_os("BUCK2_BES_FORWARDER_LOG_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("buck-out/v2/log/bes-forwarder")),
        tee_dir: std::env::var_os("BUCK2_BES_FORWARDER_TEE").map(PathBuf::from),
    }
}

/// Reads one length-delimited message, or `None` at the end of the input. A frame cut short,
/// as the daemon leaves it when it gives up on writing the result, also ends the input.
fn read_delimited(input: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    let mut len: u64 = 0;
    let mut shift = 0;
    loop {
        let mut byte = [0u8; 1];
        match input.read(&mut byte) {
            Ok(0) => return Ok(None),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) if shift == 0 => return Ok(None),
            Err(e) => return Err(e),
        }
        len |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "varint too long",
            ));
        }
    }
    let mut buf = vec![0u8; len as usize];
    match input.read_exact(&mut buf) {
        Ok(()) => Ok(Some(buf)),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
        Err(e) => Err(e),
    }
}

/// The helper's log, `<trace id>.log`: the lines it says and what its BES client logs through
/// `tracing`, as they happen. What is written before the header names the trace waits in memory
/// until the log is opened.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<LogState>>);

#[derive(Default)]
struct LogState {
    waiting: Vec<u8>,
    file: Option<fs::File>,
}

impl Log {
    fn append(&self, bytes: &[u8]) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match &mut state.file {
            Some(file) => drop(file.write_all(bytes)),
            None => state.waiting.extend_from_slice(bytes),
        }
    }

    /// Opens the log as `<trace id>.log` in `dir`, once, and writes what waited.
    fn open(&self, dir: &Path, trace_id: &str) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if state.file.is_some() || fs::create_dir_all(dir).is_err() {
            return;
        }
        let Ok(mut file) = fs::File::create(dir.join(format!("{}.log", sanitize(trace_id)))) else {
            return;
        };
        drop(file.write_all(&std::mem::take(&mut state.waiting)));
        state.file = Some(file);
    }

    /// Sends the BES client's `tracing` messages to the log. `filter` is a `tracing` filter;
    /// without one, the log keeps `info` and above.
    fn install(&self, filter: Option<&str>) {
        let filter = filter
            .and_then(|filter| tracing_subscriber::EnvFilter::try_new(filter).ok())
            .unwrap_or_else(|| tracing_subscriber::EnvFilter::new("info"));
        let log = self.clone();
        drop(
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_ansi(false)
                .with_writer(move || log.clone())
                .try_init(),
        );
    }
}

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.append(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct Summary {
    trace_id: String,
    command_line: Vec<String>,
    client_metadata: Vec<(String, String)>,
    config_args: Vec<String>,
    events: u64,
    events_offered: u64,
    result: Option<String>,
    bes: String,
    results_url: Option<String>,
    drain_complete: Option<bool>,
    unacked_events: Option<u64>,
    /// Each stream the drain did not see acknowledged: its invocation, how many events it
    /// still held, and for one that failed, why.
    unacked_streams: Vec<serde_json::Value>,
    elapsed_ms: u128,
    error: Option<String>,
    log: Log,
}

impl Summary {
    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "trace_id": self.trace_id,
            "command_line": self.command_line,
            "client_metadata": self.client_metadata.iter().map(|(k, v)| serde_json::json!({"key": k, "value": v})).collect::<Vec<_>>(),
            "config_args": self.config_args,
            "events": self.events,
            "events_offered": self.events_offered,
            "result": self.result,
            "bes": self.bes,
            "results_url": self.results_url,
            "drain_complete": self.drain_complete,
            "unacked_events": self.unacked_events,
            "unacked_streams": self.unacked_streams,
            "elapsed_ms": self.elapsed_ms,
            "error": self.error,
        })
    }

    /// Writes one line to the log; the daemon discards the helper's standard error.
    fn say(&mut self, line: String) {
        let mut line = line.replace('\n', " ");
        line.push('\n');
        self.log.append(line.as_bytes());
    }

    fn drained(&mut self, report: &DrainReport) {
        self.drain_complete = Some(report.is_complete());
        self.unacked_events = Some(report.unacked_events());
        for stream in &report.streams {
            let (outcome, events, error) = match &stream.outcome {
                StreamDrainOutcome::Acked => continue,
                StreamDrainOutcome::Pending { events } => ("pending", *events, None),
                StreamDrainOutcome::Failed { events, error } => ("failed", *events, Some(error)),
            };
            self.unacked_streams.push(serde_json::json!({
                "invocation_id": stream.invocation_id,
                "outcome": outcome,
                "events": events,
                "error": error,
            }));
            self.say(match error {
                Some(error) => format!(
                    "the stream of {} failed with {events} events unacknowledged: {error}",
                    stream.invocation_id
                ),
                None => format!(
                    "the stream of {} still had {events} events unacknowledged when the drain ended",
                    stream.invocation_id
                ),
            });
        }
    }
}

fn result_kind(result: &buck2_cli_proto::CommandResult) -> String {
    use buck2_cli_proto::command_result::Result as R;
    match &result.result {
        Some(R::Error(_)) => "error".to_owned(),
        Some(R::BuildResponse(r)) => format!("build_response errors={}", r.errors.len()),
        Some(R::TestResponse(r)) => format!(
            "test_response executor_exit_code={} build_errors={}",
            r.executor_exit_code,
            r.build_errors.len()
        ),
        Some(_) => "other".to_owned(),
        None => "empty".to_owned(),
    }
}

/// Which events the stream is offered, as the in-daemon sink chose them for its settings.
#[derive(Clone, Copy)]
struct EventFilter {
    upload_successful_action_events: bool,
    /// A Bazel-format stream also gets the spans its converter draws in the command profile.
    preserve_bazel_logs: bool,
}

/// Without a client, `summary.bes` holds the one line that says why.
fn client_for(
    summary: &mut Summary,
    header: &buck2_data::Invocation,
    rt: &tokio::runtime::Runtime,
) -> Option<(BesClient, EventFilter)> {
    let root = match project_root() {
        Ok(root) => root,
        Err(e) => {
            summary.bes = format!("BES off: the helper's working directory: {e}");
            return None;
        }
    };
    let working_dir = if header.working_dir.is_empty() {
        root.clone()
    } else {
        PathBuf::from(&header.working_dir)
    };
    let args = config_args_from_argv(&header.command_line_args, &working_dir);
    summary.config_args = args
        .overrides
        .iter()
        .map(|o| o.config_override.clone())
        .collect();
    for line in &args.not_honoured {
        summary.say(format!("not applied: {line}"));
    }
    let config = match rt.block_on(load_root_config(&root, &args.overrides)) {
        Ok(config) => config,
        Err(e) => {
            summary.bes = format!(
                "BES off: reading the buckconfig of {}: {e:#}",
                root.display()
            );
            return None;
        }
    };
    let resolved = match resolve(&config, &EnvOverrides::from_env(), |name| {
        std::env::var(name).ok()
    }) {
        Ok(resolved) => resolved,
        Err(e) => {
            summary.bes = format!("BES off: {e:#}");
            return None;
        }
    };
    let (mut bes, results_url) = match resolved {
        Resolved::On {
            config,
            results_url,
        } => (*config, results_url),
        Resolved::Off(reason) => {
            summary.bes = reason;
            return None;
        }
    };
    bes.build_metadata
        .extend(summary.client_metadata.iter().filter_map(|(k, v)| {
            k.strip_prefix("bes_meta_")
                .filter(|k| !k.is_empty())
                .map(|k| (k.to_ascii_uppercase(), v.clone()))
        }));
    summary.bes = bes.bes_backend.clone().unwrap_or_default();
    summary.results_url = results_url.and_then(|url| results_link(&url, &summary.trace_id));
    let filter = EventFilter {
        upload_successful_action_events: bes.upload_successful_action_events,
        preserve_bazel_logs: bes.event_format == BesEventFormat::Bazel,
    };
    // SAFETY: called once, before any thread of this process but the runtime's starts.
    let fb = unsafe { fbinit::perform_init() };
    match BesClient::new(fb, bes) {
        Ok(client) => Some((client, filter)),
        Err(e) => {
            summary.bes = format!("BES off: starting the client: {e:#}");
            None
        }
    }
}

fn run(summary: &mut Summary, paths: &Paths) -> Result<(), String> {
    let stdin = io::stdin().lock();
    let mut decoder = zstd::stream::read::Decoder::new(stdin).map_err(|e| e.to_string())?;

    let header = read_delimited(&mut decoder)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "the input ended before its header".to_owned())?;
    let header = buck2_data::Invocation::decode(header.as_slice()).map_err(|e| e.to_string())?;
    summary.trace_id = header.trace_id.clone().unwrap_or_default();
    summary.log.open(&paths.log_dir, &summary.trace_id);
    summary.command_line = header.command_line_args.clone();
    summary.client_metadata = header
        .client_metadata
        .iter()
        .map(|m| (m.key.clone(), m.value.clone()))
        .collect();

    // One zstd frame, as the daemon writes it: the header, then each message as it is read.
    let mut tee = paths.tee_dir.as_ref().and_then(|dir| {
        fs::create_dir_all(dir).ok()?;
        let path = dir.join(format!("{}.pb.zst", sanitize(&summary.trace_id)));
        let mut enc = zstd::stream::write::Encoder::new(fs::File::create(path).ok()?, 0).ok()?;
        enc.write_all(&header.encode_length_delimited_to_vec())
            .ok()?;
        Some(enc)
    });

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let client = client_for(summary, &header, &rt);
    if client.is_none() {
        let line = summary.bes.clone();
        summary.say(line);
    } else if let Some(url) = summary.results_url.clone() {
        summary.say(format!("streaming to {}; results at {url}", summary.bes));
    }

    let mut publish = Publish::Undecided(Vec::new());
    loop {
        let msg = match read_delimited(&mut decoder) {
            Ok(Some(m)) => m,
            Ok(None) => break,
            Err(e) => {
                summary.error = Some(format!("reading the input: {e}"));
                break;
            }
        };
        if let Some(enc) = &mut tee {
            let mut framed = Vec::new();
            prost::encoding::encode_varint(msg.len() as u64, &mut framed);
            framed.extend_from_slice(&msg);
            if enc.write_all(&framed).is_err() {
                tee = None;
            }
        }
        let progress = match buck2_cli_proto::CommandProgress::decode(msg.as_slice()) {
            Ok(p) => p,
            Err(e) => {
                summary.error = Some(format!("decoding a message: {e}"));
                continue;
            }
        };
        match progress.progress {
            Some(Progress::Event(event)) => {
                summary.events += 1;
                let Some(data) = event.data.as_ref() else {
                    continue;
                };
                let Some((client, filter)) = &client else {
                    continue;
                };
                if let Some(command) = command_start(data)
                    && matches!(publish, Publish::Undecided(_))
                {
                    let publishes = publishes_command(command);
                    if !publishes {
                        summary.say(
                            "not published: lsp and starlark commands are not builds".to_owned(),
                        );
                    }
                    summary.events_offered -= publish.decide(client, publishes);
                }
                if !should_send_event_data(
                    data,
                    filter.upload_successful_action_events,
                    filter.preserve_bazel_logs,
                ) {
                    continue;
                }
                let key = TraceId::from_str(&event.trace_id)
                    .map(|t| t.hash())
                    .unwrap_or_default();
                let message = Message {
                    category: CATEGORY.to_owned(),
                    message: event.encode_to_vec(),
                    message_key: Some(key),
                };
                if publish.offer(client, message) {
                    summary.events_offered += 1;
                }
            }
            Some(Progress::Result(result)) => summary.result = Some(result_kind(&result)),
            Some(Progress::PartialResult(_)) | None => {}
        }
    }

    if let Some(enc) = tee {
        enc.finish().ok();
    }

    if let Some((client, _)) = client {
        // A command whose start never came is published with what it sent.
        let _ = publish.decide(&client, true);
        match rt.block_on(client.drain(DrainScope::Shutdown, DRAIN_TIMEOUT)) {
            Ok(report) => summary.drained(&report),
            Err(e) => {
                summary.say(format!("draining: {e:#}"));
                summary.error = Some(format!("draining: {e:#}"));
            }
        }
    }
    Ok(())
}

/// `results_url` with the trace ID in place of `%s`, or appended after a `/` or `=`, or after a
/// `/` it adds: the link the client prints, from `buck2_client_ctx::results_link::join`.
fn results_link(results_url: &str, trace_id: &str) -> Option<String> {
    let results_url = results_url.trim();
    if results_url.is_empty() {
        None
    } else if results_url.contains("%s") {
        Some(results_url.replace("%s", trace_id))
    } else if results_url.ends_with('/') || results_url.ends_with('=') {
        Some(format!("{results_url}{trace_id}"))
    } else {
        Some(format!("{results_url}/{trace_id}"))
    }
}

fn sanitize(s: &str) -> String {
    let s: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if s.is_empty() {
        "unknown".to_owned()
    } else {
        s
    }
}

fn main() {
    let start = Instant::now();
    let mut summary = Summary::default();
    let paths = paths();
    summary
        .log
        .install(std::env::var("BUCK2_BES_FORWARDER_LOG").ok().as_deref());
    if let Err(e) = run(&mut summary, &paths) {
        summary.say(e.clone());
        summary.error = Some(e);
        io::copy(&mut io::stdin().lock(), &mut io::sink()).ok();
    }
    summary.elapsed_ms = start.elapsed().as_millis();
    write_summary(&paths.log_dir, &summary);
}

fn write_summary(dir: &Path, summary: &Summary) {
    // A helper whose input ended before its header names no trace, and logs as `unknown`.
    summary.log.open(dir, &summary.trace_id);
    if fs::create_dir_all(dir).is_err() {
        return;
    }
    drop(fs::write(
        dir.join(format!("{}.json", sanitize(&summary.trace_id))),
        serde_json::to_vec_pretty(&summary.to_json()).unwrap_or_default(),
    ));
}

#[cfg(test)]
mod tests {
    use buck2_bes::drain::StreamDrain;

    use super::*;

    #[test]
    fn the_summary_and_the_log_say_why_each_stream_was_not_acknowledged() {
        let dir = tempfile::tempdir().unwrap();
        let mut summary = Summary {
            trace_id: "trace".to_owned(),
            ..Summary::default()
        };
        summary.log.open(dir.path(), &summary.trace_id);
        let stream = |invocation_id: &str, outcome| StreamDrain {
            invocation_id: invocation_id.to_owned(),
            outcome,
        };
        summary.drained(&DrainReport {
            streams: vec![
                stream("acked", StreamDrainOutcome::Acked),
                stream("pending", StreamDrainOutcome::Pending { events: 2 }),
                stream(
                    "failed",
                    StreamDrainOutcome::Failed {
                        events: 3,
                        error: "status: Unavailable, message: \"tcp connect error\"".to_owned(),
                    },
                ),
            ],
        });

        assert_eq!(summary.drain_complete, Some(false));
        assert_eq!(summary.unacked_events, Some(5));
        assert_eq!(
            summary.to_json()["unacked_streams"],
            serde_json::json!([
                {"invocation_id": "pending", "outcome": "pending", "events": 2, "error": null},
                {
                    "invocation_id": "failed",
                    "outcome": "failed",
                    "events": 3,
                    "error": "status: Unavailable, message: \"tcp connect error\"",
                },
            ])
        );
        let log = fs::read_to_string(dir.path().join("trace.log")).unwrap();
        assert!(
            log.contains("the stream of failed failed with 3 events unacknowledged: status: Unavailable, message: \"tcp connect error\""),
            "{log}"
        );
    }

    #[test]
    fn what_is_logged_before_the_header_reaches_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut summary = Summary::default();
        summary.say("before".to_owned());
        summary.trace_id = "trace".to_owned();
        summary.log.open(dir.path(), &summary.trace_id);
        summary.say("after".to_owned());
        assert_eq!(
            fs::read_to_string(dir.path().join("trace.log")).unwrap(),
            "before\nafter\n"
        );
    }
}
