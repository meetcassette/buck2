/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The events a BES stream is sent, as the in-daemon sink chose them. The forwarded stream
//! holds every event of the command, most of which a BES server has no use for.

/// Whether a command's events are published at all. An editor runs `buck2 lsp` for hours and
/// `buck2 starlark` lint and typecheck on every save, and each would be an invocation of its own
/// on the server; so are the debugger's `starlark debug-attach` sessions. None of them builds.
pub fn publishes_command(command: &buck2_data::CommandStart) -> bool {
    use buck2_data::command_start::Data;

    !matches!(
        command.data,
        Some(Data::Lsp(..) | Data::Starlark(..) | Data::StarlarkDebugAttach(..))
    )
}

/// The command's start, when `data` is the event that starts it.
pub fn command_start(data: &buck2_data::buck_event::Data) -> Option<&buck2_data::CommandStart> {
    match data {
        buck2_data::buck_event::Data::SpanStart(buck2_data::SpanStartEvent {
            data: Some(buck2_data::span_start_event::Data::Command(command)),
        }) => Some(command),
        _ => None,
    }
}

pub fn should_send_event_data(
    data: &buck2_data::buck_event::Data,
    upload_successful_action_events: bool,
    preserve_bazel_logs: bool,
) -> bool {
    use buck2_data::buck_event::Data;

    match data {
        Data::SpanStart(s) => {
            use buck2_data::span_start_event::Data;

            match &s.data {
                Some(Data::Command(..)) => true,
                // Buck2->BuildBuddy OSS integration needs this to capture
                // metadata sourced from buckconfigs.
                Some(Data::CommandCritical(..)) => true,
                // Buck2->BuildBuddy target mapping uses analysis start to
                // synthesize target configured events.
                Some(Data::Analysis(..)) => true,
                Some(
                    Data::ActionExecution(..)
                    | Data::AnalysisStage(..)
                    | Data::CacheUpload(..)
                    | Data::DepFileUpload(..)
                    | Data::ExecutorStage(..)
                    | Data::Load(..)
                    | Data::Materialization(..)
                    | Data::RemoteRequest(..)
                    | Data::ReUpload(..)
                    | Data::TestDiscovery(..)
                    | Data::TestRun(..),
                ) if preserve_bazel_logs => true,
                None => false,
                _ => false,
            }
        }
        Data::SpanEnd(s) => {
            use buck2_data::span_end_event::Data;

            match &s.data {
                Some(Data::Command(..)) => true,
                Some(Data::ActionExecution(a)) => {
                    if preserve_bazel_logs {
                        return true;
                    }
                    should_send_action_execution(a, upload_successful_action_events)
                }
                // The command profile draws these.
                Some(
                    Data::AnalysisStage(..)
                    | Data::ExecutorStage(..)
                    | Data::RemoteRequest(..)
                    | Data::ReUpload(..),
                ) if preserve_bazel_logs => true,
                Some(Data::Analysis(..)) => preserve_bazel_logs || !false,
                Some(Data::Load(..)) => true,
                Some(Data::CacheUpload(..)) => true,
                Some(Data::DepFileUpload(..)) => true,
                Some(Data::Materialization(..)) => true,
                Some(Data::TestDiscovery(..)) => true,
                Some(Data::TestRun(..)) => true,
                None => false,
                _ => false,
            }
        }
        Data::Instant(i) => {
            use buck2_data::instant_event::Data;

            match i.data {
                Some(Data::BuildGraphInfo(..)) => true,
                // Required by BuildBuddy Buck2 mapping for target/test
                // details and invocation metadata.
                Some(Data::TestDiscovery(..)) => true,
                Some(Data::TestResult(..)) => true,
                // The Bazel converter holds a test run's TestResult and TestSummary until the
                // run's per-test results arrive, and sends whatever is held at this one.
                Some(Data::EndOfTestResults(..)) => true,
                Some(Data::TargetPatterns(..)) => true,
                Some(Data::TargetCfg(..)) => true,
                Some(Data::CommandOptions(..)) => true,
                Some(Data::VersionControlRevision(..)) => true,
                Some(Data::BuckconfigInputValues(..)) => true,
                // Required for BuildBuddy build log rendering.
                Some(Data::ConsoleMessage(..)) => true,
                Some(Data::ConsoleWarning(..)) => true,
                Some(Data::StreamingOutput(..)) => true,
                Some(Data::ActionError(..)) => true,
                Some(Data::DiceStateSnapshot(..)) if preserve_bazel_logs => true,
                Some(Data::RageResult(..)) => true,
                Some(Data::ReSession(..)) => true,
                Some(Data::StructuredError(..)) => true,
                Some(Data::PersistEventLogSubprocess(..)) => true,
                Some(Data::CleanStaleResult(..)) => true,
                Some(Data::ConfigurationCreated(..)) => true,
                Some(Data::DetailedAggregatedMetrics(..)) => true,
                Some(Data::ResourceControlEvent(..)) => true,
                Some(Data::ActionDigestTrace(..)) => true,
                None => false,
                _ => false,
            }
        }
        Data::Record(r) => {
            use buck2_data::record_event::Data;

            match r.data {
                Some(Data::InvocationRecord(..)) => true,
                Some(Data::BuildGraphStats(..)) => true,
                None => false,
            }
        }
    }
}
fn should_send_action_execution(
    action: &buck2_data::ActionExecutionEnd,
    upload_successful_action_events: bool,
) -> bool {
    use buck2_data::ActionExecutionKind;

    if action.failed {
        return true;
    }

    if !upload_successful_action_events {
        return false;
    }

    match ActionExecutionKind::try_from(action.execution_kind) {
        // Those kinds are not used in downstreams.
        Ok(ActionExecutionKind::Simple) => false,
        Ok(ActionExecutionKind::Deferred) => false,
        Ok(ActionExecutionKind::NotSet) => false,
        _ => !matches!((action_has_cache_hit(action), false), (true, true)),
    }
}
fn action_has_cache_hit(action: &buck2_data::ActionExecutionEnd) -> bool {
    for details in action.commands.iter().filter_map(|e| e.details.as_ref()) {
        if get_is_cache_hit(details) {
            return true;
        }
    }
    false
}
fn get_is_cache_hit(details: &buck2_data::CommandExecutionDetails) -> bool {
    use buck2_data::command_execution_kind::Command::RemoteCommand;

    details
        .command_kind
        .as_ref()
        .and_then(|v| {
            v.command.as_ref().map(|v| match v {
                RemoteCommand(remote) => remote.cache_hit,
                _ => false,
            })
        })
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span_start(data: buck2_data::span_start_event::Data) -> buck2_data::buck_event::Data {
        buck2_data::buck_event::Data::SpanStart(buck2_data::SpanStartEvent { data: Some(data) })
    }

    fn span_end(data: buck2_data::span_end_event::Data) -> buck2_data::buck_event::Data {
        buck2_data::buck_event::Data::SpanEnd(buck2_data::SpanEndEvent {
            data: Some(data),
            ..Default::default()
        })
    }

    #[test]
    fn editor_commands_are_not_published() {
        use buck2_data::command_start::Data;

        let start = |data: Data| buck2_data::CommandStart {
            data: Some(data),
            ..Default::default()
        };
        assert!(!publishes_command(&start(Data::Lsp(Default::default()))));
        assert!(!publishes_command(&start(Data::Starlark(
            Default::default()
        ))));
        assert!(!publishes_command(&start(Data::StarlarkDebugAttach(
            Default::default()
        ))));
        assert!(publishes_command(&start(Data::Build(Default::default()))));
        assert!(publishes_command(&start(Data::Test(Default::default()))));
        assert!(publishes_command(&buck2_data::CommandStart::default()));

        let event = span_start(buck2_data::span_start_event::Data::Command(start(
            Data::Lsp(Default::default()),
        )));
        assert!(command_start(&event).is_some_and(|command| !publishes_command(command)));
        assert!(
            command_start(&span_start(buck2_data::span_start_event::Data::Load(
                Default::default()
            )))
            .is_none()
        );
    }

    #[test]
    fn profile_spans_are_sent_only_for_bazel_logs() {
        use buck2_data::span_end_event::Data as End;
        use buck2_data::span_start_event::Data as Start;

        let spans = [
            span_start(Start::RemoteRequest(Default::default())),
            span_end(End::RemoteRequest(Default::default())),
            span_start(Start::ReUpload(Default::default())),
            span_end(End::ReUpload(Default::default())),
            span_start(Start::Materialization(Default::default())),
            span_start(Start::TestDiscovery(Default::default())),
            span_start(Start::TestRun(Default::default())),
            span_end(End::ExecutorStage(Default::default())),
            span_end(End::AnalysisStage(Default::default())),
        ];
        for span in &spans {
            assert!(should_send_event_data(span, true, true), "{span:?}");
            assert!(!should_send_event_data(span, true, false), "{span:?}");
        }
    }
}
