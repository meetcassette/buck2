/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

//! The link to where a command's results are published, which the console prints as the command
//! starts and as it ends.
//!
//! The daemon hands a command's events to the project's event forwarding helper, which publishes
//! them to a Build Event Service, but the daemon discards the helper's output, so the client
//! prints the link: `[bes] results_url` from the project's buckconfig, which the helper reads
//! too, joined with the command's trace ID, the invocation ID the helper publishes under. The
//! client reads the buckconfig without the command's `-c` and `--config-file`, which the helper
//! applies, so a `results_url` given only there is not printed.

use buck2_common::legacy_configs::key::BuckconfigKeyRef;
use buck2_wrapper_common::invocation_id::TraceId;

use crate::client_ctx::ClientCommandContext;

/// The link to this command's results, when the project's event forwarding starts the helper for
/// it and its buckconfig sets `[bes] results_url`.
pub(crate) fn results_link(ctx: &ClientCommandContext) -> Option<String> {
    let client_metadata: Vec<_> = ctx
        .client_metadata
        .iter()
        .map(|metadata| (metadata.key.as_str(), metadata.value.as_str()))
        .collect();
    if !ctx
        .buck_settings()
        .ok()?
        .daemon
        .event_forwarding
        .starts_helper(&client_metadata)
    {
        return None;
    }
    let results_url = ctx
        .immediate_config
        .root_config()
        .ok()?
        .get(BuckconfigKeyRef {
            section: "bes",
            property: "results_url",
        })?;
    join(results_url, &ctx.trace_id)
}

/// `results_url` with the trace ID in place of `%s`, or appended after a `/` or `=`, or after a
/// `/` it adds. `None` for a blank `results_url`. `buck2-bes-forwarder` joins its summary's
/// link the same way.
pub fn join(results_url: &str, trace_id: &TraceId) -> Option<String> {
    let results_url = results_url.trim();
    if results_url.is_empty() {
        None
    } else if results_url.contains("%s") {
        Some(results_url.replace("%s", &trace_id.to_string()))
    } else if results_url.ends_with('/') || results_url.ends_with('=') {
        Some(format!("{results_url}{trace_id}"))
    } else {
        Some(format!("{results_url}/{trace_id}"))
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    #[test]
    fn the_trace_id_joins_the_results_url() {
        let trace_id = TraceId::from_str("00000000-0000-4000-8000-000000000123").unwrap();
        let id = "00000000-0000-4000-8000-000000000123";
        for (results_url, link) in [
            (
                "http://reapi:8081/invocations/",
                format!("http://reapi:8081/invocations/{id}"),
            ),
            (
                "http://reapi:8081/invocations",
                format!("http://reapi:8081/invocations/{id}"),
            ),
            (
                "https://example/?invocation=",
                format!("https://example/?invocation={id}"),
            ),
            (
                "https://example/i/%s/summary",
                format!("https://example/i/{id}/summary"),
            ),
            (" https://example/i/ ", format!("https://example/i/{id}")),
        ] {
            assert_eq!(join(results_url, &trace_id), Some(link), "{results_url}");
        }
        assert_eq!(join("  ", &trace_id), None);
    }
}
