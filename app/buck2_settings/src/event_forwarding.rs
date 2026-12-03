/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is dual-licensed under either the MIT license found in the
 * LICENSE-MIT file in the root directory of this source tree or the Apache
 * License, Version 2.0 found in the LICENSE-APACHE file in the root directory
 * of this source tree. You may select, at your option, one of the
 * above-listed licenses.
 */

use buck2_settings_derive::buck_settings_section;

/// Whether the daemon starts a helper program for each command whose client metadata asks for it,
/// and which program.
#[buck_settings_section(name = "event_forwarding", version = 0, scope = daemon)]
pub struct EventForwarding {
    /// Whether the daemon starts the helper for each command whose client metadata has a
    /// non-blank value for one of the `trigger_client_metadata` keys, or for every command when
    /// `always` is set.
    // Enforcement control: nothing local may turn it on.
    #[setting(internal_default = false, oss_default = false, overridable_in())]
    enabled: Option<bool>,
    /// The helper program: an absolute path, or a path relative to the project root. A bare name
    /// that names no file in the project root is looked up on the daemon's `PATH`.
    // Enforcement control: nothing local may point it at another program.
    #[setting(overridable_in())]
    helper: Option<String>,
    /// The client metadata keys that start the helper: the daemon starts it for a command whose
    /// client metadata has a non-blank value for one of them. Empty, no command starts it.
    // Enforcement control: nothing local may widen which commands start the helper.
    #[setting(internal_default = Vec::new(), oss_default = Vec::new(), overridable_in())]
    trigger_client_metadata: Option<Vec<String>>,
    /// Whether the daemon starts the helper for every command, whatever its client metadata.
    // Enforcement control: nothing local may widen which commands start the helper.
    #[setting(internal_default = false, oss_default = false, overridable_in())]
    always: Option<bool>,
}

impl EventForwarding {
    /// Whether the daemon starts the helper for a command whose client metadata is
    /// `client_metadata`, as key and value pairs in the order the client sends them: event
    /// forwarding is on, a helper is named, and `always` is set or the command has a non-blank
    /// value for one of the trigger keys. For a key with several entries, the last one counts.
    pub fn starts_helper(&self, client_metadata: &[(&str, &str)]) -> bool {
        self.enabled()
            && self.helper().is_some_and(|helper| !helper.is_empty())
            && (self.always()
                || self.trigger_client_metadata().iter().any(|trigger| {
                    client_metadata
                        .iter()
                        .rfind(|(key, _)| key == trigger)
                        .is_some_and(|(_, value)| !value.trim().is_empty())
                }))
    }
}
