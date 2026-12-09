// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Trusted ownership identity for persisted private state.
//!
//! [`StateOwner`] is the tenant-qualified owner of every persisted record.
//! [`StateOwner::from_trusted_parts`] is the only constructor, and it takes
//! already-normalized parts. The request-to-owner projection stays in the
//! transport layer, so a consumer of this crate cannot mint an owner from
//! request-controlled input.

use std::sync::Arc;

/// Maximum UTF-8 bytes accepted in one owner component.
const MAX_COMPONENT_BYTES: usize = 1_024;

/// Immutable tenant-qualified owner of persisted private state.
///
/// Tenant, issuer, and subject together form the ownership identity. Scoping
/// of stored objects is per tenant; issuer and subject are kept for audit.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct StateOwner {
    /// Stable tenant namespace.
    tenant_id: Arc<str>,
    /// Stable identity-provider or trust-domain identifier.
    issuer: Arc<str>,
    /// Stable principal identifier within the issuer.
    subject: Arc<str>,
}

impl StateOwner {
    /// Construct an owner from trusted, normalized identity parts.
    ///
    /// # Errors
    ///
    /// Returns [`StateOwnerError`] when a component is empty, longer than
    /// 1024 bytes, or contains a control character.
    pub fn from_trusted_parts(
        tenant_id: impl Into<Arc<str>>,
        issuer: impl Into<Arc<str>>,
        subject: impl Into<Arc<str>>,
    ) -> Result<Self, StateOwnerError> {
        let owner = Self {
            tenant_id: tenant_id.into(),
            issuer: issuer.into(),
            subject: subject.into(),
        };
        validate_component(OwnerComponent::Tenant, &owner.tenant_id)?;
        validate_component(OwnerComponent::Issuer, &owner.issuer)?;
        validate_component(OwnerComponent::Subject, &owner.subject)?;
        Ok(owner)
    }

    /// Stable tenant namespace.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Stable identity-provider or trust-domain identifier.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// Stable subject identifier within [`Self::issuer`].
    #[must_use]
    pub fn subject(&self) -> &str {
        &self.subject
    }
}

/// One component of a [`StateOwner`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnerComponent {
    /// The tenant namespace.
    Tenant,
    /// The identity issuer.
    Issuer,
    /// The subject within the issuer.
    Subject,
}

impl OwnerComponent {
    /// Stable lowercase name of the component.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tenant => "tenant",
            Self::Issuer => "issuer",
            Self::Subject => "subject",
        }
    }
}

/// An owner component failed validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid state owner {}", .component.as_str())]
pub struct StateOwnerError {
    /// The component that failed validation.
    pub component: OwnerComponent,
}

/// Validate one bounded, nonempty owner component.
///
/// The transport layer calls this while parsing trusted headers, before it has
/// all three parts for [`StateOwner::from_trusted_parts`].
///
/// # Errors
///
/// Returns [`StateOwnerError`] when the value is empty, longer than 1024
/// bytes, or contains a control character.
pub fn validate_component(component: OwnerComponent, value: &str) -> Result<(), StateOwnerError> {
    if value.is_empty() || value.len() > MAX_COMPONENT_BYTES || value.chars().any(char::is_control)
    {
        return Err(StateOwnerError { component });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::owner::{OwnerComponent, StateOwner, StateOwnerError, validate_component};

    #[test]
    fn accepts_bounded_printable_components() {
        let owner = StateOwner::from_trusted_parts("tenant", "issuer", "subject").unwrap();
        assert_eq!(owner.tenant_id(), "tenant");
        assert_eq!(owner.issuer(), "issuer");
        assert_eq!(owner.subject(), "subject");
        let longest = "a".repeat(1_024);
        StateOwner::from_trusted_parts(longest.as_str(), "i", "s").unwrap();
    }

    #[test]
    fn rejects_empty_oversized_and_control_components() {
        let cases = [
            ("", "i", "s", OwnerComponent::Tenant),
            ("t", "", "s", OwnerComponent::Issuer),
            ("t", "i", "", OwnerComponent::Subject),
            ("t\n", "i", "s", OwnerComponent::Tenant),
            ("t", "i\u{0}", "s", OwnerComponent::Issuer),
        ];
        for (tenant, issuer, subject, component) in cases {
            assert_eq!(
                StateOwner::from_trusted_parts(tenant, issuer, subject),
                Err(StateOwnerError { component })
            );
        }
        let oversized = "a".repeat(1_025);
        assert_eq!(
            validate_component(OwnerComponent::Subject, &oversized),
            Err(StateOwnerError {
                component: OwnerComponent::Subject
            })
        );
        assert_eq!(
            StateOwnerError {
                component: OwnerComponent::Issuer
            }
            .to_string(),
            "invalid state owner issuer"
        );
    }
}
