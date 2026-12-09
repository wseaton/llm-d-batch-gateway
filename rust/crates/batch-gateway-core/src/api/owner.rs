//! Resolution of the request owner from a trusted header set by the
//! component in front of the gateway.

use crate::{
    api::response::invalid_request,
    error::HttpError,
    owner::{OwnerComponent, StateOwner, StateOwnerError, validate_component},
};

/// Issuer recorded on owners resolved from the trusted tenant header.
pub const TRUSTED_HEADER_ISSUER: &str = "trusted-header";

/// How the owner of a request is resolved: the tenant comes from one trusted
/// header; when the header is absent the request is rejected with 401, or
/// served as a configured default tenant. The subject is the tenant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Tenancy {
    /// Lowercase name of the trusted tenant header.
    header: String,
    /// Owner of requests without the header, if any.
    default_owner: Option<StateOwner>,
}

/// Where a resolved owner came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnerSource {
    /// The trusted tenant header.
    TrustedHeader,
    /// The configured default tenant, because the header was absent.
    DefaultTenant,
}

/// Invalid tenancy settings.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TenancyError {
    /// The header name is empty or not an RFC 9110 token.
    #[error("invalid tenant header name `{0}`")]
    HeaderName(String),
    /// The default tenant is empty, too long or has a control character.
    #[error("invalid default tenant")]
    DefaultTenant(#[source] StateOwnerError),
}

impl Tenancy {
    /// Read the tenant from `header`; serve requests without it as
    /// `default_tenant`, or reject them when `None`. A default tenant is
    /// logged once as a warning, since every request that lacks the header
    /// is then served as that tenant.
    ///
    /// # Errors
    ///
    /// Returns [`TenancyError`] for an invalid header name or default tenant.
    pub fn new(header: &str, default_tenant: Option<&str>) -> Result<Self, TenancyError> {
        if header.is_empty() || !header.chars().all(is_token_char) {
            return Err(TenancyError::HeaderName(header.to_owned()));
        }
        let default_owner = default_tenant
            .map(owner_for)
            .transpose()
            .map_err(TenancyError::DefaultTenant)?;
        if let Some(owner) = &default_owner {
            tracing::warn!(
                header = %header.to_ascii_lowercase(),
                default_tenant = owner.tenant_id(),
                "requests without the trusted tenant header are served as the default tenant"
            );
        }
        Ok(Self {
            header: header.to_ascii_lowercase(),
            default_owner,
        })
    }

    /// Lowercase name of the trusted tenant header.
    #[must_use]
    pub fn header(&self) -> &str {
        &self.header
    }

    /// Resolve the owner from the request headers, given as `(name, value)`
    /// pairs. An empty header value counts as absent.
    ///
    /// # Errors
    ///
    /// Returns a 401 envelope when the header is absent and no default tenant
    /// is configured, when it is repeated, or when its value is not a valid
    /// tenant.
    pub fn resolve(&self, headers: &[(&str, &[u8])]) -> Result<StateOwner, HttpError> {
        self.resolve_with_source(headers)
            .map(|(owner, _source)| owner)
    }

    /// [`Self::resolve`], also reporting whether the owner came from the
    /// header or is the default tenant.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::resolve`].
    pub fn resolve_with_source(
        &self,
        headers: &[(&str, &[u8])],
    ) -> Result<(StateOwner, OwnerSource), HttpError> {
        let mut values = headers
            .iter()
            .filter(|(name, _value)| name.eq_ignore_ascii_case(&self.header))
            .map(|(_name, value)| *value)
            .filter(|value| !value.is_empty());
        let Some(value) = values.next() else {
            return self
                .default_owner
                .clone()
                .map(|owner| (owner, OwnerSource::DefaultTenant))
                .ok_or_else(|| unauthorized(format!("Missing tenant header '{}'.", self.header)));
        };
        if values.next().is_some() {
            return Err(unauthorized(format!(
                "The tenant header '{}' must appear once.",
                self.header
            )));
        }
        std::str::from_utf8(value)
            .ok()
            .and_then(|tenant| owner_for(tenant).ok())
            .map(|owner| (owner, OwnerSource::TrustedHeader))
            .ok_or_else(|| unauthorized(format!("Invalid tenant header '{}'.", self.header)))
    }
}

/// The owner of a tenant: subject equal to the tenant, issued by the trusted
/// header.
fn owner_for(tenant: &str) -> Result<StateOwner, StateOwnerError> {
    validate_component(OwnerComponent::Tenant, tenant)?;
    StateOwner::from_trusted_parts(tenant, TRUSTED_HEADER_ISSUER, tenant)
}

/// A 401 envelope.
fn unauthorized(message: String) -> HttpError {
    invalid_request(401, message, None)
}

/// Whether `c` is an RFC 9110 `tchar`.
fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c)
}

#[cfg(test)]
mod tests {
    use crate::{
        api::owner::{OwnerSource, TRUSTED_HEADER_ISSUER, Tenancy, TenancyError},
        error::ErrorType,
        test_logs::Logs,
    };

    #[test]
    fn a_default_tenant_warns_once_at_construction() {
        let (logs, _guard) = Logs::capture();
        let tenancy = Tenancy::new("X-Tenant", Some("anonymous")).unwrap();
        let warnings = logs.lines_with("default tenant");
        assert_eq!(warnings.len(), 1, "{}", logs.text());
        assert!(warnings[0].contains("WARN"), "{warnings:?}");
        assert!(warnings[0].contains("anonymous"), "{warnings:?}");
        assert!(warnings[0].contains("x-tenant"), "{warnings:?}");
        tenancy.resolve(&[]).unwrap();
        tenancy.resolve(&[]).unwrap();
        assert_eq!(logs.lines_with("default tenant").len(), 1);

        let (logs, _guard) = Logs::capture();
        Tenancy::new("x-tenant", None).unwrap();
        assert!(logs.text().is_empty(), "{}", logs.text());
    }

    #[test]
    fn resolution_reports_where_the_owner_came_from() {
        let tenancy = Tenancy::new("x-tenant", Some("anonymous")).unwrap();
        let (owner, source) = tenancy.resolve_with_source(&[]).unwrap();
        assert_eq!(
            (owner.tenant_id(), source),
            ("anonymous", OwnerSource::DefaultTenant)
        );
        let (owner, source) = tenancy.resolve_with_source(&[("x-tenant", b"")]).unwrap();
        assert_eq!(
            (owner.tenant_id(), source),
            ("anonymous", OwnerSource::DefaultTenant)
        );
        let (owner, source) = tenancy
            .resolve_with_source(&[("X-Tenant", b"bob")])
            .unwrap();
        assert_eq!(
            (owner.tenant_id(), source),
            ("bob", OwnerSource::TrustedHeader)
        );
        let strict = Tenancy::new("x-tenant", None).unwrap();
        assert_eq!(
            strict
                .resolve_with_source(&[("x-tenant", b"bob")])
                .unwrap()
                .1,
            OwnerSource::TrustedHeader
        );
        assert_eq!(strict.resolve_with_source(&[]).unwrap_err().status, 401);
    }

    #[test]
    fn the_header_names_the_tenant() {
        let tenancy = Tenancy::new("X-MaaS-Username", None).unwrap();
        assert_eq!(tenancy.header(), "x-maas-username");
        let owner = tenancy
            .resolve(&[("accept", b"*/*"), ("X-MAAS-USERNAME", b"alice")])
            .unwrap();
        assert_eq!(owner.tenant_id(), "alice");
        assert_eq!(owner.subject(), "alice");
        assert_eq!(owner.issuer(), TRUSTED_HEADER_ISSUER);
    }

    #[test]
    fn a_missing_header_is_401_without_a_default() {
        let tenancy = Tenancy::new("x-tenant", None).unwrap();
        for headers in [
            &[][..],
            &[("x-tenant", &b""[..])][..],
            &[("x-other", &b"alice"[..])][..],
        ] {
            let error = tenancy.resolve(headers).unwrap_err();
            assert_eq!(error.status, 401);
            assert_eq!(error.body.error.error_type, ErrorType::InvalidRequestError);
            assert_eq!(
                error.body.error.message,
                "Missing tenant header 'x-tenant'."
            );
            assert!(error.body.error.param.is_none());
        }
    }

    #[test]
    fn a_missing_header_uses_the_default_tenant() {
        let tenancy = Tenancy::new("x-tenant", Some("anonymous")).unwrap();
        assert_eq!(tenancy.resolve(&[]).unwrap().tenant_id(), "anonymous");
        assert_eq!(
            tenancy
                .resolve(&[("x-tenant", b"bob")])
                .unwrap()
                .tenant_id(),
            "bob"
        );
    }

    #[test]
    fn invalid_or_repeated_values_are_rejected() {
        let tenancy = Tenancy::new("x-tenant", Some("anonymous")).unwrap();
        let long = vec![b'a'; 1_025];
        for headers in [
            vec![("x-tenant", &b"a\x01b"[..])],
            vec![("x-tenant", &b"\xff"[..])],
            vec![("x-tenant", long.as_slice())],
            vec![("x-tenant", &b"a"[..]), ("x-tenant", &b"b"[..])],
        ] {
            assert_eq!(tenancy.resolve(&headers).unwrap_err().status, 401);
        }
    }

    #[test]
    fn settings_are_validated() {
        for header in ["", "x tenant", "x:tenant", "t\u{e9}nant"] {
            assert_eq!(
                Tenancy::new(header, None),
                Err(TenancyError::HeaderName(header.to_owned()))
            );
        }
        assert!(matches!(
            Tenancy::new("x-tenant", Some("")),
            Err(TenancyError::DefaultTenant(_))
        ));
        assert!(matches!(
            Tenancy::new("x-tenant", Some("a\nb")),
            Err(TenancyError::DefaultTenant(_))
        ));
    }
}
