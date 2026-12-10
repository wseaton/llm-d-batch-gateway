//! Resolution of the request owner from a trusted header set by the
//! component in front of the gateway, behind the shared token that
//! component sends.

use std::fmt;

use crate::{
    api::response::invalid_request,
    error::{ErrorResponse, ErrorType, HttpError},
    owner::{OwnerComponent, StateOwner, StateOwnerError, validate_component},
};

/// Issuer recorded on owners resolved from the trusted tenant header.
pub const TRUSTED_HEADER_ISSUER: &str = "trusted-header";

/// Default name of the header carrying the proxy token.
pub const DEFAULT_PROXY_TOKEN_HEADER: &str = "X-Gateway-Token";

/// How the owner of a request is resolved: the tenant comes from the last
/// value of one trusted header; when the header is absent the request is
/// rejected with 401, or served as a configured default tenant. The subject
/// is the tenant. Without a default tenant, every request must also carry
/// the proxy token.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Tenancy {
    /// Lowercase name of the trusted tenant header.
    header: String,
    /// Owner of requests without the header, if any.
    default_owner: Option<StateOwner>,
    /// The token every request must carry; `None` with a default tenant.
    proxy_token: Option<ProxyToken>,
}

/// The shared token the component in front of the gateway sends in a header,
/// proving a request passed through it.
#[derive(Clone, Eq, PartialEq)]
pub struct ProxyToken {
    /// Lowercase name of the header carrying the token.
    header: String,
    /// The token.
    value: Vec<u8>,
}

impl fmt::Debug for ProxyToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyToken")
            .field("header", &self.header)
            .field("value", &"<redacted>")
            .finish()
    }
}

impl ProxyToken {
    /// The token `value`, expected in `header`.
    ///
    /// # Errors
    ///
    /// Returns [`TenancyError::HeaderName`] for a header name that is not an
    /// RFC 9110 token, or [`TenancyError::EmptyProxyToken`] for an empty
    /// value.
    pub fn new(header: &str, value: &str) -> Result<Self, TenancyError> {
        if !is_token(header) {
            return Err(TenancyError::HeaderName(header.to_owned()));
        }
        if value.is_empty() {
            return Err(TenancyError::EmptyProxyToken);
        }
        Ok(Self {
            header: header.to_ascii_lowercase(),
            value: value.as_bytes().to_vec(),
        })
    }

    /// Lowercase name of the header carrying the token.
    #[must_use]
    pub fn header(&self) -> &str {
        &self.header
    }

    /// Whether `headers` carry the token as the last value of the header,
    /// compared in constant time.
    fn accepts(&self, headers: &[(&str, &[u8])]) -> bool {
        last_value(headers, &self.header).is_some_and(|got| {
            got.len() == self.value.len() && openssl::memcmp::eq(got, &self.value)
        })
    }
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
    /// A header name is empty or not an RFC 9110 token.
    #[error("invalid header name `{0}`")]
    HeaderName(String),
    /// The default tenant is empty, too long or has a control character.
    #[error("invalid default tenant")]
    DefaultTenant(#[source] StateOwnerError),
    /// The proxy token is empty.
    #[error("the proxy token is empty")]
    EmptyProxyToken,
    /// No proxy token is configured and there is no default tenant.
    #[error("a proxy token is required unless a default tenant is set")]
    ProxyTokenRequired,
    /// The tenant and proxy token headers are the same header.
    #[error("the tenant header and the proxy token header must differ")]
    SameHeader,
}

impl Tenancy {
    /// Read the tenant from `header`; serve requests without it as
    /// `default_tenant`, or reject them when `None`. Without a default
    /// tenant every request must carry `proxy_token`; with one the token is
    /// not checked. A default tenant is logged once as a warning, since
    /// every request that lacks the header is then served as that tenant.
    ///
    /// # Errors
    ///
    /// Returns [`TenancyError`] for an invalid header name or default
    /// tenant, a missing proxy token without a default tenant, or a proxy
    /// token header equal to the tenant header.
    pub fn new(
        header: &str,
        default_tenant: Option<&str>,
        proxy_token: Option<ProxyToken>,
    ) -> Result<Self, TenancyError> {
        if !is_token(header) {
            return Err(TenancyError::HeaderName(header.to_owned()));
        }
        let header = header.to_ascii_lowercase();
        if proxy_token
            .as_ref()
            .is_some_and(|token| token.header == header)
        {
            return Err(TenancyError::SameHeader);
        }
        let default_owner = default_tenant
            .map(owner_for)
            .transpose()
            .map_err(TenancyError::DefaultTenant)?;
        let proxy_token = match (&default_owner, proxy_token) {
            (None, None) => return Err(TenancyError::ProxyTokenRequired),
            (None, Some(token)) => Some(token),
            (Some(owner), token) => {
                tracing::warn!(
                    header = %header,
                    default_tenant = owner.tenant_id(),
                    "requests without the trusted tenant header are served as the default tenant, and the proxy token is not checked"
                );
                if token.is_some() {
                    tracing::warn!(
                        "the configured proxy token is ignored because a default tenant is set"
                    );
                }
                None
            }
        };
        Ok(Self {
            header,
            default_owner,
            proxy_token,
        })
    }

    /// Lowercase name of the trusted tenant header.
    #[must_use]
    pub fn header(&self) -> &str {
        &self.header
    }

    /// Lowercase name of the header carrying the proxy token, when the token
    /// is checked.
    #[must_use]
    pub fn proxy_token_header(&self) -> Option<&str> {
        self.proxy_token.as_ref().map(ProxyToken::header)
    }

    /// Resolve the owner from the request headers, given as `(name, value)`
    /// pairs.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::resolve_with_source`].
    pub fn resolve(&self, headers: &[(&str, &[u8])]) -> Result<StateOwner, HttpError> {
        self.resolve_with_source(headers)
            .map(|(owner, _source)| owner)
    }

    /// [`Self::resolve`], also reporting whether the owner came from the
    /// header or is the default tenant. The proxy token is checked first.
    /// Of a repeated header the last value counts, since a proxy may append
    /// its value after one the client sent; an empty last value counts as
    /// absent.
    ///
    /// # Errors
    ///
    /// Returns a 401 envelope when the proxy token is checked and missing or
    /// wrong, when the tenant header is absent and no default tenant is
    /// configured, or when its value is not a valid tenant.
    pub fn resolve_with_source(
        &self,
        headers: &[(&str, &[u8])],
    ) -> Result<(StateOwner, OwnerSource), HttpError> {
        if let Some(token) = &self.proxy_token
            && !token.accepts(headers)
        {
            return Err(proxy_token_rejected());
        }
        let Some(value) = last_value(headers, &self.header) else {
            return self
                .default_owner
                .clone()
                .map(|owner| (owner, OwnerSource::DefaultTenant))
                .ok_or_else(|| unauthorized(format!("Missing tenant header '{}'.", self.header)));
        };
        std::str::from_utf8(value)
            .ok()
            .and_then(|tenant| owner_for(tenant).ok())
            .map(|owner| (owner, OwnerSource::TrustedHeader))
            .ok_or_else(|| unauthorized(format!("Invalid tenant header '{}'.", self.header)))
    }
}

/// The last value of header `name` in `headers`; `None` when the header is
/// absent or its last value is empty.
fn last_value<'a>(headers: &[(&str, &'a [u8])], name: &str) -> Option<&'a [u8]> {
    headers
        .iter()
        .rev()
        .find(|(header, _value)| header.eq_ignore_ascii_case(name))
        .map(|(_header, value)| *value)
        .filter(|value| !value.is_empty())
}

/// The owner of a tenant: subject equal to the tenant, issued by the trusted
/// header.
fn owner_for(tenant: &str) -> Result<StateOwner, StateOwnerError> {
    validate_component(OwnerComponent::Tenant, tenant)?;
    StateOwner::from_trusted_parts(tenant, TRUSTED_HEADER_ISSUER, tenant)
}

/// A 401 envelope for a missing or invalid tenant.
fn unauthorized(message: String) -> HttpError {
    invalid_request(401, message, None)
}

/// The 401 envelope for a missing or wrong proxy token.
fn proxy_token_rejected() -> HttpError {
    HttpError {
        status: 401,
        body: ErrorResponse::new(
            "Missing or mismatched proxy token",
            ErrorType::AuthenticationError,
            None,
            None,
        ),
    }
}

/// Whether `name` is a non-empty RFC 9110 token.
fn is_token(name: &str) -> bool {
    !name.is_empty() && name.chars().all(is_token_char)
}

/// Whether `c` is an RFC 9110 `tchar`.
fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c)
}

#[cfg(test)]
mod tests {
    use crate::{
        api::owner::{OwnerSource, ProxyToken, TRUSTED_HEADER_ISSUER, Tenancy, TenancyError},
        error::ErrorType,
        test_logs::Logs,
    };

    fn token() -> ProxyToken {
        ProxyToken::new("X-Gateway-Token", "s3cret").unwrap()
    }

    fn strict() -> Tenancy {
        Tenancy::new("x-tenant", None, Some(token())).unwrap()
    }

    const TOKEN: (&str, &[u8]) = ("x-gateway-token", b"s3cret");

    #[test]
    fn a_default_tenant_warns_once_at_construction() {
        let (logs, _guard) = Logs::capture();
        let tenancy = Tenancy::new("X-Tenant", Some("anonymous"), None).unwrap();
        let warnings = logs.lines_with("default tenant");
        assert_eq!(warnings.len(), 1, "{}", logs.text());
        assert!(warnings[0].contains("WARN"), "{warnings:?}");
        assert!(warnings[0].contains("anonymous"), "{warnings:?}");
        assert!(warnings[0].contains("x-tenant"), "{warnings:?}");
        tenancy.resolve(&[]).unwrap();
        tenancy.resolve(&[]).unwrap();
        assert_eq!(logs.lines_with("default tenant").len(), 1);

        let (logs, _guard) = Logs::capture();
        strict();
        assert!(logs.text().is_empty(), "{}", logs.text());
    }

    #[test]
    fn resolution_reports_where_the_owner_came_from() {
        let tenancy = Tenancy::new("x-tenant", Some("anonymous"), None).unwrap();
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
        let strict = strict();
        assert_eq!(
            strict
                .resolve_with_source(&[TOKEN, ("x-tenant", b"bob")])
                .unwrap()
                .1,
            OwnerSource::TrustedHeader
        );
        assert_eq!(
            strict.resolve_with_source(&[TOKEN]).unwrap_err().status,
            401
        );
    }

    #[test]
    fn the_header_names_the_tenant() {
        let tenancy = Tenancy::new("X-MaaS-Username", None, Some(token())).unwrap();
        assert_eq!(tenancy.header(), "x-maas-username");
        assert_eq!(tenancy.proxy_token_header(), Some("x-gateway-token"));
        let owner = tenancy
            .resolve(&[("accept", b"*/*"), TOKEN, ("X-MAAS-USERNAME", b"alice")])
            .unwrap();
        assert_eq!(owner.tenant_id(), "alice");
        assert_eq!(owner.subject(), "alice");
        assert_eq!(owner.issuer(), TRUSTED_HEADER_ISSUER);
    }

    #[test]
    fn a_missing_header_is_401_without_a_default() {
        let tenancy = strict();
        for headers in [
            &[TOKEN][..],
            &[TOKEN, ("x-tenant", &b""[..])][..],
            &[TOKEN, ("x-other", &b"alice"[..])][..],
            &[TOKEN, ("x-tenant", &b"alice"[..]), ("x-tenant", &b""[..])][..],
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
        let tenancy = Tenancy::new("x-tenant", Some("anonymous"), None).unwrap();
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
    fn the_last_value_of_a_repeated_header_wins() {
        let tenancy = strict();
        let owner = tenancy
            .resolve(&[TOKEN, ("x-tenant", b"client"), ("X-Tenant", b"proxy")])
            .unwrap();
        assert_eq!(owner.tenant_id(), "proxy");
        let owner = tenancy
            .resolve(&[
                ("x-gateway-token", b"forged"),
                ("x-tenant", b"alice"),
                TOKEN,
            ])
            .unwrap();
        assert_eq!(owner.tenant_id(), "alice");
    }

    #[test]
    fn invalid_values_are_rejected() {
        let tenancy = Tenancy::new("x-tenant", Some("anonymous"), None).unwrap();
        let long = vec![b'a'; 1_025];
        for headers in [
            vec![("x-tenant", &b"a\x01b"[..])],
            vec![("x-tenant", &b"\xff"[..])],
            vec![("x-tenant", long.as_slice())],
            vec![("x-tenant", &b"a"[..]), ("x-tenant", &b"\xff"[..])],
        ] {
            let error = tenancy.resolve(&headers).unwrap_err();
            assert_eq!(error.status, 401);
            assert_eq!(
                error.body.error.message,
                "Invalid tenant header 'x-tenant'."
            );
        }
    }

    #[test]
    fn the_proxy_token_is_checked_before_the_tenant() {
        let tenancy = strict();
        for headers in [
            vec![("x-tenant", &b"alice"[..])],
            vec![("x-gateway-token", &b""[..]), ("x-tenant", &b"alice"[..])],
            vec![
                ("x-gateway-token", &b"s3cre"[..]),
                ("x-tenant", &b"alice"[..]),
            ],
            vec![
                ("x-gateway-token", &b"s3cret!"[..]),
                ("x-tenant", &b"alice"[..]),
            ],
            vec![
                ("x-gateway-token", &b"S3CRET"[..]),
                ("x-tenant", &b"alice"[..]),
            ],
            vec![TOKEN, ("x-gateway-token", &b"other"[..])],
            vec![TOKEN, ("x-gateway-token", &b""[..])],
            vec![],
        ] {
            let error = tenancy.resolve(&headers).unwrap_err();
            assert_eq!(error.status, 401, "{headers:?}");
            assert_eq!(
                error.body.error.message, "Missing or mismatched proxy token",
                "{headers:?}"
            );
            assert_eq!(
                error.body.error.error_type,
                ErrorType::AuthenticationError,
                "{headers:?}"
            );
            assert!(error.body.error.code.is_none(), "{headers:?}");
            assert!(error.body.error.param.is_none(), "{headers:?}");
        }
        assert_eq!(
            tenancy
                .resolve(&[("X-Gateway-Token", b"s3cret"), ("x-tenant", b"alice")])
                .unwrap()
                .tenant_id(),
            "alice"
        );
    }

    #[test]
    fn a_default_tenant_turns_the_token_check_off() {
        let (logs, _guard) = Logs::capture();
        let tenancy = Tenancy::new("x-tenant", Some("anonymous"), Some(token())).unwrap();
        assert_eq!(
            logs.lines_with("proxy token is ignored").len(),
            1,
            "{}",
            logs.text()
        );
        assert_eq!(tenancy.proxy_token_header(), None);
        assert_eq!(
            tenancy
                .resolve(&[("x-tenant", b"bob")])
                .unwrap()
                .tenant_id(),
            "bob"
        );
    }

    #[test]
    fn the_token_is_not_printed() {
        let debug = format!("{:?}", strict());
        assert!(!debug.contains("s3cret"), "{debug}");
        assert!(debug.contains("x-gateway-token"), "{debug}");
    }

    #[test]
    fn settings_are_validated() {
        for header in ["", "x tenant", "x:tenant", "t\u{e9}nant"] {
            assert_eq!(
                Tenancy::new(header, None, Some(token())),
                Err(TenancyError::HeaderName(header.to_owned()))
            );
            assert_eq!(
                ProxyToken::new(header, "t"),
                Err(TenancyError::HeaderName(header.to_owned()))
            );
        }
        assert!(matches!(
            Tenancy::new("x-tenant", Some(""), None),
            Err(TenancyError::DefaultTenant(_))
        ));
        assert!(matches!(
            Tenancy::new("x-tenant", Some("a\nb"), None),
            Err(TenancyError::DefaultTenant(_))
        ));
        assert_eq!(
            Tenancy::new("x-tenant", None, None),
            Err(TenancyError::ProxyTokenRequired)
        );
        assert_eq!(
            ProxyToken::new("x-gateway-token", ""),
            Err(TenancyError::EmptyProxyToken)
        );
        assert_eq!(
            Tenancy::new(
                "X-Gateway-Token",
                None,
                Some(ProxyToken::new("x-gateway-token", "t").unwrap())
            ),
            Err(TenancyError::SameHeader)
        );
    }
}
