//! The route table: method and path of each operation, and request-head
//! matching that tells an unknown path from a known path with the wrong
//! method.

use std::fmt;

/// Prefix shared by every operation path.
const API_PREFIX: &str = "/v1/";

/// An HTTP method used by an operation.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum HttpMethod {
    /// `GET`.
    Get,
    /// `POST`.
    Post,
    /// `DELETE`.
    Delete,
}

impl HttpMethod {
    /// The method token as sent on the wire.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Delete => "DELETE",
        }
    }

    /// Parse a method token. Matching is case-sensitive, as HTTP methods are.
    #[must_use]
    pub fn parse(method: &str) -> Option<Self> {
        match method {
            "GET" => Some(Self::Get),
            "POST" => Some(Self::Post),
            "DELETE" => Some(Self::Delete),
            _ => None,
        }
    }
}

impl fmt::Display for HttpMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The body an operation reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestBodyKind {
    /// No body is read.
    None,
    /// A JSON document.
    Json,
    /// A streamed `multipart/form-data` form.
    Multipart,
}

/// The API a request path belongs to.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ApiFamily {
    /// The Files API under `/v1/files`.
    Files,
    /// The Batch API under `/v1/batches`.
    Batches,
}

/// One of the nine Files and Batch operations.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Operation {
    /// `GET /v1/files`.
    ListFiles,
    /// `POST /v1/files`.
    CreateFile,
    /// `GET /v1/files/{file_id}`.
    RetrieveFile,
    /// `DELETE /v1/files/{file_id}`.
    DeleteFile,
    /// `GET /v1/files/{file_id}/content`.
    DownloadFile,
    /// `POST /v1/batches`.
    CreateBatch,
    /// `GET /v1/batches`.
    ListBatches,
    /// `GET /v1/batches/{batch_id}`.
    RetrieveBatch,
    /// `POST /v1/batches/{batch_id}/cancel`.
    CancelBatch,
}

/// The resource a request path names, independent of method.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Resource {
    /// `/v1/files`.
    Files,
    /// `/v1/files/{file_id}`.
    File,
    /// `/v1/files/{file_id}/content`.
    FileContent,
    /// `/v1/batches`.
    Batches,
    /// `/v1/batches/{batch_id}`.
    Batch,
    /// `/v1/batches/{batch_id}/cancel`.
    BatchCancel,
}

impl Operation {
    /// Every operation, in the order of the pinned specification.
    pub const ALL: [Self; 9] = [
        Self::ListFiles,
        Self::CreateFile,
        Self::RetrieveFile,
        Self::DeleteFile,
        Self::DownloadFile,
        Self::CreateBatch,
        Self::ListBatches,
        Self::RetrieveBatch,
        Self::CancelBatch,
    ];

    /// The operation ID of the pinned OpenAI specification.
    #[must_use]
    pub const fn operation_id(self) -> &'static str {
        match self {
            Self::ListFiles => "listFiles",
            Self::CreateFile => "createFile",
            Self::RetrieveFile => "retrieveFile",
            Self::DeleteFile => "deleteFile",
            Self::DownloadFile => "downloadFile",
            Self::CreateBatch => "createBatch",
            Self::ListBatches => "listBatches",
            Self::RetrieveBatch => "retrieveBatch",
            Self::CancelBatch => "cancelBatch",
        }
    }

    /// The HTTP method.
    #[must_use]
    pub const fn method(self) -> HttpMethod {
        match self {
            Self::ListFiles
            | Self::RetrieveFile
            | Self::DownloadFile
            | Self::ListBatches
            | Self::RetrieveBatch => HttpMethod::Get,
            Self::CreateFile | Self::CreateBatch | Self::CancelBatch => HttpMethod::Post,
            Self::DeleteFile => HttpMethod::Delete,
        }
    }

    /// The path template, such as `/v1/files/{file_id}`; also the route
    /// label of metrics and spans.
    #[must_use]
    pub const fn path_template(self) -> &'static str {
        self.resource().template()
    }

    /// The name of the path parameter, if the path has one.
    #[must_use]
    pub const fn path_parameter(self) -> Option<&'static str> {
        self.resource().parameter()
    }

    /// The body the operation reads.
    #[must_use]
    pub const fn request_body(self) -> RequestBodyKind {
        match self {
            Self::CreateFile => RequestBodyKind::Multipart,
            Self::CreateBatch => RequestBodyKind::Json,
            Self::ListFiles
            | Self::RetrieveFile
            | Self::DeleteFile
            | Self::DownloadFile
            | Self::ListBatches
            | Self::RetrieveBatch
            | Self::CancelBatch => RequestBodyKind::None,
        }
    }

    /// The resource the operation's path names.
    const fn resource(self) -> Resource {
        match self {
            Self::ListFiles | Self::CreateFile => Resource::Files,
            Self::RetrieveFile | Self::DeleteFile => Resource::File,
            Self::DownloadFile => Resource::FileContent,
            Self::CreateBatch | Self::ListBatches => Resource::Batches,
            Self::RetrieveBatch => Resource::Batch,
            Self::CancelBatch => Resource::BatchCancel,
        }
    }
}

impl Resource {
    /// The path template.
    const fn template(self) -> &'static str {
        match self {
            Self::Files => "/v1/files",
            Self::File => "/v1/files/{file_id}",
            Self::FileContent => "/v1/files/{file_id}/content",
            Self::Batches => "/v1/batches",
            Self::Batch => "/v1/batches/{batch_id}",
            Self::BatchCancel => "/v1/batches/{batch_id}/cancel",
        }
    }

    /// The API the resource belongs to.
    const fn family(self) -> ApiFamily {
        match self {
            Self::Files | Self::File | Self::FileContent => ApiFamily::Files,
            Self::Batches | Self::Batch | Self::BatchCancel => ApiFamily::Batches,
        }
    }

    /// The path parameter name.
    const fn parameter(self) -> Option<&'static str> {
        match self {
            Self::Files | Self::Batches => None,
            Self::File | Self::FileContent => Some("file_id"),
            Self::Batch | Self::BatchCancel => Some("batch_id"),
        }
    }

    /// Resolve a request path into a resource and its raw identifier
    /// segment.
    fn parse(path: &str) -> Option<(Self, Option<&str>)> {
        let rest = path.strip_prefix(API_PREFIX)?;
        let mut segments = rest.split('/');
        let collection = segments.next()?;
        let id = segments.next();
        let action = segments.next();
        if segments.next().is_some() || id.is_some_and(str::is_empty) {
            return None;
        }
        let resource = match (collection, id.is_some(), action) {
            ("files", false, None) => Self::Files,
            ("files", true, None) => Self::File,
            ("files", true, Some("content")) => Self::FileContent,
            ("batches", false, None) => Self::Batches,
            ("batches", true, None) => Self::Batch,
            ("batches", true, Some("cancel")) => Self::BatchCancel,
            _ => return None,
        };
        Some((resource, id))
    }
}

/// A request head matched to an operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MatchedRoute<'a> {
    /// The operation.
    pub operation: Operation,
    /// The raw, still percent-encoded identifier segment of the path, for
    /// operations with a path parameter.
    pub raw_id: Option<&'a str>,
}

/// The outcome of matching a request head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RouteMatch<'a> {
    /// The method and path name an operation.
    Matched(MatchedRoute<'a>),
    /// The path names a resource that does not accept the method; `allow`
    /// lists the methods it accepts, for the `Allow` header.
    MethodNotAllowed {
        /// Accepted methods in table order.
        allow: Vec<HttpMethod>,
    },
    /// The path names no resource.
    NotFound,
}

/// Match a request method and path (without its query string) against the
/// route table.
#[must_use]
pub fn match_route<'a>(method: &str, path: &'a str) -> RouteMatch<'a> {
    let Some((resource, raw_id)) = Resource::parse(path) else {
        return RouteMatch::NotFound;
    };
    let method = HttpMethod::parse(method);
    if let Some(operation) = Operation::ALL
        .into_iter()
        .find(|operation| operation.resource() == resource && Some(operation.method()) == method)
    {
        return RouteMatch::Matched(MatchedRoute { operation, raw_id });
    }
    let allow = Operation::ALL
        .into_iter()
        .filter(|operation| operation.resource() == resource)
        .map(Operation::method)
        .collect();
    RouteMatch::MethodNotAllowed { allow }
}

/// The value of an `Allow` header listing `methods`.
#[must_use]
pub fn allow_header(methods: &[HttpMethod]) -> String {
    methods
        .iter()
        .map(|method| method.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The route label of a request for metrics and spans: the matched
/// operation's path template, or `None` for a path outside the table.
#[must_use]
pub fn route_label(path: &str) -> Option<&'static str> {
    Resource::parse(path).map(|(resource, _id)| resource.template())
}

/// The method label of a request for metrics and spans: a standard method
/// by name, anything else as `OTHER`, so the label set stays bounded.
#[must_use]
pub fn method_label(method: &str) -> &'static str {
    match method {
        "GET" => "GET",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "PATCH" => "PATCH",
        "HEAD" => "HEAD",
        "OPTIONS" => "OPTIONS",
        _ => "OTHER",
    }
}

/// The API a request path (without its query string) belongs to, or `None`
/// for a path outside the route table.
#[must_use]
pub fn route_family(path: &str) -> Option<ApiFamily> {
    Resource::parse(path).map(|(resource, _id)| resource.family())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use crate::api::routes::{
        ApiFamily, HttpMethod, MatchedRoute, Operation, RequestBodyKind, RouteMatch, allow_header,
        match_route, method_label, route_family, route_label,
    };

    #[test]
    fn methods_outside_the_standard_set_share_one_label() {
        for (method, label) in [
            ("GET", "GET"),
            ("POST", "POST"),
            ("PUT", "PUT"),
            ("DELETE", "DELETE"),
            ("PATCH", "PATCH"),
            ("HEAD", "HEAD"),
            ("OPTIONS", "OPTIONS"),
            ("TRACE", "OTHER"),
            ("CONNECT", "OTHER"),
            ("PURGE", "OTHER"),
            ("get", "OTHER"),
            ("", "OTHER"),
        ] {
            assert_eq!(method_label(method), label, "{method:?}");
        }
    }

    #[test]
    fn route_families_follow_the_path() {
        for (path, family) in [
            ("/v1/files", ApiFamily::Files),
            ("/v1/files/file-1", ApiFamily::Files),
            ("/v1/files/file-1/content", ApiFamily::Files),
            ("/v1/batches", ApiFamily::Batches),
            ("/v1/batches/batch_1", ApiFamily::Batches),
            ("/v1/batches/batch_1/cancel", ApiFamily::Batches),
        ] {
            assert_eq!(route_family(path), Some(family), "{path}");
        }
        for path in [
            "/v1/files/",
            "/v1/files_extra",
            "/v1/batches/batch_1/content",
            "/v1/models",
        ] {
            assert_eq!(route_family(path), None, "{path}");
        }
        for operation in Operation::ALL {
            let path = operation
                .path_template()
                .replace("{file_id}", "f")
                .replace("{batch_id}", "b");
            let expected = if path.starts_with("/v1/files") {
                ApiFamily::Files
            } else {
                ApiFamily::Batches
            };
            assert_eq!(route_family(&path), Some(expected), "{operation:?}");
        }
    }

    #[test]
    fn every_operation_matches_its_own_template() {
        for operation in Operation::ALL {
            let path = operation
                .path_template()
                .replace("{file_id}", "file-x")
                .replace("{batch_id}", "batch_x");
            let expected_id = operation.path_parameter().map(|_name| {
                if path.contains("file-x") {
                    "file-x"
                } else {
                    "batch_x"
                }
            });
            assert_eq!(
                match_route(operation.method().as_str(), &path),
                RouteMatch::Matched(MatchedRoute {
                    operation,
                    raw_id: expected_id
                }),
                "{operation:?}"
            );
        }
    }

    #[test]
    fn operation_ids_and_method_paths_are_unique() {
        let ids: BTreeSet<&str> = Operation::ALL.iter().map(|op| op.operation_id()).collect();
        assert_eq!(ids.len(), Operation::ALL.len());
        let keys: BTreeSet<(HttpMethod, &str)> = Operation::ALL
            .iter()
            .map(|op| (op.method(), op.path_template()))
            .collect();
        assert_eq!(keys.len(), Operation::ALL.len());
    }

    #[test]
    fn known_paths_with_other_methods_are_method_not_allowed() {
        for (method, path, allow) in [
            ("PUT", "/v1/files", "GET, POST"),
            ("DELETE", "/v1/batches", "POST, GET"),
            ("POST", "/v1/files/file-1", "GET, DELETE"),
            ("PATCH", "/v1/files/file-1", "GET, DELETE"),
            ("DELETE", "/v1/files/file-1/content", "GET"),
            ("GET", "/v1/batches/batch_1/cancel", "POST"),
            ("POST", "/v1/batches/batch_1", "GET"),
            ("get", "/v1/files", "GET, POST"),
            ("HEAD", "/v1/batches/batch_1", "GET"),
        ] {
            match match_route(method, path) {
                RouteMatch::MethodNotAllowed { allow: methods } => {
                    assert_eq!(allow_header(&methods), allow, "{method} {path}");
                }
                other => panic!("{method} {path}: {other:?}"),
            }
        }
    }

    #[test]
    fn unknown_paths_are_not_found() {
        for path in [
            "/",
            "/v1",
            "/v1/",
            "/v1/nonexistent",
            "/v1/files/",
            "/v1/files//content",
            "/v1/files/file-1/",
            "/v1/files/file-1/unknown",
            "/v1/files/file-1/content/extra",
            "/v1/files_extra",
            "/v1/batches/batch_1/cancel/now",
            "/v1/batches/batch_1/content",
            "/v2/files",
            "/files",
            "v1/files",
        ] {
            assert_eq!(match_route("GET", path), RouteMatch::NotFound, "{path}");
            assert_eq!(route_label(path), None, "{path}");
        }
    }

    #[test]
    fn route_labels_are_templates() {
        assert_eq!(route_label("/v1/files"), Some("/v1/files"));
        assert_eq!(
            route_label("/v1/files/file-1/content"),
            Some("/v1/files/{file_id}/content")
        );
        assert_eq!(
            route_label("/v1/batches/b/cancel"),
            Some("/v1/batches/{batch_id}/cancel")
        );
    }

    #[test]
    fn ids_are_returned_raw() {
        assert_eq!(
            match_route("GET", "/v1/files/a%2Fb"),
            RouteMatch::Matched(MatchedRoute {
                operation: Operation::RetrieveFile,
                raw_id: Some("a%2Fb")
            })
        );
    }

    #[test]
    fn body_kinds_and_parameters() {
        assert_eq!(
            Operation::CreateFile.request_body(),
            RequestBodyKind::Multipart
        );
        assert_eq!(Operation::CreateBatch.request_body(), RequestBodyKind::Json);
        assert_eq!(Operation::CancelBatch.request_body(), RequestBodyKind::None);
        assert_eq!(Operation::DownloadFile.path_parameter(), Some("file_id"));
        assert_eq!(Operation::CancelBatch.path_parameter(), Some("batch_id"));
        assert_eq!(Operation::ListBatches.path_parameter(), None);
        assert_eq!(HttpMethod::parse("DELETE"), Some(HttpMethod::Delete));
        assert_eq!(HttpMethod::parse("delete"), None);
        assert_eq!(HttpMethod::Post.to_string(), "POST");
    }
}
