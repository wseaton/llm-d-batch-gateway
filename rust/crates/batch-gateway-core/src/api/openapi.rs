//! The OpenAPI document of the nine operations, generated from the route
//! table and the wire contracts.

use utoipa::{
    PartialSchema, ToSchema,
    openapi::{
        ComponentsBuilder, Content, InfoBuilder, OpenApi, OpenApiBuilder, Ref, RefOr, Required,
        Schema,
        path::{HttpMethod as PathMethod, OperationBuilder, ParameterBuilder, ParameterIn, Paths},
        request_body::RequestBodyBuilder,
        response::ResponseBuilder,
        schema::{ObjectBuilder, Type},
    },
};

use crate::{
    api::{
        response::{BINARY_CONTENT_TYPE, JSON_CONTENT_TYPE},
        routes::{HttpMethod, Operation},
    },
    batches::contracts::{
        Batch, CreateBatchRequest, ListBatchesResponse, list_batches_limit_schema,
    },
    error::ErrorResponse,
    files::contracts::{
        CreateFileRequest, DeleteFileResponse, FileContent, ListFilesResponse, OpenAiFile,
        list_files_limit_schema, list_files_order_schema,
    },
};

/// `Content-Type` of the upload body.
const MULTIPART_CONTENT_TYPE: &str = "multipart/form-data";

/// One parameter of an operation.
struct ParameterSpec {
    /// Parameter name.
    name: &'static str,
    /// Where the parameter is sent.
    location: ParameterIn,
    /// Its schema.
    schema: RefOr<Schema>,
}

/// The OpenAPI 3.1 document of every [`Operation`], with component schemas
/// for every referenced wire type.
#[must_use]
pub fn document() -> OpenApi {
    let mut paths = Paths::new();
    for operation in Operation::ALL {
        paths.add_path_operation(
            operation.path_template(),
            vec![path_method(operation.method())],
            operation_object(operation),
        );
    }
    OpenApiBuilder::new()
        .info(
            InfoBuilder::new()
                .title("batch-gateway")
                .version(env!("CARGO_PKG_VERSION"))
                .build(),
        )
        .paths(paths)
        .components(Some(components()))
        .build()
}

/// The OpenAPI method of a route method.
const fn path_method(method: HttpMethod) -> PathMethod {
    match method {
        HttpMethod::Get => PathMethod::Get,
        HttpMethod::Post => PathMethod::Post,
        HttpMethod::Delete => PathMethod::Delete,
    }
}

/// The operation object of `operation`.
fn operation_object(operation: Operation) -> utoipa::openapi::path::Operation {
    let mut builder = OperationBuilder::new().operation_id(Some(operation.operation_id()));
    for parameter in parameters(operation) {
        let required = if matches!(parameter.location, ParameterIn::Path) {
            Required::True
        } else {
            Required::False
        };
        builder = builder.parameter(
            ParameterBuilder::new()
                .name(parameter.name)
                .parameter_in(parameter.location)
                .required(required)
                .schema(Some(parameter.schema)),
        );
    }
    builder = match operation {
        Operation::CreateFile => builder.request_body(Some(
            RequestBodyBuilder::new()
                .required(Some(Required::True))
                .content(
                    MULTIPART_CONTENT_TYPE,
                    Content::new(Some(schema_ref::<CreateFileRequest>())),
                )
                .build(),
        )),
        Operation::CreateBatch => builder.request_body(Some(
            RequestBodyBuilder::new()
                .required(Some(Required::True))
                .content(
                    JSON_CONTENT_TYPE,
                    Content::new(Some(schema_ref::<CreateBatchRequest>())),
                )
                .build(),
        )),
        _ => builder,
    };
    let (content_type, schema) = success_body(operation);
    builder = builder.response(
        "200",
        ResponseBuilder::new()
            .description("OK")
            .content(content_type, Content::new(Some(schema)))
            .build(),
    );
    for status in error_statuses(operation) {
        builder = builder.response(
            *status,
            ResponseBuilder::new()
                .description("Error")
                .content(
                    JSON_CONTENT_TYPE,
                    Content::new(Some(schema_ref::<ErrorResponse>())),
                )
                .build(),
        );
    }
    builder.build()
}

/// The path and query parameters of `operation`.
fn parameters(operation: Operation) -> Vec<ParameterSpec> {
    let string = || {
        RefOr::T(Schema::Object(
            ObjectBuilder::new().schema_type(Type::String).build(),
        ))
    };
    let mut parameters: Vec<ParameterSpec> = operation
        .path_parameter()
        .map(|name| ParameterSpec {
            name,
            location: ParameterIn::Path,
            schema: string(),
        })
        .into_iter()
        .collect();
    let query = |name, schema| ParameterSpec {
        name,
        location: ParameterIn::Query,
        schema,
    };
    match operation {
        Operation::ListFiles => parameters.extend([
            query("purpose", string()),
            query("limit", list_files_limit_schema()),
            query("order", list_files_order_schema()),
            query("after", string()),
        ]),
        Operation::ListBatches => parameters.extend([
            query("after", string()),
            query("limit", list_batches_limit_schema()),
        ]),
        _ => {}
    }
    parameters
}

/// The content type and schema of a successful response.
fn success_body(operation: Operation) -> (&'static str, RefOr<Schema>) {
    match operation {
        Operation::ListFiles => (JSON_CONTENT_TYPE, schema_ref::<ListFilesResponse>()),
        Operation::CreateFile | Operation::RetrieveFile => {
            (JSON_CONTENT_TYPE, schema_ref::<OpenAiFile>())
        }
        Operation::DeleteFile => (JSON_CONTENT_TYPE, schema_ref::<DeleteFileResponse>()),
        Operation::DownloadFile => (BINARY_CONTENT_TYPE, FileContent::schema()),
        Operation::CreateBatch | Operation::RetrieveBatch | Operation::CancelBatch => {
            (JSON_CONTENT_TYPE, schema_ref::<Batch>())
        }
        Operation::ListBatches => (JSON_CONTENT_TYPE, schema_ref::<ListBatchesResponse>()),
    }
}

/// The error statuses `operation` answers with an envelope.
const fn error_statuses(operation: Operation) -> &'static [&'static str] {
    match operation {
        Operation::ListFiles | Operation::ListBatches => &["400", "401", "404", "500", "503"],
        Operation::CreateFile => &["400", "401", "408", "413", "500", "503"],
        Operation::RetrieveFile
        | Operation::DeleteFile
        | Operation::DownloadFile
        | Operation::RetrieveBatch => &["400", "401", "404", "500", "503"],
        Operation::CreateBatch => &["400", "401", "413", "500", "503"],
        Operation::CancelBatch => &["400", "401", "404", "409", "500", "503"],
    }
}

/// A reference to the component schema of `T`.
fn schema_ref<T: ToSchema>() -> RefOr<Schema> {
    RefOr::Ref(Ref::from_schema_name(T::name()))
}

/// Component schemas of every referenced wire type.
fn components() -> utoipa::openapi::Components {
    let mut schemas = Vec::new();
    collect::<OpenAiFile>(&mut schemas);
    collect::<ListFilesResponse>(&mut schemas);
    collect::<DeleteFileResponse>(&mut schemas);
    collect::<CreateFileRequest>(&mut schemas);
    collect::<Batch>(&mut schemas);
    collect::<ListBatchesResponse>(&mut schemas);
    collect::<CreateBatchRequest>(&mut schemas);
    collect::<ErrorResponse>(&mut schemas);
    ComponentsBuilder::new().schemas_from_iter(schemas).build()
}

/// Add `T` and the schemas it references.
fn collect<T: ToSchema>(schemas: &mut Vec<(String, RefOr<Schema>)>) {
    schemas.push((T::name().into_owned(), T::schema()));
    T::schemas(schemas);
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use crate::api::{openapi::document, routes::Operation};

    #[test]
    fn every_operation_is_documented_with_resolvable_refs() {
        let document = serde_json::to_value(document()).unwrap();
        for operation in Operation::ALL {
            let method = operation.method().as_str().to_ascii_lowercase();
            let object = &document["paths"][operation.path_template()][&method];
            assert_eq!(object["operationId"], operation.operation_id());
            assert!(object["responses"]["200"].is_object(), "{operation:?}");
        }
        let text = document.to_string();
        let schemas = document["components"]["schemas"].as_object().unwrap();
        for reference in text.split("\"#/components/schemas/").skip(1) {
            let name = reference.split('"').next().unwrap();
            assert!(schemas.contains_key(name), "unresolved {name}");
        }
        assert!(schemas.contains_key("OpenAIFile"));
        assert_eq!(
            document["paths"]["/v1/files/{file_id}"]["get"]["parameters"][0]["required"],
            Value::Bool(true)
        );
    }
}
