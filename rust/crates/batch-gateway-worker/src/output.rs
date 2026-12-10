//! Output and error file lines.

use batch_gateway_core::batches::ledger::{FinishedLine, LineOutcome, ResponseBody};

/// A failure to write one output line.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OutputLineError {
    /// A string could not be encoded.
    #[error("could not encode output line")]
    Encode(#[from] serde_json::Error),
    /// The line's spilled body was not supplied.
    #[error("spilled response body missing")]
    MissingBody,
}

/// Append `line` to `out` as one JSONL line:
///
/// ```text
/// {"id":..,"custom_id":..,"response":{"status_code":..,"request_id":..,"body":<raw>},"error":null}
/// {"id":..,"custom_id":..,"response":null,"error":{"code":..,"message":..}}
/// ```
///
/// A response body is written byte for byte: `spilled` is the body of a
/// spilled response.
pub(crate) fn write_line(
    out: &mut Vec<u8>,
    line: &FinishedLine,
    spilled: Option<&[u8]>,
) -> Result<(), OutputLineError> {
    use std::io::Write as _;
    let extra = match &line.outcome {
        LineOutcome::Response {
            request_id, body, ..
        } => {
            let body_len = match body {
                ResponseBody::Inline(bytes) => bytes.len(),
                ResponseBody::Spilled(_) => spilled.map_or(0, <[u8]>::len),
            };
            96 + line.request_id.as_str().len() + line.custom_id.len() + request_id.len() + body_len
        }
        LineOutcome::Error { code, message } => {
            96 + line.request_id.as_str().len() + line.custom_id.len() + code.len() + message.len()
        }
    };
    out.reserve(extra);
    out.extend_from_slice(b"{\"id\":");
    serde_json::to_writer(&mut *out, line.request_id.as_str())?;
    out.extend_from_slice(b",\"custom_id\":");
    serde_json::to_writer(&mut *out, &line.custom_id)?;
    match &line.outcome {
        LineOutcome::Response {
            status_code,
            request_id,
            body,
        } => {
            let body: &[u8] = match body {
                ResponseBody::Inline(bytes) => bytes,
                ResponseBody::Spilled(_) => spilled.ok_or(OutputLineError::MissingBody)?,
            };
            out.extend_from_slice(b",\"response\":{\"status_code\":");
            let _ = write!(out, "{status_code}");
            out.extend_from_slice(b",\"request_id\":");
            serde_json::to_writer(&mut *out, request_id)?;
            out.extend_from_slice(b",\"body\":");
            out.extend_from_slice(body);
            out.extend_from_slice(b"},\"error\":null}\n");
        }
        LineOutcome::Error { code, message } => {
            out.extend_from_slice(b",\"response\":null,\"error\":{\"code\":");
            serde_json::to_writer(&mut *out, code)?;
            out.extend_from_slice(b",\"message\":");
            serde_json::to_writer(&mut *out, message)?;
            out.extend_from_slice(b"}}\n");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::batches::{
        ledger::{BatchRequestId, FinishedLine, LineOutcome, ResponseBody},
        model::BatchId,
    };
    use bytes::Bytes;

    use crate::output::{OutputLineError, write_line};

    fn line(outcome: LineOutcome) -> FinishedLine {
        let batch: BatchId = format!("batch_{}", "b".repeat(32)).parse().unwrap();
        FinishedLine {
            ordinal: 0,
            request_id: BatchRequestId::derive(&batch, "c\"1"),
            custom_id: "c\"1".to_owned(),
            outcome,
        }
    }

    #[test]
    fn response_lines_embed_the_body_unchanged() {
        let body = r#"{"z":1, "a":1.0e0,"s":"\u00e9"}"#;
        let finished = line(LineOutcome::Response {
            status_code: 200,
            request_id: "up-\u{e9}".to_owned(),
            body: ResponseBody::Inline(Bytes::from_static(body.as_bytes())),
        });
        let mut out = Vec::new();
        write_line(&mut out, &finished, None).unwrap();
        let expected = format!(
            "{{\"id\":\"{}\",\"custom_id\":\"c\\\"1\",\"response\":{{\"status_code\":200,\"request_id\":\"up-\u{e9}\",\"body\":{body}}},\"error\":null}}\n",
            finished.request_id
        );
        assert_eq!(String::from_utf8(out.clone()).unwrap(), expected);
        let parsed: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(parsed["response"]["body"]["s"], "\u{e9}");
    }

    #[test]
    fn spilled_bodies_are_supplied_by_the_caller() {
        let finished = line(LineOutcome::Response {
            status_code: 500,
            request_id: "r".to_owned(),
            body: ResponseBody::Spilled("k".to_owned()),
        });
        let mut out = Vec::new();
        assert!(matches!(
            write_line(&mut out, &finished, None),
            Err(OutputLineError::MissingBody)
        ));
        out.clear();
        write_line(&mut out, &finished, Some(b"[1]")).unwrap();
        assert!(out.ends_with(b"\"body\":[1]},\"error\":null}\n"));
    }

    #[test]
    fn error_lines_carry_code_and_message() {
        let finished = line(LineOutcome::Error {
            code: "batch_cancelled".to_owned(),
            message: "line\nbreak \u{0}".to_owned(),
        });
        let mut out = Vec::new();
        write_line(&mut out, &finished, None).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert_eq!(text.matches('\n').count(), 1);
        assert!(text.ends_with(
            ",\"response\":null,\"error\":{\"code\":\"batch_cancelled\",\"message\":\"line\\nbreak \\u0000\"}}\n"
        ));
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            parsed.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["id", "custom_id", "response", "error"]
        );
    }
}
