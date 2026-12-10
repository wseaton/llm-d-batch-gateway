//! W3C Trace Context of a batch: a validated `traceparent` and optional
//! `tracestate`, captured when the batch is created, stored with it, and
//! propagated on every request dispatched for it.
//!
//! Parsing follows W3C Trace Context Level 2. A `traceparent` of a higher
//! version is read by its version 00 prefix and written back as version 00.
//! A `tracestate` that does not parse is dropped without affecting the
//! `traceparent`; one longer than [`MAX_TRACESTATE_LEN`] keeps the members
//! that fit, dropping members over 128 bytes first, then from the end.

use std::{collections::BTreeMap, fmt, str::FromStr};

use crate::ids::{hex, hex_nibble};

/// Header and field name of the trace parent.
pub const TRACEPARENT: &str = "traceparent";

/// Header and field name of the vendor trace state.
pub const TRACESTATE: &str = "tracestate";

/// Header name of W3C Baggage.
pub const BAGGAGE: &str = "baggage";

/// Longest `tracestate` kept, in bytes.
pub const MAX_TRACESTATE_LEN: usize = 512;

/// Most list members of a `tracestate`.
const MAX_TRACESTATE_MEMBERS: usize = 32;

/// Members longer than this are the first dropped when a `tracestate` is
/// too long.
const LONG_MEMBER_LEN: usize = 128;

/// Length of a version 00 `traceparent`.
const TRACEPARENT_LEN: usize = 55;

/// The `traceparent` version this crate writes.
const VERSION: u8 = 0x00;

/// The version that is never valid.
const INVALID_VERSION: u8 = 0xff;

/// The `sampled` bit of the trace flags.
const SAMPLED: u8 = 0x01;

/// A validated W3C `traceparent`: trace ID, parent span ID and trace flags.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TraceParent {
    /// The trace ID; never all zero.
    trace_id: [u8; 16],
    /// The span ID of the parent; never all zero.
    parent_id: [u8; 8],
    /// The trace flags.
    flags: u8,
}

impl TraceParent {
    /// A trace parent from its parts.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidTraceParent`] when the trace ID or the parent ID is
    /// all zero.
    pub fn new(
        trace_id: [u8; 16],
        parent_id: [u8; 8],
        flags: u8,
    ) -> Result<Self, InvalidTraceParent> {
        if trace_id == [0; 16] || parent_id == [0; 8] {
            return Err(InvalidTraceParent);
        }
        Ok(Self {
            trace_id,
            parent_id,
            flags,
        })
    }

    /// The trace ID.
    #[must_use]
    pub const fn trace_id(&self) -> [u8; 16] {
        self.trace_id
    }

    /// The span ID of the parent.
    #[must_use]
    pub const fn parent_id(&self) -> [u8; 8] {
        self.parent_id
    }

    /// The trace flags.
    #[must_use]
    pub const fn flags(&self) -> u8 {
        self.flags
    }

    /// Whether the caller recorded the trace.
    #[must_use]
    pub const fn sampled(&self) -> bool {
        self.flags & SAMPLED == SAMPLED
    }

    /// The trace ID as 32 lowercase hex characters.
    #[must_use]
    pub fn trace_id_hex(&self) -> String {
        hex(&self.trace_id)
    }

    /// The parent span ID as 16 lowercase hex characters.
    #[must_use]
    pub fn parent_id_hex(&self) -> String {
        hex(&self.parent_id)
    }
}

impl FromStr for TraceParent {
    type Err = InvalidTraceParent;

    /// Parse a `traceparent` header value.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let bytes = value.as_bytes();
        let version = bytes
            .get(0..2)
            .and_then(decode_hex::<1>)
            .ok_or(InvalidTraceParent)?;
        let [version] = version;
        let well_sized = match version {
            INVALID_VERSION => false,
            VERSION => bytes.len() == TRACEPARENT_LEN,
            _ => bytes.len() == TRACEPARENT_LEN || bytes.get(TRACEPARENT_LEN) == Some(&b'-'),
        };
        if !well_sized || [2, 35, 52].iter().any(|at| bytes.get(*at) != Some(&b'-')) {
            return Err(InvalidTraceParent);
        }
        let field = |range: std::ops::Range<usize>| bytes.get(range).ok_or(InvalidTraceParent);
        let trace_id = decode_hex::<16>(field(3..35)?).ok_or(InvalidTraceParent)?;
        let parent_id = decode_hex::<8>(field(36..52)?).ok_or(InvalidTraceParent)?;
        let [flags] = decode_hex::<1>(field(53..55)?).ok_or(InvalidTraceParent)?;
        Self::new(trace_id, parent_id, flags)
    }
}

impl fmt::Display for TraceParent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use std::fmt::Write as _;
        fn write_hex(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
            for &byte in bytes {
                f.write_char(char::from(hex_nibble(byte >> 4)))?;
                f.write_char(char::from(hex_nibble(byte & 0x0f)))?;
            }
            Ok(())
        }
        write_hex(f, &[VERSION])?;
        f.write_char('-')?;
        write_hex(f, &self.trace_id)?;
        f.write_char('-')?;
        write_hex(f, &self.parent_id)?;
        f.write_char('-')?;
        write_hex(f, &[self.flags])
    }
}

/// A `traceparent` value is malformed, names an all-zero ID, or has
/// version `ff`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("malformed traceparent")]
pub struct InvalidTraceParent;

/// A validated W3C `tracestate`: one to 32 `key=value` members joined by
/// `,`, without optional whitespace or empty members.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct TraceState(String);

impl TraceState {
    /// The header value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for TraceState {
    type Err = InvalidTraceState;

    /// Parse a `tracestate` header value, or several joined by `,`.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut members: Vec<&str> = Vec::new();
        let mut keys: Vec<&str> = Vec::new();
        for member in value.split(',') {
            let member = member.trim_matches([' ', '\t']);
            if member.is_empty() {
                continue;
            }
            let (key, member_value) = member.split_once('=').ok_or(InvalidTraceState)?;
            if !valid_key(key) || !valid_value(member_value) || keys.contains(&key) {
                return Err(InvalidTraceState);
            }
            keys.push(key);
            members.push(member);
        }
        if members.is_empty() || members.len() > MAX_TRACESTATE_MEMBERS {
            return Err(InvalidTraceState);
        }
        Ok(Self(fit(&members)))
    }
}

impl fmt::Display for TraceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A `tracestate` value is malformed, empty, repeats a key or has more than
/// 32 members.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("malformed tracestate")]
pub struct InvalidTraceState;

/// `members` joined by `,`, keeping at most [`MAX_TRACESTATE_LEN`] bytes.
fn fit(members: &[&str]) -> String {
    let joined_len = |kept: &[&str]| {
        kept.iter()
            .map(|member| member.len())
            .sum::<usize>()
            .saturating_add(kept.len().saturating_sub(1))
    };
    let mut kept: Vec<&str> = members.to_vec();
    if joined_len(&kept) > MAX_TRACESTATE_LEN {
        kept.retain(|member| member.len() <= LONG_MEMBER_LEN);
    }
    while joined_len(&kept) > MAX_TRACESTATE_LEN {
        kept.pop();
    }
    kept.join(",")
}

/// Whether `key` is a `tracestate` simple key or multi-tenant key.
fn valid_key(key: &str) -> bool {
    let rest = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_-*/".contains(&c);
    match key.split_once('@') {
        None => {
            let bytes = key.as_bytes();
            bytes.len() <= 256
                && bytes.first().is_some_and(u8::is_ascii_lowercase)
                && bytes.iter().skip(1).all(|c| rest(*c))
        }
        Some((tenant, system)) => {
            let tenant = tenant.as_bytes();
            let system = system.as_bytes();
            (1..=241).contains(&tenant.len())
                && tenant
                    .first()
                    .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
                && tenant.iter().skip(1).all(|c| rest(*c))
                && (1..=14).contains(&system.len())
                && system.first().is_some_and(u8::is_ascii_lowercase)
                && system.iter().skip(1).all(|c| rest(*c))
        }
    }
}

/// Whether `value` is a `tracestate` member value: 1 to 256 printable ASCII
/// characters other than `,` and `=`, not ending in a space.
fn valid_value(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=256).contains(&bytes.len())
        && bytes
            .iter()
            .all(|c| (0x20..=0x7e).contains(c) && *c != b',' && *c != b'=')
        && bytes.last().is_some_and(|c| *c != b' ')
}

/// The trace context of a batch.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct TraceContext {
    /// The trace parent.
    traceparent: TraceParent,
    /// The vendor trace state, if any.
    tracestate: Option<TraceState>,
}

impl TraceContext {
    /// A trace context from its parts.
    #[must_use]
    pub const fn new(traceparent: TraceParent, tracestate: Option<TraceState>) -> Self {
        Self {
            traceparent,
            tracestate,
        }
    }

    /// The trace parent.
    #[must_use]
    pub const fn traceparent(&self) -> &TraceParent {
        &self.traceparent
    }

    /// The vendor trace state, if any.
    #[must_use]
    pub const fn tracestate(&self) -> Option<&TraceState> {
        self.tracestate.as_ref()
    }

    /// The trace context of request `headers`, given as `(name, value)`
    /// pairs with names in any case: `None` unless exactly one `traceparent`
    /// is present and valid. Every `tracestate` value is joined in order;
    /// a joined value that does not parse is dropped.
    #[must_use]
    pub fn from_headers(headers: &[(&str, &[u8])]) -> Option<Self> {
        let mut parents = headers
            .iter()
            .filter(|(name, _value)| name.eq_ignore_ascii_case(TRACEPARENT));
        let (_name, parent) = parents.next()?;
        if parents.next().is_some() {
            return None;
        }
        let traceparent = std::str::from_utf8(parent).ok()?.parse().ok()?;
        let states: Option<Vec<&str>> = headers
            .iter()
            .filter(|(name, _value)| name.eq_ignore_ascii_case(TRACESTATE))
            .map(|(_name, value)| std::str::from_utf8(value).ok())
            .collect();
        let tracestate = states
            .filter(|states| !states.is_empty())
            .and_then(|states| states.join(",").parse().ok());
        Some(Self::new(traceparent, tracestate))
    }

    /// The trace context of stored field values.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidTraceContext`] when either value does not parse.
    pub fn from_stored(
        traceparent: &str,
        tracestate: Option<&str>,
    ) -> Result<Self, InvalidTraceContext> {
        Ok(Self::new(
            traceparent
                .parse()
                .map_err(InvalidTraceContext::TraceParent)?,
            tracestate
                .map(str::parse)
                .transpose()
                .map_err(InvalidTraceContext::TraceState)?,
        ))
    }

    /// Set the `traceparent` and, when present, `tracestate` fields of
    /// `fields`, removing a `tracestate` this context does not have.
    pub fn insert_into(&self, fields: &mut BTreeMap<String, String>) {
        fields.insert(TRACEPARENT.to_owned(), self.traceparent.to_string());
        match &self.tracestate {
            Some(state) => {
                fields.insert(TRACESTATE.to_owned(), state.as_str().to_owned());
            }
            None => {
                fields.remove(TRACESTATE);
            }
        }
    }
}

/// Stored trace context fields do not parse.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InvalidTraceContext {
    /// The `traceparent` does not parse.
    #[error("stored traceparent is malformed")]
    TraceParent(#[source] InvalidTraceParent),
    /// The `tracestate` does not parse.
    #[error("stored tracestate is malformed")]
    TraceState(#[source] InvalidTraceState),
}

/// Decode exactly `2 * N` lowercase hex characters.
fn decode_hex<const N: usize>(text: &[u8]) -> Option<[u8; N]> {
    if text.len() != 2 * N {
        return None;
    }
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let (pairs, _rest) = text.as_chunks::<2>();
    let mut out = [0_u8; N];
    for (byte, [high, low]) in out.iter_mut().zip(pairs) {
        *byte = (digit(*high)? << 4) | digit(*low)?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::trace_context::{
        InvalidTraceContext, InvalidTraceParent, InvalidTraceState, MAX_TRACESTATE_LEN,
        TraceContext, TraceParent, TraceState,
    };

    const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn traceparent_round_trips_and_exposes_its_parts() {
        let parent: TraceParent = PARENT.parse().unwrap();
        assert_eq!(parent.to_string(), PARENT);
        assert_eq!(parent.trace_id_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(parent.parent_id_hex(), "00f067aa0ba902b7");
        assert_eq!(parent.trace_id()[0], 0x4b);
        assert_eq!(parent.parent_id()[7], 0xb7);
        assert!(parent.sampled());
        let unsampled: TraceParent = PARENT.replace("-01", "-00").parse().unwrap();
        assert!(!unsampled.sampled());
        assert_eq!(unsampled.flags(), 0);
        let random: TraceParent = PARENT.replace("-01", "-03").parse().unwrap();
        assert!(random.sampled());
        assert_eq!(random.to_string(), PARENT.replace("-01", "-03"));
        assert_eq!(
            TraceParent::new(parent.trace_id(), parent.parent_id(), 1).unwrap(),
            parent
        );
    }

    #[test]
    fn higher_versions_are_read_as_version_00() {
        let future = format!("{}-extra-fields", PARENT.replacen("00", "cc", 1));
        assert_eq!(future.parse::<TraceParent>().unwrap().to_string(), PARENT);
        let bare = PARENT.replacen("00", "01", 1);
        assert_eq!(bare.parse::<TraceParent>().unwrap().to_string(), PARENT);
        for bad in [
            format!("{PARENT}-extra"),
            format!("{}x", PARENT.replacen("00", "cc", 1)),
            PARENT.replacen("00", "ff", 1),
        ] {
            assert_eq!(bad.parse::<TraceParent>(), Err(InvalidTraceParent), "{bad}");
        }
    }

    #[test]
    fn malformed_traceparents_are_rejected() {
        for bad in [
            "",
            "00",
            &PARENT[..54],
            &PARENT.to_uppercase(),
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736_00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7_01",
            "00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0g",
            "0x-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            " 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01 ",
            "00-é4bf92f3577b34da6a3ce929d0e0e47-00f067aa0ba902b7-01",
        ] {
            assert_eq!(
                bad.parse::<TraceParent>(),
                Err(InvalidTraceParent),
                "{bad:?}"
            );
        }
        assert_eq!(
            TraceParent::new([0; 16], [1; 8], 1),
            Err(InvalidTraceParent)
        );
        assert_eq!(
            TraceParent::new([1; 16], [0; 8], 1),
            Err(InvalidTraceParent)
        );
    }

    #[test]
    fn tracestate_is_validated_and_normalized() {
        let state: TraceState = " rojo=00f067aa0ba902b7 ,, congo=t61rcWkgMzE,\ttenant@vendor=x "
            .parse()
            .unwrap();
        assert_eq!(
            state.as_str(),
            "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE,tenant@vendor=x"
        );
        assert_eq!(state.to_string(), state.as_str());
        for good in [
            "a=1",
            "a-b_c*d/e=v v",
            "1tenant@sys=v",
            &format!("k={}", "v".repeat(256)),
        ] {
            assert!(good.parse::<TraceState>().is_ok(), "{good}");
        }
        for bad in [
            "",
            " , ",
            "noequals",
            "Upper=1",
            "1abc=1",
            "k=",
            "k=a,b",
            "k=a=b",
            "k=\u{7f}",
            "k=é",
            "a=1,a=2",
            "@sys=1",
            "tenant@=1",
            "tenant@Sys=1",
            "tenant@toolongsystemid=1",
            &format!("k={}", "v".repeat(257)),
            &format!("{}=1", "k".repeat(257)),
        ] {
            assert_eq!(bad.parse::<TraceState>(), Err(InvalidTraceState), "{bad:?}");
        }
        assert_eq!(
            "k=trailing \t".parse::<TraceState>().unwrap().as_str(),
            "k=trailing",
            "trailing whitespace is list OWS, not part of the value"
        );
        let many: Vec<String> = (0..33).map(|i| format!("k{i}=v")).collect();
        assert_eq!(many.join(",").parse::<TraceState>(), Err(InvalidTraceState));
        assert!(many[..32].join(",").parse::<TraceState>().is_ok());
    }

    #[test]
    fn long_tracestates_drop_long_members_first_then_from_the_end() {
        let long = format!("big={}", "x".repeat(200));
        let small: Vec<String> = (0..20)
            .map(|i| format!("k{i:02}={}", "y".repeat(20)))
            .collect();
        let mut members = vec![long.clone()];
        members.extend(small.iter().cloned());
        let state: TraceState = members.join(",").parse().unwrap();
        assert!(!state.as_str().contains("big="), "{state}");
        assert!(state.as_str().len() <= MAX_TRACESTATE_LEN);
        let kept: Vec<&str> = state.as_str().split(',').collect();
        assert_eq!(
            kept,
            small.iter().map(String::as_str).collect::<Vec<_>>()[..kept.len()]
        );
        assert_eq!(kept.len(), 20);
        let short = format!("{long},a=1");
        assert_eq!(short.parse::<TraceState>().unwrap().as_str(), short);
        let more: Vec<String> = (0..30)
            .map(|i| format!("k{i:02}={}", "y".repeat(20)))
            .collect();
        let trimmed: TraceState = more.join(",").parse().unwrap();
        assert_eq!(trimmed.as_str().split(',').count(), 20);
        assert!(trimmed.as_str().starts_with("k00="));
    }

    #[test]
    fn headers_yield_a_context_only_for_one_valid_traceparent() {
        let headers: [(&str, &[u8]); 4] = [
            ("TraceParent", PARENT.as_bytes()),
            ("tracestate", b"a=1"),
            ("TRACESTATE", b"b=2"),
            ("x-other", b"v"),
        ];
        let context = TraceContext::from_headers(&headers).unwrap();
        assert_eq!(context.traceparent().to_string(), PARENT);
        assert_eq!(context.tracestate().unwrap().as_str(), "a=1,b=2");

        let bad_state: [(&str, &[u8]); 2] =
            [("traceparent", PARENT.as_bytes()), ("tracestate", b"Bad")];
        let context = TraceContext::from_headers(&bad_state).unwrap();
        assert_eq!(context.tracestate(), None);
        let not_utf8: [(&str, &[u8]); 2] = [
            ("traceparent", PARENT.as_bytes()),
            ("tracestate", b"a=\xff"),
        ];
        assert_eq!(
            TraceContext::from_headers(&not_utf8).unwrap().tracestate(),
            None
        );

        let twice: [(&str, &[u8]); 2] = [
            ("traceparent", PARENT.as_bytes()),
            ("traceparent", PARENT.as_bytes()),
        ];
        assert_eq!(TraceContext::from_headers(&twice), None);
        let invalid: [(&str, &[u8]); 1] = [("traceparent", b"00-zz")];
        assert_eq!(TraceContext::from_headers(&invalid), None);
        let only_state: [(&str, &[u8]); 1] = [("tracestate", b"a=1")];
        assert_eq!(TraceContext::from_headers(&only_state), None);
        assert_eq!(TraceContext::from_headers(&[]), None);
    }

    #[test]
    fn stored_fields_parse_back_and_fill_dispatch_fields() {
        let context = TraceContext::from_stored(PARENT, Some("a=1")).unwrap();
        let mut fields = BTreeMap::from([("x-keep".to_owned(), "v".to_owned())]);
        context.insert_into(&mut fields);
        assert_eq!(
            fields,
            BTreeMap::from([
                ("traceparent".to_owned(), PARENT.to_owned()),
                ("tracestate".to_owned(), "a=1".to_owned()),
                ("x-keep".to_owned(), "v".to_owned()),
            ])
        );
        let bare = TraceContext::from_stored(PARENT, None).unwrap();
        bare.insert_into(&mut fields);
        assert!(!fields.contains_key("tracestate"));
        assert_eq!(fields["traceparent"], PARENT);
        assert_eq!(
            TraceContext::from_stored("bad", None),
            Err(InvalidTraceContext::TraceParent(InvalidTraceParent))
        );
        assert_eq!(
            TraceContext::from_stored(PARENT, Some("")),
            Err(InvalidTraceContext::TraceState(InvalidTraceState))
        );
    }
}
