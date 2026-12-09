//! Comparing the Prometheus metrics of the two gateways: family shapes over
//! a run, and per scenario the counter and histogram deltas and the gauges
//! that must return to their baseline.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::runner::Side;

/// Tolerance for comparing floating point values.
const EPSILON: f64 = 1e-9;
/// The HTTP request families that count the harness's own batch polls.
const POLLED_FAMILIES: [&str; 2] = ["http_requests_total", "http_request_duration_seconds"];
/// Method and route template of a batch poll.
const POLL: (&str, &str) = ("GET", "/v1/batches/{batch_id}");

/// Metric type, as recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// A counter.
    Counter,
    /// A gauge, or an untyped metric.
    Gauge,
    /// A histogram.
    Histogram,
    /// A summary.
    Summary,
}

/// The value of one series in one scrape.
#[derive(Debug, Clone, PartialEq)]
pub enum SampleValue {
    /// Counter value.
    Counter(f64),
    /// Gauge value.
    Gauge(f64),
    /// Histogram observations.
    Histogram {
        /// Observation count.
        count: f64,
        /// Observation sum.
        sum: f64,
        /// Finite bucket upper bounds.
        bounds: Vec<f64>,
    },
    /// Summary observations.
    Summary {
        /// Observation count.
        count: f64,
        /// Observation sum.
        sum: f64,
    },
}

impl SampleValue {
    /// The metric type.
    pub fn kind(&self) -> Kind {
        match self {
            Self::Counter(_) => Kind::Counter,
            Self::Gauge(_) => Kind::Gauge,
            Self::Histogram { .. } => Kind::Histogram,
            Self::Summary { .. } => Kind::Summary,
        }
    }

    /// Add `other` of the same type into this value; values of another
    /// type are ignored.
    fn add(&mut self, other: &Self) {
        match (self, other) {
            (Self::Counter(total), Self::Counter(value))
            | (Self::Gauge(total), Self::Gauge(value)) => *total += value,
            (
                Self::Histogram { count, sum, .. },
                Self::Histogram {
                    count: more,
                    sum: extra,
                    ..
                },
            )
            | (
                Self::Summary { count, sum },
                Self::Summary {
                    count: more,
                    sum: extra,
                },
            ) => {
                *count += more;
                *sum += extra;
            }
            _ => {}
        }
    }

    /// The counter value, gauge value or observation count.
    fn amount(&self) -> f64 {
        match self {
            Self::Counter(value) | Self::Gauge(value) => *value,
            Self::Histogram { count, .. } | Self::Summary { count, .. } => *count,
        }
    }

    /// The observation sum of a histogram or summary.
    fn sum(&self) -> Option<f64> {
        match self {
            Self::Histogram { sum, .. } | Self::Summary { sum, .. } => Some(*sum),
            Self::Counter(_) | Self::Gauge(_) => None,
        }
    }
}

/// Label names and values of a series.
pub type Labels = BTreeMap<String, String>;

/// One series in one scrape.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    /// Family name.
    pub family: String,
    /// Labels.
    pub labels: Labels,
    /// Value.
    pub value: SampleValue,
}

/// Family name and labels of a series.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeriesKey {
    /// Family name.
    pub family: String,
    /// Labels.
    pub labels: Labels,
}

/// The series of one side at one moment, summed over the side's processes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Snapshot(BTreeMap<SeriesKey, SampleValue>);

impl Snapshot {
    /// Add every sample of one process.
    pub fn add<'a>(&mut self, samples: impl IntoIterator<Item = &'a Sample>) {
        for sample in samples {
            let key = SeriesKey {
                family: sample.family.clone(),
                labels: sample.labels.clone(),
            };
            match self.0.get_mut(&key) {
                Some(value) => value.add(&sample.value),
                None => {
                    self.0.insert(key, sample.value.clone());
                }
            }
        }
    }

    fn get(&self, key: &SeriesKey) -> Option<&SampleValue> {
        self.0.get(key)
    }

    /// Remove `count` batch polls answered with `status` from the HTTP
    /// request families: how often the harness polls while it waits depends
    /// on each gateway's speed, not on what the gateway counts.
    pub fn discount_poll(&mut self, status: u16, count: u64) {
        #[expect(clippy::cast_precision_loss, reason = "poll counts are far below 2^52")]
        let count = count as f64;
        let (method, path) = POLL;
        for family in POLLED_FAMILIES {
            let key = SeriesKey {
                family: family.to_owned(),
                labels: Labels::from([
                    ("method".to_owned(), method.to_owned()),
                    ("path".to_owned(), path.to_owned()),
                    ("status".to_owned(), status.to_string()),
                ]),
            };
            match self.0.get_mut(&key) {
                Some(SampleValue::Counter(value)) => *value -= count,
                Some(SampleValue::Histogram { count: total, .. }) => *total -= count,
                _ => {}
            }
        }
    }
}

/// The type, label names and bucket bounds of a family.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FamilyShape {
    /// Metric type.
    pub kind: Kind,
    /// Label names of every series seen.
    pub labels: BTreeSet<String>,
    /// Finite bucket upper bounds of a histogram.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub bounds: Vec<f64>,
}

impl FamilyShape {
    fn same_as(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.labels == other.labels
            && self.bounds.len() == other.bounds.len()
            && self
                .bounds
                .iter()
                .zip(&other.bounds)
                .all(|(left, right)| (left - right).abs() <= EPSILON * left.abs().max(1.0))
    }
}

/// Every family a side exported during a run.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Families(BTreeMap<String, FamilyShape>);

impl Families {
    /// Record the shape of every sample.
    pub fn add<'a>(&mut self, samples: impl IntoIterator<Item = &'a Sample>) {
        for sample in samples {
            let bounds = match &sample.value {
                SampleValue::Histogram { bounds, .. } => bounds.clone(),
                _ => Vec::new(),
            };
            let shape = self
                .0
                .entry(sample.family.clone())
                .or_insert_with(|| FamilyShape {
                    kind: sample.value.kind(),
                    labels: BTreeSet::new(),
                    bounds,
                });
            shape.labels.extend(sample.labels.keys().cloned());
        }
    }

    /// Family names.
    pub fn names(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    /// Whether `family` was exported.
    pub fn contains(&self, family: &str) -> bool {
        self.0.contains_key(family)
    }

    /// Names of the gauge families.
    pub fn gauges(&self) -> impl Iterator<Item = &String> {
        self.0
            .iter()
            .filter(|(_, shape)| shape.kind == Kind::Gauge)
            .map(|(name, _)| name)
    }
}

/// What a metrics difference is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricCheck {
    /// Only the right side exports the family.
    FamilyMissingOnLeft,
    /// Only the left side exports the family.
    FamilyMissingOnRight,
    /// The family differs in type, label names or bucket bounds.
    FamilyShape,
    /// A counter or histogram count moved by different amounts.
    Delta,
    /// A histogram sum moved on one side only.
    SumPresence,
    /// A gauge ended a scenario away from its value at the start.
    GaugeNotRestored,
}

impl MetricCheck {
    /// The name used in reports and the allowlist.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FamilyMissingOnLeft => "family_missing_on_left",
            Self::FamilyMissingOnRight => "family_missing_on_right",
            Self::FamilyShape => "family_shape",
            Self::Delta => "delta",
            Self::SumPresence => "sum_presence",
            Self::GaugeNotRestored => "gauge_not_restored",
        }
    }

    /// Whether the check is about a family over the whole run rather than
    /// a scenario.
    pub fn is_family_level(self) -> bool {
        matches!(
            self,
            Self::FamilyMissingOnLeft | Self::FamilyMissingOnRight | Self::FamilyShape
        )
    }
}

/// One metrics difference.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MetricDifference {
    /// What differs.
    pub check: MetricCheck,
    /// Family name.
    pub family: String,
    /// Labels of the series; empty for family checks.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub series: Labels,
    /// Side of a gauge that was not restored.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub side: Option<Side>,
    /// Left value: the shape, delta or sum presence, or a gauge's baseline and end.
    pub left: Option<Value>,
    /// Right value, like `left`.
    pub right: Option<Value>,
}

/// A number as JSON, integral when it has no fraction.
fn number(value: f64) -> Value {
    if value.fract() == 0.0 && value.abs() < 9.0e15 {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "integral and within the exact range of f64"
        )]
        let integral = value as i64;
        Value::from(integral)
    } else {
        Value::from(value)
    }
}

fn shape_value(shape: &FamilyShape) -> Value {
    serde_json::to_value(shape).unwrap_or(Value::Null)
}

/// Compare the families each side exported during a run.
pub fn compare_families(left: &Families, right: &Families) -> Vec<MetricDifference> {
    let names: BTreeSet<&String> = left.names().chain(right.names()).collect();
    let mut differences = Vec::new();
    for name in names {
        let difference = match (left.0.get(name), right.0.get(name)) {
            (Some(shape), None) => Some((MetricCheck::FamilyMissingOnRight, Some(shape), None)),
            (None, Some(shape)) => Some((MetricCheck::FamilyMissingOnLeft, None, Some(shape))),
            (Some(left), Some(right)) if !left.same_as(right) => {
                Some((MetricCheck::FamilyShape, Some(left), Some(right)))
            }
            _ => None,
        };
        if let Some((check, left, right)) = difference {
            differences.push(MetricDifference {
                check,
                family: name.clone(),
                series: Labels::new(),
                side: None,
                left: left.map(shape_value),
                right: right.map(shape_value),
            });
        }
    }
    differences
}

/// The snapshots of one side at the start and end of a scenario.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Window {
    /// Before the scenario.
    pub start: Snapshot,
    /// After the scenario settled.
    pub end: Snapshot,
}

impl Window {
    fn moved(&self, key: &SeriesKey) -> (f64, Option<f64>) {
        let start = self.start.get(key);
        let end = self.end.get(key);
        let amount = end.map_or(0.0, SampleValue::amount) - start.map_or(0.0, SampleValue::amount);
        let sum = end
            .and_then(SampleValue::sum)
            .map(|sum| sum - start.and_then(SampleValue::sum).unwrap_or(0.0));
        (amount, sum)
    }

    fn keys(&self) -> impl Iterator<Item = &SeriesKey> {
        self.start.0.keys().chain(self.end.0.keys())
    }

    /// Whether every series of the `gauges` families ended where it started.
    pub fn restored(&self, gauges: &BTreeSet<String>) -> bool {
        self.keys()
            .filter(|key| gauges.contains(&key.family))
            .all(|key| {
                let start = self.start.get(key).map_or(0.0, SampleValue::amount);
                let end = self.end.get(key).map_or(0.0, SampleValue::amount);
                (end - start).abs() <= EPSILON
            })
    }

    fn kind(&self, key: &SeriesKey) -> Option<Kind> {
        self.end
            .get(key)
            .or_else(|| self.start.get(key))
            .map(SampleValue::kind)
    }
}

/// Compare one scenario over the families both sides export with the same
/// shape: equal counter and histogram count deltas, sums that move on both
/// sides or neither, and gauges back at their baseline on each side.
pub fn compare_window(
    comparable: &BTreeSet<String>,
    left: &Window,
    right: &Window,
) -> Vec<MetricDifference> {
    let keys: BTreeSet<&SeriesKey> = left
        .keys()
        .chain(right.keys())
        .filter(|key| comparable.contains(&key.family))
        .collect();
    let mut differences = Vec::new();
    for key in keys {
        let kind = left.kind(key).or_else(|| right.kind(key));
        if kind == Some(Kind::Gauge) {
            for (side, window) in [(Side::Left, left), (Side::Right, right)] {
                let baseline = window.start.get(key).map_or(0.0, SampleValue::amount);
                let end = window.end.get(key).map_or(0.0, SampleValue::amount);
                if (end - baseline).abs() > EPSILON {
                    let value =
                        serde_json::json!({"baseline": number(baseline), "end": number(end)});
                    let (left, right) = match side {
                        Side::Left => (Some(value), None),
                        Side::Right => (None, Some(value)),
                    };
                    differences.push(MetricDifference {
                        check: MetricCheck::GaugeNotRestored,
                        family: key.family.clone(),
                        series: key.labels.clone(),
                        side: Some(side),
                        left,
                        right,
                    });
                }
            }
            continue;
        }
        let (left_amount, left_sum) = left.moved(key);
        let (right_amount, right_sum) = right.moved(key);
        if (left_amount - right_amount).abs() > EPSILON {
            differences.push(MetricDifference {
                check: MetricCheck::Delta,
                family: key.family.clone(),
                series: key.labels.clone(),
                side: None,
                left: Some(number(left_amount)),
                right: Some(number(right_amount)),
            });
            continue;
        }
        let present = |sum: Option<f64>| sum.is_some_and(|sum| sum.abs() > EPSILON);
        if kind == Some(Kind::Histogram) && present(left_sum) != present(right_sum) {
            differences.push(MetricDifference {
                check: MetricCheck::SumPresence,
                family: key.family.clone(),
                series: key.labels.clone(),
                side: None,
                left: Some(Value::Bool(present(left_sum))),
                right: Some(Value::Bool(present(right_sum))),
            });
        }
    }
    differences
}

/// The families both sides export with the same shape.
pub fn comparable(left: &Families, right: &Families) -> BTreeSet<String> {
    left.0
        .iter()
        .filter(|(name, shape)| right.0.get(*name).is_some_and(|other| shape.same_as(other)))
        .map(|(name, _)| name.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde_json::json;

    use crate::metrics::{
        Families, Labels, MetricCheck, Sample, SampleValue, Snapshot, Window, comparable,
        compare_families, compare_window,
    };
    use crate::runner::Side;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn sample(family: &str, pairs: &[(&str, &str)], value: SampleValue) -> Sample {
        Sample {
            family: family.to_owned(),
            labels: labels(pairs),
            value,
        }
    }

    fn histogram(count: f64, sum: f64) -> SampleValue {
        SampleValue::Histogram {
            count,
            sum,
            bounds: vec![0.1, 0.2],
        }
    }

    fn snapshot(samples: &[Sample]) -> Snapshot {
        let mut snapshot = Snapshot::default();
        snapshot.add(samples);
        snapshot
    }

    #[test]
    fn families_compare_by_type_labels_and_bounds() {
        let mut left = Families::default();
        left.add(&[
            sample("same", &[("a", "1")], SampleValue::Counter(1.0)),
            sample("same", &[("b", "1")], SampleValue::Counter(1.0)),
            sample("left_only", &[], SampleValue::Gauge(1.0)),
            sample("typed", &[], SampleValue::Counter(1.0)),
            sample("labeled", &[("route", "/")], SampleValue::Counter(1.0)),
            sample("bucketed", &[], histogram(1.0, 1.0)),
        ]);
        let mut right = Families::default();
        right.add(&[
            sample("same", &[("a", "2"), ("b", "2")], SampleValue::Counter(3.0)),
            sample("right_only", &[], SampleValue::Gauge(1.0)),
            sample("typed", &[], SampleValue::Gauge(1.0)),
            sample("labeled", &[("path", "/")], SampleValue::Counter(1.0)),
            sample(
                "bucketed",
                &[],
                SampleValue::Histogram {
                    count: 1.0,
                    sum: 1.0,
                    bounds: vec![0.1, 0.3],
                },
            ),
        ]);
        let differences = compare_families(&left, &right);
        let found: Vec<(&str, MetricCheck)> = differences
            .iter()
            .map(|d| (d.family.as_str(), d.check))
            .collect();
        assert_eq!(
            found,
            [
                ("bucketed", MetricCheck::FamilyShape),
                ("labeled", MetricCheck::FamilyShape),
                ("left_only", MetricCheck::FamilyMissingOnRight),
                ("right_only", MetricCheck::FamilyMissingOnLeft),
                ("typed", MetricCheck::FamilyShape),
            ]
        );
        assert_eq!(
            differences[1].left,
            Some(json!({"kind": "counter", "labels": ["route"]}))
        );
        assert_eq!(
            comparable(&left, &right),
            BTreeSet::from(["same".to_owned()])
        );
    }

    #[test]
    fn deltas_sums_and_gauges() {
        let comparable: BTreeSet<String> = ["requests", "duration", "in_flight", "untouched"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let left = Window {
            start: snapshot(&[
                sample("requests", &[("s", "200")], SampleValue::Counter(5.0)),
                sample("duration", &[], histogram(2.0, 0.5)),
                sample("in_flight", &[], SampleValue::Gauge(0.0)),
                sample("untouched", &[], SampleValue::Counter(7.0)),
                sample("other", &[], SampleValue::Counter(1.0)),
            ]),
            end: snapshot(&[
                sample("requests", &[("s", "200")], SampleValue::Counter(6.0)),
                sample("requests", &[("s", "404")], SampleValue::Counter(1.0)),
                sample("duration", &[], histogram(4.0, 0.9)),
                sample("in_flight", &[], SampleValue::Gauge(0.0)),
                sample("untouched", &[], SampleValue::Counter(7.0)),
                sample("other", &[], SampleValue::Counter(9.0)),
            ]),
        };
        let right = Window {
            start: snapshot(&[sample("untouched", &[], SampleValue::Counter(1.0))]),
            end: snapshot(&[
                sample("requests", &[("s", "200")], SampleValue::Counter(1.0)),
                sample("requests", &[("s", "405")], SampleValue::Counter(1.0)),
                sample("duration", &[], histogram(2.0, 0.0)),
                sample("in_flight", &[], SampleValue::Gauge(1.0)),
                sample("untouched", &[], SampleValue::Counter(1.0)),
            ]),
        };
        let differences = compare_window(&comparable, &left, &right);
        let found: Vec<_> = differences
            .iter()
            .map(|d| {
                (
                    d.check,
                    d.family.as_str(),
                    d.series.clone(),
                    d.side,
                    d.left.clone(),
                    d.right.clone(),
                )
            })
            .collect();
        assert_eq!(
            found,
            [
                (
                    MetricCheck::SumPresence,
                    "duration",
                    labels(&[]),
                    None,
                    Some(json!(true)),
                    Some(json!(false))
                ),
                (
                    MetricCheck::GaugeNotRestored,
                    "in_flight",
                    labels(&[]),
                    Some(Side::Right),
                    None,
                    Some(json!({"baseline": 0, "end": 1}))
                ),
                (
                    MetricCheck::Delta,
                    "requests",
                    labels(&[("s", "404")]),
                    None,
                    Some(json!(1)),
                    Some(json!(0))
                ),
                (
                    MetricCheck::Delta,
                    "requests",
                    labels(&[("s", "405")]),
                    None,
                    Some(json!(0)),
                    Some(json!(1))
                ),
            ]
        );
    }

    #[test]
    fn windows_are_restored_when_their_gauges_return() {
        let gauges = BTreeSet::from(["active_workers".to_owned()]);
        let mut window = Window {
            start: snapshot(&[sample("active_workers", &[], SampleValue::Gauge(0.0))]),
            end: snapshot(&[
                sample("active_workers", &[], SampleValue::Gauge(1.0)),
                sample("go_goroutines", &[], SampleValue::Gauge(40.0)),
            ]),
        };
        assert!(!window.restored(&gauges));
        assert!(window.restored(&BTreeSet::new()));
        window.end = snapshot(&[sample("active_workers", &[], SampleValue::Gauge(0.0))]);
        assert!(window.restored(&gauges));
        let appeared = Window {
            start: Snapshot::default(),
            end: snapshot(&[sample(
                "active_workers",
                &[("q", "a")],
                SampleValue::Gauge(2.0),
            )]),
        };
        assert!(
            !appeared.restored(&gauges),
            "a missing series starts at zero"
        );
    }

    #[test]
    fn polls_are_discounted_from_the_request_families() {
        let polled = [
            ("method", "GET"),
            ("path", "/v1/batches/{batch_id}"),
            ("status", "200"),
        ];
        let mut snapshot = snapshot(&[
            sample("http_requests_total", &polled, SampleValue::Counter(9.0)),
            sample(
                "http_request_duration_seconds",
                &polled,
                histogram(9.0, 1.0),
            ),
            sample(
                "http_requests_total",
                &[("status", "200")],
                SampleValue::Counter(9.0),
            ),
        ]);
        snapshot.discount_poll(200, 4);
        snapshot.discount_poll(404, 4);
        assert_eq!(
            snapshot,
            self::snapshot(&[
                sample("http_requests_total", &polled, SampleValue::Counter(5.0)),
                sample(
                    "http_request_duration_seconds",
                    &polled,
                    histogram(5.0, 1.0)
                ),
                sample(
                    "http_requests_total",
                    &[("status", "200")],
                    SampleValue::Counter(9.0)
                ),
            ])
        );
    }

    #[test]
    fn snapshots_sum_processes() {
        let mut snapshot = Snapshot::default();
        snapshot.add(&[sample("ops", &[("c", "api")], SampleValue::Counter(2.0))]);
        snapshot.add(&[
            sample("ops", &[("c", "api")], SampleValue::Counter(3.0)),
            sample("hist", &[], histogram(1.0, 0.25)),
        ]);
        snapshot.add(&[sample("hist", &[], histogram(2.0, 0.5))]);
        assert_eq!(
            snapshot,
            self::snapshot(&[
                sample("ops", &[("c", "api")], SampleValue::Counter(5.0)),
                sample("hist", &[], histogram(3.0, 0.75)),
            ])
        );
    }
}
