use std::collections::BTreeMap;
use std::io::BufRead;

use serde::{Deserialize, Serialize};

const WINDOW_MS: u64 = 60_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Event {
    pub occurred_at_ms: u64,
    pub tenant: String,
    pub metric: String,
    pub value: f64,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SeriesKey {
    window_start_ms: u64,
    tenant: String,
    metric: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Aggregate {
    pub window_start_ms: u64,
    pub tenant: String,
    pub metric: String,
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

impl Aggregate {
    pub fn mean(&self) -> f64 {
        self.sum / self.count as f64
    }
}

#[derive(Debug, PartialEq)]
pub enum IngestError {
    InvalidJson { line: usize, message: String },
    InputRead { line: usize, message: String },
    EmptyLabel { field: &'static str },
    NonFiniteValue,
    TooManySeries { limit: usize },
    CountOverflow,
    SumOverflow,
}

impl std::fmt::Display for IngestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidJson { line, message } => {
                write!(f, "line {line}: invalid JSON: {message}")
            }
            Self::InputRead { line, message } => {
                write!(f, "line {line}: input error: {message}")
            }
            Self::EmptyLabel { field } => write!(f, "{field} must not be blank"),
            Self::NonFiniteValue => write!(f, "value must be finite"),
            Self::TooManySeries { limit } => {
                write!(f, "series limit of {limit} would be exceeded")
            }
            Self::CountOverflow => write!(f, "aggregate count overflow"),
            Self::SumOverflow => write!(f, "aggregate sum is not finite"),
        }
    }
}

impl std::error::Error for IngestError {}

pub struct Aggregator {
    max_series: usize,
    series: BTreeMap<SeriesKey, Aggregate>,
}

impl Aggregator {
    pub fn new(max_series: usize) -> Self {
        Self {
            max_series,
            series: BTreeMap::new(),
        }
    }

    pub fn push(&mut self, event: Event) -> Result<(), IngestError> {
        if event.tenant.trim().is_empty() {
            return Err(IngestError::EmptyLabel { field: "tenant" });
        }
        if event.metric.trim().is_empty() {
            return Err(IngestError::EmptyLabel { field: "metric" });
        }
        if !event.value.is_finite() {
            return Err(IngestError::NonFiniteValue);
        }

        let key = SeriesKey {
            window_start_ms: event.occurred_at_ms / WINDOW_MS * WINDOW_MS,
            tenant: event.tenant,
            metric: event.metric,
        };

        if !self.series.contains_key(&key) && self.series.len() >= self.max_series {
            return Err(IngestError::TooManySeries {
                limit: self.max_series,
            });
        }

        if let Some(aggregate) = self.series.get_mut(&key) {
            let count = aggregate
                .count
                .checked_add(1)
                .ok_or(IngestError::CountOverflow)?;
            let sum = aggregate.sum + event.value;
            if !sum.is_finite() {
                return Err(IngestError::SumOverflow);
            }
            aggregate.count = count;
            aggregate.sum = sum;
            aggregate.min = aggregate.min.min(event.value);
            aggregate.max = aggregate.max.max(event.value);
        } else {
            self.series.insert(
                key.clone(),
                Aggregate {
                    window_start_ms: key.window_start_ms,
                    tenant: key.tenant,
                    metric: key.metric,
                    count: 1,
                    sum: event.value,
                    min: event.value,
                    max: event.value,
                },
            );
        }

        Ok(())
    }

    pub fn finish(self) -> Vec<Aggregate> {
        self.series.into_values().collect()
    }
}

pub fn ingest<R: BufRead>(reader: R, max_series: usize) -> Result<Vec<Aggregate>, IngestError> {
    let mut aggregator = Aggregator::new(max_series);

    for (index, line) in reader.lines().enumerate() {
        let line_number = index + 1;
        let line = line.map_err(|error| IngestError::InputRead {
            line: line_number,
            message: error.to_string(),
        })?;
        if line.trim().is_empty() {
            continue;
        }

        let event =
            serde_json::from_str::<Event>(&line).map_err(|error| IngestError::InvalidJson {
                line: line_number,
                message: error.to_string(),
            })?;
        aggregator.push(event)?;
    }

    Ok(aggregator.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(tenant: &str, metric: &str, timestamp: u64, value: f64) -> Event {
        Event {
            occurred_at_ms: timestamp,
            tenant: tenant.into(),
            metric: metric.into(),
            value,
        }
    }

    #[test]
    fn combines_events_in_the_same_minute_and_sorts_output() {
        let input = concat!(
            "{\"occurred_at_ms\":72000,\"tenant\":\"payments\",\"metric\":\"latency\",\"value\":90.0}\n",
            "{\"occurred_at_ms\":61000,\"tenant\":\"payments\",\"metric\":\"latency\",\"value\":70.0}\n",
            "{\"occurred_at_ms\":121000,\"tenant\":\"search\",\"metric\":\"latency\",\"value\":40.0}\n"
        );

        let rows = ingest(input.as_bytes(), 10).expect("valid fixture");

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].window_start_ms, 60_000);
        assert_eq!(rows[0].count, 2);
        assert_eq!(rows[0].sum, 160.0);
        assert_eq!(rows[0].mean(), 80.0);
        assert_eq!(rows[1].tenant, "search");
    }

    #[test]
    fn rejects_invalid_json_with_a_line_number() {
        let error = ingest(b"{broken}\n".as_slice(), 10).expect_err("must reject input");
        assert!(matches!(error, IngestError::InvalidJson { line: 1, .. }));
    }

    #[test]
    fn rejects_non_finite_values_and_blank_labels() {
        let mut aggregator = Aggregator::new(2);
        assert_eq!(
            aggregator.push(event("tenant", "metric", 0, f64::NAN)),
            Err(IngestError::NonFiniteValue)
        );
        assert_eq!(
            aggregator.push(event(" ", "metric", 0, 1.0)),
            Err(IngestError::EmptyLabel { field: "tenant" })
        );
    }

    #[test]
    fn enforces_the_series_limit_without_partial_insert() {
        let mut aggregator = Aggregator::new(1);
        aggregator.push(event("a", "cpu", 0, 1.0)).unwrap();

        assert_eq!(
            aggregator.push(event("b", "cpu", 0, 2.0)),
            Err(IngestError::TooManySeries { limit: 1 })
        );
        assert_eq!(aggregator.finish().len(), 1);
    }

    #[test]
    fn rejects_a_sum_that_becomes_non_finite() {
        let mut aggregator = Aggregator::new(1);
        aggregator.push(event("a", "cpu", 0, f64::MAX)).unwrap();

        assert_eq!(
            aggregator.push(event("a", "cpu", 1, f64::MAX)),
            Err(IngestError::SumOverflow)
        );
    }
}
