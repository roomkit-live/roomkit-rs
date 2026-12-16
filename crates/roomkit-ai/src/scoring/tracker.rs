//! Reports over observations kept by the owner.
use roomkit::{
    ConversationStore, StoreError,
    model::{Observation, RoomId},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// Summary of a single dimension in the selected window.
#[derive(Clone, Debug, PartialEq)]
pub struct DimensionReport {
    /// Dimension name without the score prefix.
    pub dimension: String,
    /// Mean score.
    pub avg: f64,
    /// Number of observations.
    pub count: usize,
    /// Lowest score.
    pub min: f64,
    /// Highest score.
    pub max: f64,
}

/// Scores and feedback in a single room.
#[derive(Clone, Debug, PartialEq)]
pub struct QualityReport {
    /// Room being evaluated.
    pub room_id: RoomId,
    /// Mean across individual scores.
    pub avg: f64,
    /// Number of scores.
    pub count: usize,
    /// Change in mean between the first and second halves, zero below four scores.
    pub trend: f64,
    /// Breakdown by dimension.
    pub dimensions: BTreeMap<String, DimensionReport>,
    /// Lowest mean, or empty without scores.
    pub worst_dimension: String,
    /// Highest mean, or empty without scores.
    pub best_dimension: String,
    /// Number of feedback observations.
    pub feedback_count: usize,
    /// Mean of feedback only.
    pub feedback_avg: f64,
}

impl QualityReport {
    /// Set the aggregate scores with no dimension or feedback data.
    pub fn new(room_id: RoomId, avg: f64, count: usize, trend: f64) -> Self {
        Self {
            room_id,
            avg,
            count,
            trend,
            dimensions: BTreeMap::new(),
            worst_dimension: String::new(),
            best_dimension: String::new(),
            feedback_count: 0,
            feedback_avg: 0.0,
        }
    }
}

/// Limit a single room report by age.
#[derive(Default, Debug, Clone, Copy)]
pub struct ReportOptions {
    /// Include all observations when absent or zero.
    pub window_hours: Option<f64>,
}

/// Apply the same age limit to a group of rooms.
#[derive(Default, Debug, Clone, Copy)]
pub struct ReportMultiOptions {
    /// Include all observations when absent or zero.
    pub window_hours: Option<f64>,
}

/// Read the room owner's scores without re-evaluating any turns.
#[derive(Debug)]
pub struct QualityTracker<S> {
    store: Arc<S>,
}

impl<S: ConversationStore> QualityTracker<S> {
    /// Track observations on the given store.
    pub fn new(store: Arc<S>) -> Self {
        Self { store }
    }

    /// Aggregate all observations or only the last specified hours.
    ///
    /// # Errors
    /// Returns an invalid time window or a failed store read.
    pub async fn report(
        &self,
        room_id: &RoomId,
        options: ReportOptions,
    ) -> Result<QualityReport, StoreError> {
        let observations = self.store.list_observations(room_id).await?;
        let now = SystemEnvironment.now();
        let limit = options
            .window_hours
            .filter(|h| *h != 0.0)
            .map(|hours| {
                Duration::try_from_secs_f64(hours.abs() * 3600.0)
                    .map(|duration| (hours, duration))
                    .map_err(|_| StoreError::Value("invalid observation window".into()))
            })
            .transpose()?;
        let rows = observations.iter().filter(|row| {
            let Some((hours, window)) = limit else {
                return true;
            };
            if hours < 0.0 {
                row.created_at
                    .duration_since(now)
                    .is_some_and(|d| d >= window)
            } else {
                now.duration_since(row.created_at)
                    .is_none_or(|d| d <= window)
            }
        });
        Ok(summarize(room_id, rows))
    }

    /// Aggregate each requested room independently.
    ///
    /// # Errors
    /// Returns an invalid time window or the first failed store read.
    pub async fn report_multi(
        &self,
        room_ids: &[RoomId],
        options: ReportMultiOptions,
    ) -> Result<BTreeMap<RoomId, QualityReport>, StoreError> {
        let mut reports = BTreeMap::new();
        for id in room_ids {
            reports.insert(
                id.clone(),
                self.report(
                    id,
                    ReportOptions {
                        window_hours: options.window_hours,
                    },
                )
                .await?,
            );
        }
        Ok(reports)
    }
}

fn summarize<'a>(room: &RoomId, rows: impl Iterator<Item = &'a Observation>) -> QualityReport {
    let mut scores = Vec::new();
    let mut feedback = Vec::new();
    let mut groups = BTreeMap::<&str, Vec<f64>>::new();
    let mut order = Vec::new();
    for row in rows {
        let Some(category) = &row.category else {
            continue;
        };
        let value = row.confidence.value();
        if category.starts_with("score:") {
            let label = row
                .metadata
                .get("dimension")
                .and_then(|d| d.as_str())
                .unwrap_or(category);
            let name = label.strip_prefix("score:").unwrap_or(label);
            groups
                .entry(name)
                .or_insert_with(|| {
                    order.push(name);
                    Vec::new()
                })
                .push(value);
            scores.push(value);
        } else if category.starts_with("feedback:") {
            feedback.push(value);
        }
    }
    let dimensions: BTreeMap<_, _> = groups
        .into_iter()
        .map(|(name, values)| (name.to_owned(), breakdown(name, &values)))
        .collect();
    // Python resolves ties by the first dimension encountered.
    let rating = |name: &str| dimensions.get(name).map_or(0.0, |report| report.avg);
    let cmp = |a: &&str, b: &&str| rating(a).total_cmp(&rating(b));
    let worst = order.iter().copied().min_by(cmp).unwrap_or_default();
    let best = order
        .iter()
        .copied()
        .min_by(|a, b| cmp(b, a))
        .unwrap_or_default();
    let (early, late) = scores.split_at(scores.len() / 2);
    QualityReport {
        room_id: room.clone(),
        avg: rounded(mean(&scores)),
        count: scores.len(),
        trend: if scores.len() >= 4 {
            rounded(mean(late) - mean(early))
        } else {
            0.0
        },
        dimensions,
        worst_dimension: worst.to_owned(),
        best_dimension: best.to_owned(),
        feedback_count: feedback.len(),
        feedback_avg: rounded(mean(&feedback)),
    }
}

fn breakdown(name: &str, values: &[f64]) -> DimensionReport {
    DimensionReport {
        dimension: name.to_owned(),
        count: values.len(),
        avg: rounded(mean(values)),
        min: rounded(values.iter().copied().fold(1.0, f64::min)),
        max: rounded(values.iter().copied().fold(0.0, f64::max)),
    }
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    // Match Python's compensated sum before rounding the report to three places.
    let mut total = 0.0_f64;
    let mut correction = 0.0;
    let mut count = 0.0;
    for &value in values {
        let next = total + value;
        correction += if total.abs() >= value.abs() {
            (total - next) + value
        } else {
            (value - next) + total
        };
        total = next;
        count += 1.0;
    }
    (total + correction) / count
}

fn rounded(value: f64) -> f64 {
    // Decimal formatting rounds the original binary value, as Python round(x, 3) does.
    format!("{value:.3}").parse().unwrap_or(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use roomkit::{
        HookError, InMemoryStore,
        model::{Confidence, Room, Timestamp},
    };

    #[test]
    fn reports_round_the_compensated_mean() {
        assert_eq!(
            format!("{:.3}", rounded(mean(&[0.1, 0.1, 0.95, 0.2]))),
            "0.338"
        );
    }

    #[tokio::test]
    async fn invalid_windows_are_rejected() -> Result<(), HookError> {
        let tracker = QualityTracker::new(Arc::new(InMemoryStore::new()));
        let room = RoomId::new("room")?;
        for hours in [f64::NAN, f64::INFINITY] {
            assert!(matches!(
                tracker
                    .report(
                        &room,
                        ReportOptions {
                            window_hours: Some(hours)
                        }
                    )
                    .await,
                Err(StoreError::Value(_))
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn reports_filter_by_age_and_keep_feedback_separate() -> Result<(), HookError> {
        let store = Arc::new(InMemoryStore::new());
        let room = RoomId::new("room")?;
        let other = RoomId::new("empty")?;
        store.create_room(Room::new(room.clone())).await?;
        for (label, value) in [
            ("score:z", 0.1),
            ("score:z", 0.3),
            ("score:a", 0.7),
            ("score:a", 0.9),
            ("feedback:helpful", 0.6),
            ("other", 0.0),
        ] {
            let mut row = Observation::new(
                SystemEnvironment.new_observation_id(),
                room.clone(),
                None,
                "rating",
            );
            row.category = Some(label.to_owned());
            row.confidence = Confidence::new(value)?;
            if value < 0.2 {
                row.created_at = Timestamp::from_unix_millis(0)?;
            }
            store.add_observation(row).await?;
        }
        let tracker = QualityTracker::new(store);
        let report = tracker.report(&room, ReportOptions::default()).await?;
        assert_eq!(report.count, 4);
        assert_eq!(report.feedback_count, 1);
        assert!((report.feedback_avg - 0.6).abs() < f64::EPSILON);
        assert!((report.avg - 0.5).abs() < f64::EPSILON);
        assert!((report.trend - 0.6).abs() < f64::EPSILON);
        assert_eq!(report.worst_dimension, "z");
        assert_eq!(report.best_dimension, "a");
        assert_eq!(
            report.dimensions.get("a").map(|d| (d.count, d.min, d.max)),
            Some((2, 0.7, 0.9))
        );
        let reports = tracker
            .report_multi(
                &[room.clone(), other.clone()],
                ReportMultiOptions {
                    window_hours: Some(1.0),
                },
            )
            .await?;
        assert_eq!(
            reports.get(&room).map(|r| (r.count, r.trend)),
            Some((3, 0.0))
        );
        assert_eq!(reports.get(&other).map(|r| r.count), Some(0));
        Ok(())
    }
}
