//! Turn one detector observation into category appearances.
use super::{ChannelError, FilterContext, FilterEvent, Metadata, VideoDetectionEvent};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

struct Hit<'a> {
    label: &'a str,
    confidence: f64,
    pixels: [u32; 4],
}

impl<'a> Hit<'a> {
    fn read(object: &'a Metadata) -> Result<Self, ChannelError> {
        let label = object
            .get("label")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or("expected a nonempty object label")?;
        let confidence = object
            .get("confidence")
            .and_then(Value::as_f64)
            .filter(|value| (0.0..=1.0).contains(value))
            .ok_or("expected an object confidence between 0 and 1")?;
        let pixels: [u32; 4] =
            serde_json::from_value(object.get("box").ok_or("missing object box")?.clone())?;
        if pixels[0] > pixels[2] || pixels[1] > pixels[3] {
            return Err("expected an ordered pixel box [left, top, right, bottom]".into());
        }
        Ok(Self {
            label,
            confidence,
            pixels,
        })
    }

    fn event(self, frame_sequence: u64) -> FilterEvent {
        let mut data = VideoDetectionEvent::new("object".into());
        data.labels.push(self.label.to_owned());
        data.confidence = self.confidence;
        data.metadata.insert("box".into(), json!(self.pixels));
        data.frame_sequence = frame_sequence;
        FilterEvent {
            kind: data.kind.clone(),
            data: Some(data),
        }
    }
}

impl FilterContext {
    /// Publish a successful object observation, including an empty one.
    /// Pass the previous labels of this detector in this session. Skipped
    /// frames do not call this method. The strongest box per new category
    /// wins, with ties resolved in input order.
    ///
    /// # Errors
    /// A detection lacks a label, a probability or an ordered pixel box.
    /// A rejected observation leaves the context unchanged.
    pub fn report_objects(
        &mut self,
        frame_sequence: u64,
        detections: &[Metadata],
        previous_labels: &HashSet<String>,
    ) -> Result<(), ChannelError> {
        let mut best = BTreeMap::<&str, Hit<'_>>::new();
        for item in detections {
            let hit = Hit::read(item)?;
            if best
                .get(hit.label)
                .is_none_or(|old| hit.confidence > old.confidence)
            {
                best.insert(hit.label, hit);
            }
        }
        self.labels_detected = best.keys().copied().map(str::to_owned).collect();
        self.metadata.insert("detections".into(), json!(detections));
        for (label, hit) in best {
            if !previous_labels.contains(label) {
                self.events.push(hit.event(frame_sequence));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_observations_do_not_partially_replace_a_view() {
        let mut context = FilterContext::default();
        let mut item = Metadata::new();
        item.insert("label".into(), json!("person"));
        item.insert("confidence".into(), json!(0.9));
        item.insert("box".into(), json!([1, 2, 3, 4]));
        let previous = HashSet::from(["car".to_owned()]);
        context.labels_detected.clone_from(&previous);
        for (key, value) in [
            ("label", json!("")),
            ("confidence", json!(1.1)),
            ("box", json!([3, 2, 1, 4])),
        ] {
            let mut bad = item.clone();
            bad.insert(key.to_owned(), value);
            assert!(
                context
                    .report_objects(3, &[item.clone(), bad], &previous)
                    .is_err()
            );
            assert!(context.events.is_empty());
            assert!(context.metadata.is_empty());
            assert_eq!(context.labels_detected, previous);
        }
    }
}
