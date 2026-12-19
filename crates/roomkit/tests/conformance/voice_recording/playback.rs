//! RFC §12.3.2. Exercise the public providers on the shared paired-block fixtures.
use super::{Arc, ChannelError, Mutex, Value, field, json, lock};
use roomkit::voice::{
    AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineOptions,
    pipeline::{
        AudioPipelineConfig, DenoisedVadProvider, DenoisedVadProviderOptions, DenoiserProvider,
        PlaybackDenoiserProvider, PlaybackDenoiserProviderOptions, VadEvent, VadEventType,
        VadProvider,
    },
};
use std::collections::VecDeque;

fn frame(sample: i16) -> Result<AudioFrame, ChannelError> {
    Ok(AudioFrame::new(
        sample.to_le_bytes().repeat(320).into(),
        AudioFrameOptions::default(),
    )?)
}
fn stereo(data: Vec<u8>) -> Result<AudioFrame, ChannelError> {
    Ok(AudioFrame::new(
        data.into(),
        AudioFrameOptions {
            channels: 2,
            ..Default::default()
        },
    )?)
}

fn energy(frame: &AudioFrame) -> u64 {
    frame
        .data
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&b| u64::from(i16::from_le_bytes(b).unsigned_abs()).pow(2))
        .sum()
}

fn echo(
    pipeline: &AudioPipeline,
    key: &str,
    reference: &Mutex<Option<AudioFrame>>,
) -> Result<bool, ChannelError> {
    let mut x = 1_u32;
    let mut history = VecDeque::from(vec![frame(0)?; 3]);
    let (mut before, mut after) = (0, 0);
    for i in 0..60 {
        let mut values = Vec::with_capacity(640);
        for _ in 0..640 {
            x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            values.push(i16::try_from(x >> 18)? - 8192);
        }
        let right = values
            .iter()
            .skip(1)
            .step_by(2)
            .flat_map(|s| s.to_le_bytes())
            .collect::<Vec<_>>();
        history.push_back(AudioFrame::new(right.into(), AudioFrameOptions::default())?);
        *lock(reference) = Some(stereo(
            values.into_iter().flat_map(i16::to_le_bytes).collect(),
        )?);
        let input = if i < 57 {
            history.pop_front().ok_or("empty echo history")?
        } else {
            frame(1200 + i - 57)?
        };
        let out = pipeline.process_inbound_stream(key, &input)?.frame;
        if (45..55).contains(&i) {
            before += energy(&input);
            after += energy(&out);
        }
    }
    Ok(after * 10 < before)
}

pub(super) fn run(spec: &Value) -> Result<Value, ChannelError> {
    let reference = Arc::new(Mutex::new(None));
    let current = Arc::clone(&reference);
    let provider = PlaybackDenoiserProvider::new(
        move |_, _| lock(&current).clone(),
        PlaybackDenoiserProviderOptions::default(),
    )?;
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            denoiser: Some(Arc::new(provider)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )?;
    let mut observed = vec![];
    for action in field::<Vec<Value>>(spec, "actions")? {
        let key: String = field(&action, "stream")?;
        let input: String = field(&action, "input")?;
        match input.as_str() {
            "release" => pipeline.release_stream(&key),
            "echo" => observed.push(json!(echo(&pipeline, &key, &reference)?)),
            kind => {
                *lock(&reference) = match kind {
                    "silent" => Some(stereo(vec![0; 1280])?),
                    "missing" => None,
                    "mono" => Some(frame(1)?),
                    _ => return Err("unknown playback input".into()),
                };
                let sample = super::optional(&action, "sample")?.unwrap_or(0);
                let out = pipeline
                    .process_inbound_stream(&key, &frame(sample)?)?
                    .frame;
                let v =
                    i16::from_le_bytes(*out.data.as_chunks::<2>().0.first().ok_or("empty output")?);
                if out.data != frame(v)?.data {
                    return Err("nonconstant delayed microphone".into());
                }
                observed.push(json!(v));
            }
        }
    }
    pipeline.close();
    Ok(json!({"observed":observed}))
}
#[derive(Debug)]
struct Silence;
impl DenoiserProvider for Silence {
    fn name(&self) -> &'static str {
        "silence"
    }
    fn process(&self, _: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        frame(0)
    }
}
#[derive(Debug, Default)]
struct Detector {
    count: Mutex<usize>,
    end_after: Option<usize>,
}
impl VadProvider for Detector {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn process(&self, input: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
        if input.data != frame(0)?.data {
            return Err("detector received recognition audio".into());
        }
        let mut i = lock(&self.count);
        *i += 1;
        let (kind, n) = match (self.end_after, *i) {
            (Some(blocks), i) if i == blocks => (VadEventType::SpeechEnd, 640 * i),
            (None, 4) => (VadEventType::SpeechStart, 640),
            (None, 5) => (VadEventType::SpeechEnd, 1280),
            _ => return Ok(None),
        };
        let mut event = VadEvent::new(kind);
        event.audio_bytes = Some(vec![0; n].into());
        Ok(Some(event))
    }
}

pub(super) fn detection(spec: &Value) -> Result<Value, ChannelError> {
    let mut samples = field::<Vec<i16>>(spec, "samples")?;
    let end_after = super::optional::<usize>(spec, "segment_seconds")?.map(|s| s * 50);
    if let Some(blocks) = end_after {
        samples = samples.repeat(blocks);
    }
    let vad = DenoisedVadProvider::new(
        Arc::new(Detector {
            end_after,
            ..Default::default()
        }),
        Arc::new(Silence),
        DenoisedVadProviderOptions {
            delay_ms: field(spec, "delay_ms")?,
        },
    )?;
    let mut observed = vec![];
    for sample in samples {
        if let Some(audio) = vad
            .process(&frame(sample)?, "speech")?
            .and_then(|e| e.audio_bytes)
        {
            let runs = audio
                .as_chunks::<2>()
                .0
                .chunk_by(|a, b| a == b)
                .map(|r| json!([i16::from_le_bytes(r[0]), r.len()]))
                .collect::<Vec<_>>();
            observed.push(runs);
        }
    }
    vad.close();
    Ok(json!({"observed":observed}))
}
