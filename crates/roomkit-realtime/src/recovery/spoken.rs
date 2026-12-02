//! A model may end an utterance with a tool call on a sentence of its own.
pub(super) struct Spoken<'a> {
    pub(super) name: &'a str,
    pub(super) arguments: &'a str,
    pub(super) speech: &'a str,
}

pub(super) fn recognize(text: &str) -> Option<Spoken<'_>> {
    let end = text.trim_end();
    let end = end.strip_suffix(['.', '!', '?', '。']).unwrap_or(end);
    let body = end.strip_suffix('}')?;
    let start = opening_brace(body)?;
    let before = body.get(..start)?.trim_end();
    let marker = before.trim_end_matches(word);
    let name = before.strip_prefix(marker)?;
    let speech = marker.strip_suffix("call:")?;
    if name.is_empty() || !sentence_boundary(speech) {
        return None;
    }
    Some(Spoken {
        name,
        arguments: body.get(start + 1..)?,
        speech: speech.trim(),
    })
}

fn word(c: char) -> bool {
    c == '_' || c.is_alphanumeric()
}

fn opening_brace(body: &str) -> Option<usize> {
    let mut nested = false;
    for (index, c) in body.char_indices().rev() {
        match (c, nested) {
            ('{', false) => return Some(index),
            ('}', true) => return None,
            ('}', false) => nested = true,
            ('{', true) => nested = false,
            _ => {}
        }
    }
    None
}

fn sentence_boundary(speech: &str) -> bool {
    let line = speech.rsplit('\n').next().unwrap_or(speech);
    if line.trim_matches([' ', '\t']).is_empty() || line.ends_with(['。', '！', '？']) {
        return true;
    }
    let sentence = line.trim_end_matches([' ', '\t', '\u{00a0}']);
    sentence.len() < line.len()
        && sentence
            .strip_suffix(['"', '\'', '»', '”', '’', ')'])
            .unwrap_or(sentence)
            .ends_with(['.', '!', '?', '…'])
}
