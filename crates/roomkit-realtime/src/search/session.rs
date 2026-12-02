//! Session declarations combine configured tools with the room's live orchestration registry.
use super::{Catalogue, Entry, HashSet, Inner, Value, lock, name};

/// A configuration keeps its base on the session and advertises the current registry to the provider.
pub(crate) struct Candidate {
    pub(crate) base: Catalogue,
    pub(crate) effective: Catalogue,
}

impl Inner {
    pub(crate) fn candidate(&self, entry: &Entry, mut tools: Vec<Value>) -> Candidate {
        let mut always = HashSet::new();
        let pipeline = lock(&self.pipeline).clone();
        if let Some(pipeline) = pipeline {
            always.insert(crate::pipeline::HANDOFF.to_string());
            tools.retain(|tool| {
                let accepted = pipeline.admits_declaration(tool);
                if !accepted {
                    tracing::warn!(
                        tool = name(tool),
                        "omitting a different definition of a pipeline tool"
                    );
                }
                accepted
            });
        }
        let strategy = self.strategy_declarations(&entry.session.room_id);
        let strategy_names: HashSet<_> = strategy
            .iter()
            .filter_map(name)
            .map(str::to_owned)
            .collect();
        tools.retain(|tool| !name(tool).is_some_and(|n| strategy_names.contains(n)));
        if let Some(human) = &self.human {
            always.extend(human.definitions.iter().filter_map(name).map(str::to_owned));
            tools.extend(human.definitions.iter().cloned());
        }
        if let Some(backend) = &self.backend {
            let reserved = backend.served_names();
            tools.retain(|tool| {
                let conflict = name(tool).is_some_and(|n| reserved.contains(n));
                if conflict {
                    tracing::warn!(
                        tool = name(tool),
                        "a tool served by the reasoning backend was omitted"
                    );
                }
                !conflict
            });
        }
        let catalogue = lock(&entry.tools);
        let skills = catalogue
            .skills
            .clone()
            .or_else(|| self.skills.as_ref().map(crate::skills::Support::session));
        let base = catalogue.replaced(
            tools,
            &lock(&self.options),
            !self.provider.supports_mid_session_reconfigure(),
            skills,
            always,
        );
        let effective = self.with_strategy(base.clone(), strategy);
        if let Some(human) = &self.human {
            human.warn_unoffered(&effective.tools, &self.id);
        }
        Candidate { base, effective }
    }
    /// Resolve the room registry when a tool is called, even if the provider still
    /// has the declarations from an earlier connect or reconfiguration.
    pub(crate) fn session_catalogue(&self, entry: &Entry) -> Catalogue {
        let base = lock(&entry.tools).clone();
        self.with_strategy(base, self.strategy_declarations(&entry.session.room_id))
    }

    fn with_strategy(&self, mut catalogue: Catalogue, strategy: Vec<Value>) -> Catalogue {
        if strategy.is_empty() {
            return catalogue;
        }
        let mut seen: HashSet<_> = catalogue
            .tools
            .iter()
            .filter_map(name)
            .map(str::to_owned)
            .collect();
        let at = catalogue
            .tools
            .iter()
            .position(|tool| {
                name(tool).is_some_and(|n| self.human.as_ref().is_some_and(|h| h.declares(n)))
            })
            .unwrap_or(catalogue.tools.len());
        let live = strategy.into_iter().filter(|tool| {
            let Some(n) = name(tool) else {
                return false;
            };
            catalogue.pinned.insert(n.to_owned());
            seen.insert(n.to_owned())
        });
        catalogue.tools.splice(at..at, live);
        catalogue
    }
}
