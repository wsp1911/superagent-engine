//! A instance transaction covers domain state, audit entries and replay receipts.
use crate::{Audit, Receipt, Result, State};
use std::collections::BTreeMap;

pub trait Journal {
    fn lookup(&self, key: &str) -> Result<Option<(String, Receipt)>>;
    fn remember(&mut self, key: &str, fingerprint: &str, receipt: &Receipt) -> Result<()>;
    fn append(&mut self, record: &Audit) -> Result<()>;
}

/// Implementations serialize writers per instance and roll back on any error.
/// An unchanged revision means the transaction performed no domain mutations.
pub trait Store {
    fn transact<T>(
        &mut self,
        instance: &str,
        apply: impl FnOnce(&mut State, &mut dyn Journal) -> Result<T>,
    ) -> Result<T>;
    fn read(&self, instance: &str) -> Result<State>;
    fn audit(&self, instance: &str, after: u64, limit: usize) -> Result<Vec<Audit>>;
}

#[derive(Default)]
struct Log {
    requests: BTreeMap<String, (String, Receipt)>,
    audit: Vec<Audit>,
}
struct Pending<'a> {
    previous: &'a Log,
    writes: Log,
}
impl Journal for Pending<'_> {
    fn lookup(&self, key: &str) -> Result<Option<(String, Receipt)>> {
        Ok(self
            .writes
            .requests
            .get(key)
            .or_else(|| self.previous.requests.get(key))
            .cloned())
    }
    fn remember(&mut self, k: &str, f: &str, r: &Receipt) -> Result<()> {
        self.writes.requests.insert(k.into(), (f.into(), r.clone()));
        Ok(())
    }
    fn append(&mut self, r: &Audit) -> Result<()> {
        self.writes.audit.push(r.clone());
        Ok(())
    }
}

#[derive(Default)]
pub struct MemoryStore(BTreeMap<String, (State, Log)>);
impl Store for MemoryStore {
    fn transact<T>(
        &mut self,
        p: &str,
        apply: impl FnOnce(&mut State, &mut dyn Journal) -> Result<T>,
    ) -> Result<T> {
        let (state, log) = self.0.entry(p.to_owned()).or_default();
        let mut next = state.clone();
        let mut staged = Pending {
            previous: log,
            writes: Log::default(),
        };
        let result = apply(&mut next, &mut staged)?;
        *state = next;
        let mut delta = staged.writes;
        log.requests.append(&mut delta.requests);
        log.audit.append(&mut delta.audit);
        Ok(result)
    }
    fn read(&self, p: &str) -> Result<State> {
        Ok(self.0.get(p).map(|(s, _)| s.clone()).unwrap_or_default())
    }
    fn audit(&self, p: &str, after: u64, limit: usize) -> Result<Vec<Audit>> {
        Ok(self
            .0
            .get(p)
            .into_iter()
            .flat_map(|(_, l)| l.audit.iter())
            .filter(|a| a.revision > after)
            .take(limit)
            .cloned()
            .collect())
    }
}
