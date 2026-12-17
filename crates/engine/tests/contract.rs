fn backend() -> impl superagent_engine::Store {
    superagent_engine::MemoryStore::default()
}
#[path = "../../../tests/conformance/mod.rs"]
mod contract;
