fn backend() -> impl superagent_engine::Store {
    superagent_sqlite::SqliteStore::open(":memory:").unwrap()
}
#[path = "../../../tests/conformance/mod.rs"]
mod contract;
