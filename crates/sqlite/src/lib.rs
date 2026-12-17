//! SQLite storage for small, single-host instances. Each transaction holds one
//! instance snapshot plus independent, append-only receipt and audit records.
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::{path::Path, time::Duration};
use superagent_engine::{Audit, Error, Journal, Receipt, Result, State, Store};

const SCHEMA: i64 = 2;
const APP_ID: i64 = 0x53414749;
const FORMAT: i64 = 1;

pub struct SqliteStore(Connection);
fn db(e: rusqlite::Error) -> Error {
    Error::Storage(e.to_string())
}
fn json(e: serde_json::Error) -> Error {
    Error::Encoding(e.to_string())
}

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mut conn = Connection::open(path).map_err(db)?;
        conn.busy_timeout(Duration::from_secs(5)).map_err(db)?;
        {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db)?;
            let version: i64 = tx
                .pragma_query_value(None, "user_version", |r| r.get(0))
                .map_err(db)?;
            let app: i64 = tx
                .pragma_query_value(None, "application_id", |r| r.get(0))
                .map_err(db)?;
            if !(0..=SCHEMA).contains(&version) || (version != 0 && app != APP_ID) {
                return Err(Error::Storage(
                    "unsupported or unrecognized database".into(),
                ));
            }
            if version == 0 {
                let occupied: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%')",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(db)?;
                if app != 0 || occupied {
                    return Err(Error::Storage("expected an empty engine database".into()));
                }
                tx.execute_batch(include_str!("v1.sql")).map_err(db)?;
                tx.pragma_update(None, "application_id", APP_ID)
                    .map_err(db)?;
            }
            if version < 2 {
                tx.execute_batch(include_str!("v2.sql")).map_err(db)?;
            }
            if version < SCHEMA {
                tx.pragma_update(None, "user_version", SCHEMA).map_err(db)?;
            }
            tx.commit().map_err(db)?;
        }
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
            .map_err(db)?;
        Ok(Self(conn))
    }
}

struct Ledger<'a> {
    db: &'a Connection,
    instance: &'a str,
}
impl Journal for Ledger<'_> {
    fn lookup(&self, key: &str) -> Result<Option<(String, Receipt)>> {
        let row: Option<(String, String)> = self
            .db
            .query_row(
                "SELECT fingerprint,receipt FROM requests WHERE instance=? AND request_id=?",
                params![self.instance, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(db)?;
        row.map(|(f, r)| Ok((f, serde_json::from_str(&r).map_err(json)?)))
            .transpose()
    }
    fn remember(&mut self, key: &str, fingerprint: &str, receipt: &Receipt) -> Result<()> {
        self.db
            .execute(
                "INSERT INTO requests(instance,request_id,fingerprint,receipt) VALUES(?,?,?,?)",
                params![
                    self.instance,
                    key,
                    fingerprint,
                    serde_json::to_string(receipt).map_err(json)?
                ],
            )
            .map_err(db)?;
        Ok(())
    }
    fn append(&mut self, record: &Audit) -> Result<()> {
        self.db
            .execute(
                "INSERT INTO audit(instance,revision,record) VALUES(?,?,?)",
                params![
                    self.instance,
                    record.revision,
                    serde_json::to_string(record).map_err(json)?
                ],
            )
            .map_err(db)?;
        Ok(())
    }
}
fn load(conn: &Connection, instance: &str) -> Result<Option<State>> {
    let row: Option<(i64, u64, String)> = conn
        .query_row(
            "SELECT format,revision,state FROM instances WHERE id=?",
            [instance],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(db)?;
    let Some((format, revision, payload)) = row else {
        return Ok(None);
    };
    if format != FORMAT {
        return Err(Error::Storage("unsupported instance format".into()));
    }
    let state: State = serde_json::from_str(&payload).map_err(json)?;
    state.validate(instance)?;
    if revision != state.revision() {
        return Err(Error::Storage("snapshot revision mismatch".into()));
    }
    Ok(Some(state))
}
impl Store for SqliteStore {
    fn transact<T>(
        &mut self,
        instance: &str,
        apply: impl FnOnce(&mut State, &mut dyn Journal) -> Result<T>,
    ) -> Result<T> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db)?;
        let original = load(&tx, instance)?;
        let before = original.as_ref().map(State::revision);
        let mut state = original.unwrap_or_default();
        let result = apply(&mut state, &mut Ledger { db: &tx, instance })?;
        if before != Some(state.revision()) {
            let changed = tx
                .execute(
                    "INSERT INTO instances(id,revision,state,format) VALUES(?1,?2,?3,?4)
                ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,state=excluded.state
                WHERE instances.revision=?5",
                    params![
                        instance,
                        state.revision(),
                        serde_json::to_string(&state).map_err(json)?,
                        FORMAT,
                        before
                    ],
                )
                .map_err(db)?;
            if changed != 1 {
                return Err(Error::Conflict);
            }
        }
        tx.commit().map_err(db)?;
        Ok(result)
    }
    fn read(&self, instance: &str) -> Result<State> {
        load(&self.0, instance)?.ok_or(Error::NotFound)
    }
    fn audit(&self, instance: &str, after: u64, limit: usize) -> Result<Vec<Audit>> {
        let mut stmt = self
            .0
            .prepare(
                "SELECT record FROM audit WHERE instance=? AND revision>? ORDER BY revision LIMIT ?",
            )
            .map_err(db)?;
        let rows = stmt
            .query_map(params![instance, after, limit], |r| r.get::<_, String>(0))
            .map_err(db)?;
        rows.map(|row| serde_json::from_str(&row.map_err(db)?).map_err(json))
            .collect()
    }
}
