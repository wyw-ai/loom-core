//! Host-injectable, synchronous transactions over SQLite and PostgreSQL.
//! The IO driver lives on a dedicated runtime, including when called from a host runtime.
use futures_executor::block_on;
use rusqlite::types::{FromSql, ToSql, ToSqlOutput, Value, ValueRef};
pub use rusqlite::{Error, OptionalExtension, Result, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::{
    ops::Deref,
    path::Path,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use tokio_postgres::{Client, NoTls, types::Type};

fn failure(e: impl std::fmt::Display) -> Error {
    Error::InvalidParameterName(e.to_string())
}
fn pg_error(e: tokio_postgres::Error) -> Error {
    failure(
        e.as_db_error()
            .map(|e| format!("{} ({})", e.message(), e.code().code()))
            .unwrap_or_else(|| e.to_string()),
    )
}

pub trait Params {
    fn values(&self) -> Result<Vec<Value>>;
}
fn owned(t: &dyn ToSql) -> Result<Value> {
    match t.to_sql()? {
        ToSqlOutput::Owned(v) => Ok(v),
        ToSqlOutput::Borrowed(v) => Ok(v.into()),
        _ => Err(failure("unsupported database value")),
    }
}
impl Params for &[&dyn ToSql] {
    fn values(&self) -> Result<Vec<Value>> {
        self.iter().map(|t| owned(*t)).collect()
    }
}
impl Params for [(); 0] {
    fn values(&self) -> Result<Vec<Value>> {
        Ok(Vec::new())
    }
}
macro_rules! arrays { ($($n:literal),*)=>{$(
    impl<T:ToSql> Params for [T;$n]{fn values(&self)->Result<Vec<Value>>{self.iter().map(|t|owned(t)).collect()}}
)*};}
arrays!(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16);

static IO: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
});
struct Pool {
    url: String,
    schema: String,
    available: Mutex<Vec<Client>>,
    initialized: Mutex<bool>,
}
#[derive(Clone)]
pub struct Postgres(Arc<Pool>);
impl Postgres {
    pub fn new(url: &str, namespace: &str) -> Result<Self> {
        if namespace.is_empty() {
            return Err(failure("missing database namespace"));
        }
        let hash = hex::encode(Sha256::digest(namespace.as_bytes()));
        Ok(Self(Arc::new(Pool {
            url: url.into(),
            schema: format!("loom_{}", &hash[..40]),
            available: Mutex::new(Vec::new()),
            initialized: Mutex::new(false),
        })))
    }
    pub fn connect(&self) -> Result<Connection> {
        let mut available = self
            .0
            .available
            .lock()
            .map_err(|_| failure("database lock"))?;
        let mut client = None;
        while let Some(c) = available.pop() {
            if !c.is_closed() {
                client = Some(c);
                break;
            }
        }
        drop(available);
        let client = match client {
            Some(c) => c,
            None => {
                let url = self.0.url.clone();
                let c = block_on(IO.spawn(async move {
                    let (c, driver) = tokio_postgres::connect(&url, NoTls).await?;
                    tokio::spawn(async move {
                        let _ = driver.await;
                    });
                    Ok::<_, tokio_postgres::Error>(c)
                }))
                .map_err(failure)?
                .map_err(pg_error)?;
                let name = &self.0.schema;
                let mut initialized = self
                    .0
                    .initialized
                    .lock()
                    .map_err(|_| failure("database initialization lock"))?;
                if !*initialized {
                    block_on(c.batch_execute(&format!("BEGIN; SET lock_timeout='15s'; SELECT pg_advisory_xact_lock(hashtextextended('{name}',0)); CREATE SCHEMA IF NOT EXISTS {name}; COMMIT;"))).map_err(pg_error)?;
                    *initialized = true;
                }
                block_on(c.batch_execute(&format!("SET search_path TO {name},pg_catalog; SET lock_timeout='15s'; SET idle_in_transaction_session_timeout='60s'"))).map_err(pg_error)?;
                c
            }
        };
        Ok(Connection {
            inner: Backend::Pg(Pg {
                pool: self.clone(),
                client: Some(client),
                in_tx: std::cell::Cell::new(false),
            }),
            translate: None,
        })
    }
}
struct Pg {
    pool: Postgres,
    client: Option<Client>,
    in_tx: std::cell::Cell<bool>,
}
impl Drop for Pg {
    fn drop(&mut self) {
        if !self.in_tx.get()
            && let Some(c) = self.client.take()
            && !c.is_closed()
            && let Ok(mut available) = self.pool.0.available.lock()
            && available.len() < 16
        {
            available.push(c)
        }
    }
}
enum Backend {
    Sqlite(rusqlite::Connection),
    Pg(Pg),
}
pub struct Connection {
    inner: Backend,
    translate: Option<fn(&str) -> String>,
}
impl Connection {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::sqlite(rusqlite::Connection::open(path)?))
    }
    pub fn open_in_memory() -> Result<Self> {
        Ok(Self::sqlite(rusqlite::Connection::open_in_memory()?))
    }
    pub fn sqlite(c: rusqlite::Connection) -> Self {
        Self {
            inner: Backend::Sqlite(c),
            translate: None,
        }
    }
    pub fn is_postgres(&self) -> bool {
        matches!(&self.inner, Backend::Pg(_))
    }
    pub fn dialect(mut self, f: fn(&str) -> String) -> Self {
        self.translate = Some(f);
        self
    }
    fn pg_sql(&self, sql: &str) -> String {
        let mut sql = self.translate.map_or_else(|| sql.to_string(), |f| f(sql));
        sql = sql
            .replace("seq INTEGER PRIMARY KEY", "seq BIGSERIAL PRIMARY KEY")
            .replace(" INTEGER", " BIGINT");
        let mut index = 0;
        let mut out = String::new();
        let mut chars = sql.chars().peekable();
        let mut quoted = false;
        while let Some(c) = chars.next() {
            if c == '\'' {
                quoted = !quoted
            }
            if c == '?' && !quoted {
                out.push('$');
                if !chars.peek().is_some_and(char::is_ascii_digit) {
                    index += 1;
                    out.push_str(&index.to_string())
                }
            } else {
                out.push(c)
            }
        }
        out
    }
    pub fn busy_timeout(&self, d: Duration) -> Result<()> {
        if let Backend::Sqlite(c) = &self.inner {
            c.busy_timeout(d)?
        };
        Ok(())
    }
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        match &self.inner {
            Backend::Sqlite(c) => c.execute_batch(sql),
            Backend::Pg(p) => block_on(p.client.as_ref().unwrap().batch_execute(&self.pg_sql(sql)))
                .map_err(pg_error),
        }
    }
    fn command(
        &self,
        sql: &str,
        args: impl Params,
        read: bool,
    ) -> Result<(usize, Vec<Vec<Value>>)> {
        let vals = args.values()?;
        match &self.inner {
            Backend::Sqlite(c) => {
                let mut s = c.prepare_cached(sql)?;
                let params = rusqlite::params_from_iter(vals);
                if !read {
                    return Ok((s.execute(params)?, Vec::new()));
                }
                let n = s.column_count();
                let rows = s
                    .query_map(params, |r| {
                        (0..n).map(|i| r.get(i)).collect::<Result<Vec<Value>>>()
                    })?
                    .collect::<Result<Vec<_>>>()?;
                Ok((rows.len(), rows))
            }
            Backend::Pg(p) => {
                let c = p.client.as_ref().unwrap();
                let sql = self.pg_sql(sql);
                let mut args: Vec<Box<dyn tokio_postgres::types::ToSql + Sync>> = Vec::new();
                let types: Vec<_> = vals
                    .into_iter()
                    .map(|v| match v {
                        Value::Integer(x) => {
                            args.push(Box::new(x));
                            Type::INT8
                        }
                        Value::Real(x) => {
                            args.push(Box::new(x));
                            Type::FLOAT8
                        }
                        Value::Text(x) => {
                            args.push(Box::new(x));
                            Type::TEXT
                        }
                        Value::Blob(x) => {
                            args.push(Box::new(x));
                            Type::BYTEA
                        }
                        Value::Null => {
                            args.push(Box::new(None::<String>));
                            Type::UNKNOWN
                        }
                    })
                    .collect();
                let statement = block_on(c.prepare_typed(&sql, &types)).map_err(pg_error)?;
                for (i, t) in statement.params().iter().enumerate() {
                    if types[i] == Type::UNKNOWN {
                        args[i] = match *t {
                            Type::INT8 => Box::new(None::<i64>),
                            Type::BYTEA => Box::new(None::<Vec<u8>>),
                            Type::BOOL => Box::new(None::<bool>),
                            _ => Box::new(None::<String>),
                        }
                    }
                }
                let refs: Vec<_> = args.iter().map(|x| x.as_ref()).collect();
                if !read {
                    return Ok((
                        block_on(c.execute(&statement, &refs)).map_err(pg_error)? as usize,
                        Vec::new(),
                    ));
                }
                let rows = block_on(c.query(&statement, &refs))
                    .map_err(pg_error)?
                    .iter()
                    .map(pg_values)
                    .collect::<Result<Vec<_>>>()?;
                Ok((rows.len(), rows))
            }
        }
    }
    pub fn execute(&self, sql: &str, args: impl Params) -> Result<usize> {
        Ok(self.command(sql, args, false)?.0)
    }
    pub fn query_row<T>(
        &self,
        sql: &str,
        args: impl Params,
        f: impl FnOnce(&Row) -> Result<T>,
    ) -> Result<T> {
        let (_, rows) = self.command(sql, args, true)?;
        f(&Row(rows.first().ok_or(Error::QueryReturnedNoRows)?))
    }
    pub fn prepare<'a>(&'a self, sql: &str) -> Result<Statement<'a>> {
        Ok(Statement {
            c: self,
            sql: sql.into(),
        })
    }
    pub fn prepare_cached<'a>(&'a self, sql: &str) -> Result<Statement<'a>> {
        self.prepare(sql)
    }
    pub fn transaction_with_behavior(&mut self, b: TransactionBehavior) -> Result<Transaction<'_>> {
        self.begin(!matches!(b, TransactionBehavior::Deferred))
    }
    pub fn unchecked_transaction(&self) -> Result<Transaction<'_>> {
        self.begin(false)
    }
    pub(crate) fn atomic<T>(
        &self,
        operation: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let nested = match &self.inner {
            Backend::Sqlite(c) => !c.is_autocommit(),
            Backend::Pg(p) => p.in_tx.get(),
        };
        let tx = if nested {
            self.execute_batch("SAVEPOINT loom_core_operation")?;
            Transaction {
                c: self,
                active: true,
                nested: true,
            }
        } else {
            self.begin(true)?
        };
        let result = operation()?;
        tx.commit()?;
        Ok(result)
    }
    fn end(&self) {
        if let Backend::Pg(p) = &self.inner {
            p.in_tx.set(false)
        }
    }
    fn begin(&self, write: bool) -> Result<Transaction<'_>> {
        if let Backend::Pg(p) = &self.inner
            && p.in_tx.replace(true)
        {
            return Err(failure("transaction already open"));
        }
        let started = match &self.inner {
            Backend::Pg(p) if write => self.execute_batch(&format!(
                "BEGIN; SELECT pg_advisory_xact_lock(hashtextextended('{}',0))",
                p.pool.0.schema
            )),
            Backend::Pg(_) => self.execute_batch("BEGIN ISOLATION LEVEL REPEATABLE READ"),
            Backend::Sqlite(_) if write => self.execute_batch("BEGIN IMMEDIATE"),
            _ => self.execute_batch("BEGIN"),
        };
        if let Err(e) = started {
            if self.is_postgres() && self.execute_batch("ROLLBACK").is_ok() {
                self.end()
            }
            return Err(e);
        }
        Ok(Transaction {
            c: self,
            active: true,
            nested: false,
        })
    }
}
fn pg_values(row: &tokio_postgres::Row) -> Result<Vec<Value>> {
    row.columns()
        .iter()
        .enumerate()
        .map(|(i, col)| {
            macro_rules! value {
                ($t:ty,$f:expr) => {
                    row.try_get::<_, Option<$t>>(i)
                        .map_err(pg_error)?
                        .map($f)
                        .unwrap_or(Value::Null)
                };
            }
            Ok(match *col.type_() {
                Type::BOOL => value!(bool, |b| Value::Integer(b as i64)),
                Type::INT8 => value!(i64, Value::Integer),
                Type::INT4 => value!(i32, |x| Value::Integer(x as i64)),
                Type::FLOAT8 => value!(f64, Value::Real),
                Type::BYTEA => value!(Vec<u8>, Value::Blob),
                Type::JSON | Type::JSONB => {
                    value!(serde_json::Value, |v| Value::Text(v.to_string()))
                }
                _ => value!(String, Value::Text),
            })
        })
        .collect()
}
pub struct Transaction<'a> {
    c: &'a Connection,
    active: bool,
    nested: bool,
}
impl Deref for Transaction<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.c
    }
}
impl Transaction<'_> {
    pub fn commit(mut self) -> Result<()> {
        if self.nested {
            self.c
                .execute_batch("RELEASE SAVEPOINT loom_core_operation")?
        } else {
            self.c.execute_batch("COMMIT")?;
            self.c.end()
        }
        self.active = false;
        Ok(())
    }
}
impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if self.active {
            if self.nested {
                let _=self.c.execute_batch("ROLLBACK TO SAVEPOINT loom_core_operation; RELEASE SAVEPOINT loom_core_operation");
            } else if self.c.execute_batch("ROLLBACK").is_ok() {
                self.c.end()
            }
        }
    }
}
pub struct Row<'a>(&'a [Value]);
impl Row<'_> {
    pub fn get<I: TryInto<usize>, T: FromSql>(&self, index: I) -> Result<T> {
        let i = index.try_into().map_err(|_| failure("bad column index"))?;
        let value = ValueRef::from(self.0.get(i).ok_or(Error::InvalidColumnIndex(i))?);
        T::column_result(value)
            .map_err(|e| Error::FromSqlConversionFailure(i, value.data_type(), Box::new(e)))
    }
}
pub struct Statement<'a> {
    c: &'a Connection,
    sql: String,
}
pub struct Rows {
    data: Vec<Vec<Value>>,
    index: usize,
}
impl Rows {
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Row<'_>>> {
        let row = self.data.get(self.index).map(|r| Row(r));
        self.index += 1;
        Ok(row)
    }
}
impl Statement<'_> {
    pub fn query(&self, args: impl Params) -> Result<Rows> {
        Ok(Rows {
            data: self.c.command(&self.sql, args, true)?.1,
            index: 0,
        })
    }
    pub fn query_map<T>(
        &self,
        args: impl Params,
        mut f: impl FnMut(&Row) -> Result<T>,
    ) -> Result<std::vec::IntoIter<Result<T>>> {
        let values = self
            .query(args)?
            .data
            .into_iter()
            .map(|r| f(&Row(&r)))
            .collect::<Vec<_>>();
        Ok(values.into_iter())
    }
    pub fn execute(&self, args: impl Params) -> Result<usize> {
        self.c.execute(&self.sql, args)
    }
    pub fn query_row<T>(&self, args: impl Params, f: impl FnOnce(&Row) -> Result<T>) -> Result<T> {
        self.c.query_row(&self.sql, args, f)
    }
}
