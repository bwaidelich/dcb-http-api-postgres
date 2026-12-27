//! Events in a table of PostgreSQL, in the terms of the DCB HTTP API.
//!
//! The table is the one dcb-runtime keeps its events in, with columns added
//! for what dcb-runtime does not store. Both can use it at the same time.
//!
//! Every append holds the same advisory lock until it commits. So nothing gets
//! between the check of the condition and the insert, and events become
//! visible in the order of their positions. A failed append may leave a gap in
//! the positions, but never one that is filled later.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use dcb_http_gateway::{
    AppendCondition, Capabilities, Event, EventStore, Page, Position, Query, QueryItem, Selection, SequencedEvent,
    StoreError, Subscription, bounded,
};
use deadpool_postgres::{Hook, HookError, Manager, ManagerConfig, Object, Pool, PoolError, RecyclingMethod, Runtime};
use futures_util::{StreamExt, TryStreamExt, stream};
use jiff::Timestamp;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{Json, ToSql};
use tokio_postgres::{Config, IsolationLevel, NoTls, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

/// dcb-runtime takes this lock, too.
const APPEND_LOCK: i64 = 0x6463_625f_6576_7473;

/// The first statement and the indexes are those of dcb-runtime.
const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS dcb_events (
        position BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        type TEXT NOT NULL,
        data TEXT NOT NULL,
        tags TEXT[] NOT NULL,
        recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS dcb_events_type ON dcb_events (type);
    CREATE INDEX IF NOT EXISTS dcb_events_tags ON dcb_events USING gin (tags);
";

/// The columns dcb-runtime does not know. `data_bytes` holds data that is not
/// text to PostgreSQL, and `data` is empty then.
const ADDED_COLUMNS: [(&str, &str); 4] =
    [("id", "TEXT"), ("content_type", "TEXT"), ("metadata", "JSONB"), ("data_bytes", "BYTEA")];

/// A page of large events ends early, so that it fits into memory.
const PAGE_BYTES: usize = 16 * 1024 * 1024;

/// How many events a subscription fetches at once.
const SUBSCRIPTION_PAGE: u32 = 500;

/// How many events one statement inserts. A statement takes 65535 parameters.
const INSERT_ROWS: usize = 1000;

pub struct Connection {
    pub url: String,
    pub ca_path: Option<String>,
    pub timeout: Duration,
    pub poll_interval: Duration,
    /// Whether to create the table, or the columns it lacks.
    pub create_table: bool,
}

#[derive(Clone)]
pub struct Postgres {
    pool: Pool,
    timeout: Duration,
    poll_interval: Duration,
}

type Params = Vec<Box<dyn ToSql + Sync + Send>>;

impl Postgres {
    /// Errors never contain the URL, because it can hold a password.
    pub async fn connect(connection: Connection) -> Result<Self, String> {
        let Connection { url, ca_path, timeout, poll_interval, create_table } = connection;
        let mut config: Config = url.parse().map_err(|error| format!("invalid URL: {error}"))?;
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(timeout);
        }
        let recycling = ManagerConfig { recycling_method: RecyclingMethod::Fast };
        let manager = if config.get_ssl_mode() == SslMode::Require {
            Manager::from_config(config, tls(ca_path.as_deref())?, recycling)
        } else if ca_path.is_some() {
            return Err("a certificate authority needs sslmode=require in the URL".into());
        } else {
            Manager::from_config(config, NoTls, recycling)
        };
        // When the gateway gives up on a statement, so should PostgreSQL.
        let limit = format!("SET statement_timeout = {}", timeout.as_millis());
        let pool = Pool::builder(manager)
            .runtime(Runtime::Tokio1)
            .wait_timeout(Some(timeout))
            .post_create(Hook::async_fn(move |client, _| {
                let limit = limit.clone();
                Box::pin(async move { client.batch_execute(&limit).await.map_err(HookError::Backend) })
            }))
            .build()
            .map_err(|error| error.to_string())?;
        let store = Self { pool, timeout, poll_interval };
        bounded(timeout, store.prepare(create_table)).await.map_err(|error| error.to_string())?;
        Ok(store)
    }

    async fn client(&self) -> Result<Object, StoreError> {
        self.pool.get().await.map_err(|error| match error {
            PoolError::Backend(error) => store_error(error),
            other => StoreError::Unavailable(with_causes(&other)),
        })
    }

    async fn prepare(&self, create_table: bool) -> Result<(), StoreError> {
        let mut client = self.client().await?;
        if !create_table {
            let row =
                client.query_one("SELECT to_regclass('dcb_events') IS NOT NULL", &[]).await.map_err(store_error)?;
            return match row.get(0) {
                true => Ok(()),
                false => Err(StoreError::Unavailable(
                    "there is no table dcb_events, start once with --allow-append to create it".into(),
                )),
            };
        }
        let transaction = client.transaction().await.map_err(store_error)?;
        // Two gateways that start at once would race to create the table.
        transaction.execute("SELECT pg_advisory_xact_lock($1)", &[&APPEND_LOCK]).await.map_err(store_error)?;
        transaction.batch_execute(SCHEMA).await.map_err(store_error)?;
        // Changing a table needs its owner and locks out readers, so only if there is something to change.
        let rows = transaction
            .query(
                "SELECT attname::text FROM pg_attribute WHERE attrelid = 'dcb_events'::regclass AND NOT attisdropped",
                &[],
            )
            .await
            .map_err(store_error)?;
        let present: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
        for (name, kind) in ADDED_COLUMNS {
            if !present.iter().any(|column| column == name) {
                let statement = format!("ALTER TABLE dcb_events ADD COLUMN {name} {kind}");
                transaction.batch_execute(&statement).await.map_err(store_error)?;
            }
        }
        transaction.commit().await.map_err(store_error)
    }

    async fn latest(&self) -> Result<Option<Position>, StoreError> {
        let client = self.client().await?;
        let row = client.query_one("SELECT max(position) FROM dcb_events", &[]).await.map_err(store_error)?;
        Ok(row.get::<_, Option<i64>>(0).map(position))
    }

    async fn select(&self, selection: Selection) -> Result<Page, StoreError> {
        let Selection { query, after, backwards, limit } = selection;
        let mut params = Params::new();
        let mut condition = matching(query, &mut params)?;
        if let Some(after) = after {
            params.push(Box::new(number(after)?));
            condition += &format!(" AND position {} ${}", if backwards { "<" } else { ">" }, params.len());
        }
        params.push(Box::new(i64::from(limit) + 1));
        // All columns, because a table of dcb-runtime may lack some.
        let statement = format!(
            "SELECT * FROM dcb_events WHERE {condition} ORDER BY position {} LIMIT ${}",
            if backwards { "DESC" } else { "ASC" },
            params.len()
        );
        let client = self.client().await?;
        let mut rows = Box::pin(client.query_raw(&statement, refs(&params)).await.map_err(store_error)?);
        let mut page = Page::default();
        let mut bytes = 0;
        while let Some(row) = rows.try_next().await.map_err(store_error)? {
            if page.events.len() == limit as usize || bytes >= PAGE_BYTES {
                page.more = true;
                break;
            }
            let event = sequenced(&row).map_err(store_error)?;
            bytes += size(&event.event);
            page.events.push(event);
        }
        Ok(page)
    }

    async fn insert(&self, events: Vec<Event>, condition: Option<AppendCondition>) -> Result<Position, StoreError> {
        let ids: Option<Vec<String>> = events.iter().map(|event| event.id.clone()).collect();
        let count = events.len();
        let rows = events.into_iter().map(to_row).collect::<Result<Vec<_>, _>>()?;
        let mut client = self.client().await?;
        // Each statement has to see what was committed while it waited for the lock.
        let transaction = client
            .build_transaction()
            .isolation_level(IsolationLevel::ReadCommitted)
            .read_only(false)
            .start()
            .await
            .map_err(store_error)?;
        transaction.execute("SELECT pg_advisory_xact_lock($1)", &[&APPEND_LOCK]).await.map_err(store_error)?;
        if let Some(AppendCondition { fail_if_events_match, after }) = condition {
            let mut params = Params::new();
            let mut condition = matching(Some(fail_if_events_match), &mut params)?;
            if let Some(after) = after {
                params.push(Box::new(number(after)?));
                condition += &format!(" AND position > ${}", params.len());
            }
            // Without ids, one match is enough to know that the append fails.
            params.push(Box::new(if ids.is_some() { count as i64 } else { 1 }));
            let statement = format!(
                "SELECT position, id FROM dcb_events WHERE {condition} ORDER BY position LIMIT ${}",
                params.len()
            );
            let found = transaction.query(&statement, &refs(&params)).await.map_err(store_error)?;
            if let Some(last) = found.last() {
                let found_ids: Option<Vec<String>> = found.iter().map(|row| row.get(1)).collect();
                // The same append again, whose answer may have been lost.
                return match ids.is_some() && ids == found_ids {
                    true => Ok(position(last.get(0))),
                    false => Err(StoreError::ConditionFailed),
                };
            }
        }
        let mut last = 0;
        let mut rows = VecDeque::from(rows);
        while !rows.is_empty() {
            let mut params = Params::new();
            let mut values = Vec::new();
            for row in rows.drain(..rows.len().min(INSERT_ROWS)) {
                let first = params.len() + 1;
                params.extend(row);
                let places: Vec<String> = (first..=params.len()).map(|place| format!("${place}")).collect();
                values.push(format!("({})", places.join(", ")));
            }
            let statement = format!(
                "WITH inserted AS (
                    INSERT INTO dcb_events (type, data, tags, id, content_type, metadata, data_bytes)
                    VALUES {} RETURNING position
                ) SELECT max(position) FROM inserted",
                values.join(", ")
            );
            last = transaction.query_one(&statement, &refs(&params)).await.map_err(store_error)?.get(0);
        }
        transaction.commit().await.map_err(store_error)?;
        Ok(position(last))
    }

    /// The next events of a subscription, and where to continue.
    async fn poll(
        &self,
        query: &Option<Query>,
        after: Option<Position>,
    ) -> Result<(Page, Option<Position>), StoreError> {
        let head = bounded(self.timeout, self.latest()).await?;
        if head.map(|head| head.0) <= after.map(|after| after.0) {
            return Ok((Page::default(), after));
        }
        let selection = Selection { query: query.clone(), after, backwards: false, limit: SUBSCRIPTION_PAGE };
        let page = bounded(self.timeout, self.select(selection)).await?;
        let last = page.events.last().map(|event| event.position);
        // Everything up to the head was looked at, unless the page was full.
        let next = match (last, head) {
            (Some(last), Some(head)) if !page.more && head.0 > last.0 => Some(head),
            (Some(last), _) => Some(last),
            (None, head) => head,
        };
        Ok((page, next))
    }
}

impl EventStore for Postgres {
    const NAME: &'static str = "PostgreSQL";
    const CAPABILITIES: Capabilities = Capabilities {
        idempotent_append: true,
        read_backwards: true,
        subscribe: true,
        event_id: true,
        metadata: true,
        content_type: true,
        binary_data: true,
    };

    async fn version(&self) -> Option<String> {
        let version = async {
            let client = self.client().await?;
            let row = client.query_one("SHOW server_version", &[]).await.map_err(store_error)?;
            Ok::<String, StoreError>(row.get(0))
        };
        // Such as "17.2 (Debian 17.2-1.pgdg120+1)".
        let version = bounded(self.timeout, version).await.ok()?;
        version.split_whitespace().next().map(Into::into)
    }

    async fn head(&self) -> Result<Option<Position>, StoreError> {
        bounded(self.timeout, self.latest()).await
    }

    async fn read(&self, selection: Selection) -> Result<Page, StoreError> {
        bounded(self.timeout, self.select(selection)).await
    }

    async fn append(&self, events: Vec<Event>, condition: Option<AppendCondition>) -> Result<Position, StoreError> {
        bounded(self.timeout, self.insert(events, condition)).await
    }

    /// Looks for new events again and again. Notifications of PostgreSQL would
    /// miss events that others, such as dcb-runtime, write.
    async fn subscribe(&self, query: Option<Query>, after: Option<Position>) -> Result<Subscription, StoreError> {
        // Now, so that a wrong request is answered with an error, not a stream.
        let first = self.poll(&query, after).await?;
        let pages = stream::try_unfold((self.clone(), query, Some(first), after), async |state| {
            let (store, query, first, after) = state;
            let (page, after) = match first {
                Some(first) => first,
                None => store.poll(&query, after).await?,
            };
            // The events of this page are sent before the next is asked for.
            let wait = if page.more { Duration::ZERO } else { store.poll_interval };
            Ok(Some(((page.events, wait), (store, query, None, after))))
        });
        let events = pages.flat_map(|page| match page {
            Ok((events, wait)) => {
                let pause = stream::once(tokio::time::sleep(wait)).filter_map(async |()| None);
                stream::iter(events.into_iter().map(Ok)).chain(pause).boxed()
            }
            Err(error) => stream::iter([Err(error)]).boxed(),
        });
        Ok(events.boxed())
    }
}

fn tls(ca_path: Option<&str>) -> Result<MakeRustlsConnect, String> {
    let mut roots = rustls::RootCertStore::empty();
    match ca_path {
        Some(path) => {
            let certificates =
                CertificateDer::pem_file_iter(path).map_err(|error| format!("cannot read {path}: {error}"))?;
            for certificate in certificates {
                let certificate = certificate.map_err(|error| format!("cannot read {path}: {error}"))?;
                roots.add(certificate).map_err(|error| format!("{path}: {error}"))?;
            }
        }
        None => {
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        }
    }
    if roots.is_empty() {
        return Err("no certificate authority to check PostgreSQL's certificate with".into());
    }
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .map_err(|error| error.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

fn store_error(error: tokio_postgres::Error) -> StoreError {
    match error.code() {
        // An index entry or a row would be too large.
        Some(&SqlState::PROGRAM_LIMIT_EXCEEDED) => {
            StoreError::TooLarge("a type, a tag or an event is too large for PostgreSQL".into())
        }
        _ => StoreError::Unavailable(with_causes(&error)),
    }
}

/// The errors of tokio-postgres say what happened only in their causes.
fn with_causes(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        text += &format!(": {error}");
        cause = error.source();
    }
    text
}

fn position(number: i64) -> Position {
    Position(number as u64)
}

fn number(position: Position) -> Result<i64, StoreError> {
    i64::try_from(position.0).map_err(|_| StoreError::Invalid(format!("\"{}\" is not a position", position.0)))
}

/// The query as a condition on a row, its values appended to `params`.
fn matching(query: Option<Query>, params: &mut Params) -> Result<String, StoreError> {
    let items = match query {
        None | Some(Query::All) => return Ok("TRUE".into()),
        Some(Query::Items(items)) => items,
    };
    let mut conditions = Vec::new();
    for QueryItem { types, tags } in items {
        for text in types.iter().chain(&tags) {
            storable(text)?;
        }
        let mut parts = Vec::new();
        if !types.is_empty() {
            params.push(Box::new(types));
            parts.push(format!("type = ANY(${})", params.len()));
        }
        if !tags.is_empty() {
            params.push(Box::new(tags));
            parts.push(format!("tags @> ${}", params.len()));
        }
        conditions.push(format!("({})", parts.join(" AND ")));
    }
    Ok(format!("({})", conditions.join(" OR ")))
}

fn refs(params: &Params) -> Vec<&(dyn ToSql + Sync)> {
    params.iter().map(|param| param.as_ref() as _).collect()
}

/// PostgreSQL's text can hold every character but one.
fn storable(text: &str) -> Result<(), StoreError> {
    match text.contains('\0') {
        true => Err(StoreError::Invalid(
            "PostgreSQL cannot store the character U+0000 in types, tags, ids or metadata".into(),
        )),
        false => Ok(()),
    }
}

/// The values of the columns, in the order of the insert.
fn to_row(event: Event) -> Result<Params, StoreError> {
    let Event { event_type, tags, data, id, content_type, metadata } = event;
    let texts = [Some(&event_type), id.as_ref(), content_type.as_ref()].into_iter().flatten();
    for text in texts.chain(&tags).chain(metadata.keys()).chain(metadata.values()) {
        storable(text)?;
    }
    let (data, data_bytes) = match String::from_utf8(data) {
        Ok(text) if !text.contains('\0') => (text, None),
        Ok(text) => (String::new(), Some(text.into_bytes())),
        Err(error) => (String::new(), Some(error.into_bytes())),
    };
    let metadata = (!metadata.is_empty()).then_some(Json(metadata));
    Ok(vec![
        Box::new(event_type),
        Box::new(data),
        Box::new(tags),
        Box::new(id),
        Box::new(content_type),
        Box::new(metadata),
        Box::new(data_bytes),
    ])
}

fn size(event: &Event) -> usize {
    let metadata: usize = event.metadata.iter().map(|(key, value)| key.len() + value.len()).sum();
    event.event_type.len() + event.data.len() + event.tags.iter().map(String::len).sum::<usize>() + metadata
}

fn sequenced(row: &Row) -> Result<SequencedEvent, tokio_postgres::Error> {
    let added = |name: &str| row.columns().iter().position(|column| column.name() == name);
    let text = |name| added(name).map_or(Ok(None), |column| row.try_get::<_, Option<String>>(column));
    let bytes = added("data_bytes").map_or(Ok(None), |column| row.try_get::<_, Option<Vec<u8>>>(column))?;
    let metadata = added("metadata")
        .map_or(Ok(None), |column| row.try_get::<_, Option<Json<BTreeMap<String, String>>>>(column))?;
    Ok(SequencedEvent {
        position: position(row.try_get("position")?),
        recorded_at: Some(row.try_get::<_, Timestamp>("recorded_at")?.to_string()),
        event: Event {
            event_type: row.try_get("type")?,
            tags: row.try_get("tags")?,
            data: match bytes {
                Some(bytes) => bytes,
                None => row.try_get::<_, String>("data")?.into_bytes(),
            },
            id: text("id")?,
            content_type: text("content_type")?,
            metadata: metadata.map(|Json(metadata)| metadata).unwrap_or_default(),
        },
    })
}
