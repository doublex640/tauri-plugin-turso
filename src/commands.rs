use indexmap::IndexMap;
use std::sync::Arc;

use serde_json::Value as JsonValue;
use tauri::{command, AppHandle, Manager, Runtime, State};

use crate::models::{LoadOptions, PingRequest, PingResponse, QueryResult};
use crate::wrapper::{DbConnection, DbInstances};
use crate::Error;

#[cfg(desktop)]
use crate::desktop::Turso;
#[cfg(mobile)]
use crate::mobile::Turso;

/// Load a database connection
#[command]
pub(crate) async fn load<R: Runtime>(
    app: AppHandle<R>,
    db_instances: State<'_, DbInstances>,
    options: LoadOptions,
) -> Result<String, Error> {
    let path = options.path.clone();

    // Idempotent: a connection already open for this path is shared, and this
    // caller becomes one more holder of it — otherwise its later close() would
    // drop the connection out from under everyone else.
    {
        let mut instances = db_instances.0.lock().await;
        if let Some(entry) = instances.get_mut(&path) {
            entry.1 += 1;
            return Ok(path);
        }
    }

    let turso = app.state::<Turso>().inner();
    let base_path = turso.base_path();

    // Use provided encryption, or fall back to plugin default
    let encryption = options.encryption.or_else(|| turso.encryption().cloned());

    let conn =
        DbConnection::connect(&path, encryption, base_path, &options.experimental).await?;

    let mut instances = db_instances.0.lock().await;
    // Two loads can race between the check above and the connect: the loser
    // joins the winner's connection instead of replacing it.
    if let Some(entry) = instances.get_mut(&path) {
        entry.1 += 1;
        drop(instances);
        conn.close().await;
        return Ok(path);
    }
    instances.insert(path.clone(), (Arc::new(conn), 1));

    Ok(path)
}

/// Execute a query that doesn't return rows
#[command]
pub(crate) async fn execute(
    db_instances: State<'_, DbInstances>,
    db: String,
    query: String,
    values: Vec<JsonValue>,
) -> Result<QueryResult, Error> {
    let conn = {
        let instances = db_instances.0.lock().await;
        instances
            .get(&db)
            .ok_or_else(|| Error::DatabaseNotLoaded(db.clone()))?
            .0
            .clone()
    };
    conn.execute(&query, values).await
}

/// Execute a query that returns rows
#[command]
pub(crate) async fn select(
    db_instances: State<'_, DbInstances>,
    db: String,
    query: String,
    values: Vec<JsonValue>,
) -> Result<Vec<IndexMap<String, JsonValue>>, Error> {
    let conn = {
        let instances = db_instances.0.lock().await;
        instances
            .get(&db)
            .ok_or_else(|| Error::DatabaseNotLoaded(db.clone()))?
            .0
            .clone()
    };
    conn.select(&query, values).await
}

/// Execute multiple SQL statements atomically inside a single transaction.
#[command]
pub(crate) async fn batch(
    db_instances: State<'_, DbInstances>,
    db: String,
    queries: Vec<String>,
) -> Result<(), Error> {
    let conn = {
        let instances = db_instances.0.lock().await;
        instances
            .get(&db)
            .ok_or_else(|| Error::DatabaseNotLoaded(db.clone()))?
            .0
            .clone()
    };
    conn.batch(queries).await
}

/// Close a database connection (one holder's reference to it)
#[command]
pub(crate) async fn close(
    db_instances: State<'_, DbInstances>,
    db: Option<String>,
) -> Result<bool, Error> {
    let mut closing: Vec<Arc<DbConnection>> = Vec::new();
    {
        let mut instances = db_instances.0.lock().await;

        if let Some(db) = db {
            // A path held by several callers stays open until the last one
            // closes it; only then does the connection leave the registry.
            let last = match instances.get_mut(&db) {
                Some(entry) if entry.1 > 1 => {
                    entry.1 -= 1;
                    false
                }
                Some(_) => true,
                None => false,
            };
            if last {
                if let Some((conn, _)) = instances.remove(&db) {
                    closing.push(conn);
                }
            }
        } else {
            // Close all connections: an explicit drain ignores the holder
            // counts, which is what closing everything means.
            for (_, (conn, _)) in instances.drain() {
                closing.push(conn);
            }
        }
    }

    // Outside the lock: dropping the connection can take a moment, and a load
    // for another path must not queue behind it.
    for conn in closing {
        conn.close().await;
    }

    Ok(true)
}

/// Ping command (for backwards compatibility)
#[command]
pub(crate) async fn ping<R: Runtime>(
    app: AppHandle<R>,
    payload: PingRequest,
) -> Result<PingResponse, Error> {
    let turso = app.state::<Turso>().inner();
    turso.ping(payload)
}

/// Get plugin config info
#[command]
pub(crate) async fn get_config<R: Runtime>(app: AppHandle<R>) -> Result<ConfigInfo, Error> {
    let turso = app.state::<Turso>().inner();
    Ok(ConfigInfo {
        encrypted: turso.encryption().is_some(),
    })
}

/// Config info returned to frontend
#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct ConfigInfo {
    pub encrypted: bool,
}
