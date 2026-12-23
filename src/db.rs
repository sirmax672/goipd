use std::{
    fs,
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{
    Connection, Row, Sqlite, SqliteConnection, SqlitePool, Transaction,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteSynchronous},
};
use uuid::Uuid;

use crate::error::{Error, Result};

#[derive(Clone)]
pub struct Db {
    pool: SqlitePool,
    webhook_count: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Transport {
    Udp,
    Http,
}

impl Transport {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Udp => "udp",
            Self::Http => "http",
        }
    }
}

impl FromStr for Transport {
    type Err = Error;
    fn from_str(value: &str) -> Result<Self> {
        match value {
            "udp" => Ok(Self::Udp),
            "http" => Ok(Self::Http),
            _ => Err(Error::Protocol(format!("unknown transport {value}"))),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NewJob {
    pub gateway: String,
    pub line: u16,
    pub transport: Transport,
    pub to: String,
    pub text: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct Job {
    pub id: Uuid,
    pub status: String,
    pub gateway: String,
    pub line: u16,
    pub transport: Transport,
    pub to: String,
    #[serde(skip_serializing)]
    pub text: String,
    pub response: Option<Value>,
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct IncomingSms {
    pub cursor: i64,
    pub event_id: String,
    pub received_at: DateTime<Utc>,
    pub gateway: String,
    pub from: Option<String>,
    pub text: Option<String>,
}

#[derive(Debug)]
pub struct Delivery {
    pub event_id: Uuid,
    pub webhook_index: usize,
    pub payload: String,
    pub attempts: u32,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct CleanupResult {
    pub jobs: u64,
    pub events: u64,
}

impl Db {
    pub async fn connect(path: &Path, webhook_count: usize) -> Result<Self> {
        Self::open(path, webhook_count, true).await
    }

    pub async fn connect_for_backup(path: &Path, webhook_count: usize) -> Result<Self> {
        Self::open(path, webhook_count, false).await
    }

    async fn open(path: &Path, webhook_count: usize, recover: bool) -> Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await?;
        let db = Self {
            pool,
            webhook_count,
        };
        sqlx::migrate!("./migrations").run(&db.pool).await?;
        if recover {
            db.recover_interrupted_work().await?;
        }
        Ok(db)
    }

    async fn recover_interrupted_work(&self) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let reason = "GoIP may have accepted the SMS before the service stopped";
        let interrupted: Vec<(String, String, u16)> = sqlx::query_as(
            "UPDATE jobs SET status='uncertain', error=?, updated_at=? \
             WHERE status='sending' RETURNING id,gateway,line",
        )
        .bind(reason)
        .bind(Utc::now())
        .fetch_all(tx.connection())
        .await?;
        sqlx::query("UPDATE webhook_deliveries SET status='pending' WHERE status='delivering'")
            .execute(tx.connection())
            .await?;
        for (id, gateway, line) in interrupted {
            self.insert_event(
                &mut tx,
                "message.status.changed",
                &gateway,
                Some(line),
                json!({"message_id":id,"status":"uncertain","response":null,"error":reason}),
                None,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn enqueue(
        &self,
        input: &NewJob,
        idempotency_key: Option<&str>,
        queue_limit: u32,
    ) -> Result<Job> {
        let mut tx = self.pool.begin().await?;
        if let Some(key) = idempotency_key
            && let Some(row) = sqlx::query("SELECT * FROM jobs WHERE idempotency_key=?")
                .bind(key)
                .fetch_optional(tx.connection())
                .await?
        {
            let existing = job_from_row(&row)?;
            if existing.gateway == input.gateway
                && existing.line == input.line
                && existing.transport == input.transport
                && existing.to == input.to
                && existing.text == input.text
            {
                return Ok(existing);
            }
            return Err(Error::Conflict);
        }
        let queued: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE status IN ('queued','sending')")
                .fetch_one(tx.connection())
                .await?;
        if queued >= i64::from(queue_limit) {
            return Err(Error::QueueFull);
        }
        let id = Uuid::new_v4();
        let now = Utc::now();
        sqlx::query("INSERT INTO jobs(id,idempotency_key,status,gateway,line,transport,destination,text,created_at,updated_at) VALUES(?,?,'queued',?,?,?,?,?,?,?)")
            .bind(id.to_string()).bind(idempotency_key).bind(&input.gateway).bind(input.line).bind(input.transport.as_str()).bind(&input.to).bind(&input.text).bind(now).bind(now).execute(tx.connection()).await?;
        self.insert_event(
            &mut tx,
            "message.status.changed",
            &input.gateway,
            Some(input.line),
            json!({"message_id":id,"status":"queued"}),
            None,
        )
        .await?;
        tx.commit().await?;
        self.get_job(id).await
    }

    pub async fn get_job(&self, id: Uuid) -> Result<Job> {
        let row = sqlx::query("SELECT * FROM jobs WHERE id=?")
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await?
            .ok_or(Error::NotFound)?;
        job_from_row(&row)
    }

    pub async fn claim_job(&self) -> Result<Option<Job>> {
        let mut tx = self.pool.begin().await?;
        let Some(row) =
            sqlx::query("SELECT * FROM jobs WHERE status='queued' ORDER BY created_at LIMIT 1")
                .fetch_optional(tx.connection())
                .await?
        else {
            return Ok(None);
        };
        let id: Uuid = row
            .try_get::<String, _>("id")?
            .parse()
            .map_err(|e| Error::Protocol(format!("invalid stored UUID: {e}")))?;
        let changed = sqlx::query(
            "UPDATE jobs SET status='sending',updated_at=? WHERE id=? AND status='queued'",
        )
        .bind(Utc::now())
        .bind(id.to_string())
        .execute(tx.connection())
        .await?
        .rows_affected();
        if changed == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
        tx.commit().await?;
        self.get_job(id).await.map(Some)
    }

    pub async fn finish_job(&self, job: &Job, response: Value) -> Result<()> {
        self.transition(job, "sent", Some(response), None).await
    }
    pub async fn fail_job(&self, job: &Job, error: String) -> Result<()> {
        self.transition(job, "failed", None, Some(error)).await
    }

    pub(crate) async fn mark_job_uncertain(&self, job: &Job, error: String) -> Result<()> {
        self.transition(job, "uncertain", None, Some(error)).await
    }

    async fn transition(
        &self,
        job: &Job,
        status: &str,
        response: Option<Value>,
        error: Option<String>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("UPDATE jobs SET status=?,response=?,error=?,updated_at=? WHERE id=?")
            .bind(status)
            .bind(response.as_ref().map(Value::to_string))
            .bind(&error)
            .bind(Utc::now())
            .bind(job.id.to_string())
            .execute(tx.connection())
            .await?;
        self.insert_event(
            &mut tx,
            "message.status.changed",
            &job.gateway,
            Some(job.line),
            json!({"message_id":job.id,"status":status,"response":response,"error":error}),
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn publish_gateway_event(
        &self,
        event_type: &str,
        gateway: &str,
        line: Option<u16>,
        data: Value,
    ) -> Result<()> {
        self.publish_gateway_event_with_receipt(event_type, gateway, line, data, None)
            .await
    }

    pub(crate) async fn publish_gateway_event_with_receipt(
        &self,
        event_type: &str,
        gateway: &str,
        line: Option<u16>,
        data: Value,
        receipt_key: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        self.insert_event(&mut tx, event_type, gateway, line, data, receipt_key)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn insert_event(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        event_type: &str,
        gateway: &str,
        line: Option<u16>,
        data: Value,
        receipt_key: Option<&str>,
    ) -> Result<()> {
        let id = Uuid::new_v4();
        let now = Utc::now();
        let payload = json!({"event_id":id,"event_type":event_type,"occurred_at":now,"gateway":gateway,"line":line,"data":data}).to_string();
        let inserted = sqlx::query(
            "INSERT INTO events(id,event_type,payload,created_at,receipt_key) VALUES(?,?,?,?,?) \
             ON CONFLICT(receipt_key) DO NOTHING",
        )
        .bind(id.to_string())
        .bind(event_type)
        .bind(&payload)
        .bind(now)
        .bind(receipt_key)
        .execute(tx.connection())
        .await?;
        if inserted.rows_affected() == 0 {
            return Ok(());
        }
        for index in 0..self.webhook_count {
            sqlx::query("INSERT INTO webhook_deliveries(event_id,webhook_index,next_attempt_at) VALUES(?,?,?)").bind(id.to_string()).bind(index as i64).bind(now).execute(tx.connection()).await?;
        }
        Ok(())
    }

    pub async fn incoming_sms(&self, after: i64, limit: i64) -> Result<Vec<IncomingSms>> {
        Ok(sqlx::query_as(
            r#"SELECT i.cursor, e.id AS event_id, e.created_at AS received_at,
                      json_extract(e.payload, '$.gateway') AS gateway,
                      json_extract(e.payload, '$.data.message.attributes.source_number') AS "from",
                      json_extract(e.payload, '$.data.message.attributes.message') AS text
               FROM inbox_cursors i JOIN events e ON e.id = i.event_id
               WHERE i.cursor > ? ORDER BY i.cursor LIMIT ?"#,
        )
        .bind(after)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn next_delivery(&self) -> Result<Option<Delivery>> {
        let row = sqlx::query(
            "UPDATE webhook_deliveries SET status='delivering' WHERE rowid=(SELECT rowid FROM webhook_deliveries WHERE status='pending' AND next_attempt_at<=? ORDER BY next_attempt_at LIMIT 1) AND status='pending' RETURNING event_id,webhook_index,attempts",
        )
        .bind(Utc::now())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let event_id: Uuid = row
            .try_get::<String, _>("event_id")?
            .parse()
            .map_err(|e| Error::Protocol(format!("invalid event UUID: {e}")))?;
        let webhook_index = row.try_get::<i64, _>("webhook_index")? as usize;
        let payload = match sqlx::query_scalar("SELECT payload FROM events WHERE id=?")
            .bind(event_id.to_string())
            .fetch_one(&self.pool)
            .await
        {
            Ok(payload) => payload,
            Err(error) => {
                let _ = sqlx::query("UPDATE webhook_deliveries SET status='pending' WHERE event_id=? AND webhook_index=? AND status='delivering'")
                    .bind(event_id.to_string())
                    .bind(webhook_index as i64)
                    .execute(&self.pool)
                    .await;
                return Err(error.into());
            }
        };
        let delivery = Delivery {
            event_id,
            webhook_index,
            payload,
            attempts: row.try_get::<i64, _>("attempts")? as u32,
        };
        Ok(Some(delivery))
    }

    pub async fn delivery_succeeded(&self, delivery: &Delivery) -> Result<()> {
        sqlx::query("UPDATE webhook_deliveries SET status='delivered',attempts=attempts+1,last_error=NULL WHERE event_id=? AND webhook_index=?").bind(delivery.event_id.to_string()).bind(delivery.webhook_index as i64).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn delivery_failed(
        &self,
        delivery: &Delivery,
        max_attempts: u32,
        error: &str,
    ) -> Result<()> {
        let attempts = delivery.attempts + 1;
        let status = if attempts >= max_attempts {
            "failed"
        } else {
            "pending"
        };
        let exponential = 2_u64.saturating_pow(attempts.min(10)).min(900);
        let jitter = rand::random_range(0..=exponential / 4 + 1);
        let next = Utc::now() + chrono::Duration::seconds((exponential + jitter) as i64);
        sqlx::query("UPDATE webhook_deliveries SET status=?,attempts=?,next_attempt_at=?,last_error=? WHERE event_id=? AND webhook_index=?")
            .bind(status).bind(attempts).bind(next).bind(error.chars().take(500).collect::<String>()).bind(delivery.event_id.to_string()).bind(delivery.webhook_index as i64).execute(&self.pool).await?;
        Ok(())
    }

    pub async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }
    pub async fn queue_depth(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE status IN ('queued','sending')")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn pending_webhooks(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT COUNT(*) FROM webhook_deliveries WHERE status IN ('pending','delivering')",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn failed_webhooks(&self) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COUNT(*) FROM webhook_deliveries WHERE status='failed'")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub async fn database_bytes(&self) -> Result<i64> {
        let page_count: i64 = sqlx::query_scalar("PRAGMA page_count")
            .fetch_one(&self.pool)
            .await?;
        let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
            .fetch_one(&self.pool)
            .await?;
        Ok(page_count.saturating_mul(page_size))
    }

    pub async fn oldest_queued_seconds(&self) -> Result<i64> {
        let created: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT MIN(created_at) FROM jobs WHERE status IN ('queued','sending')",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(created.map_or(0, |value| (Utc::now() - value).num_seconds().max(0)))
    }

    pub async fn cleanup(&self, retention_days: u64, batch_size: u32) -> Result<CleanupResult> {
        let cutoff = Utc::now() - chrono::Duration::days(retention_days as i64);
        let mut tx = self.pool.begin().await?;
        let jobs = sqlx::query(
            "DELETE FROM jobs WHERE id IN (SELECT id FROM jobs WHERE status IN ('sent','failed','uncertain') AND updated_at<? ORDER BY updated_at LIMIT ?)",
        )
        .bind(cutoff)
        .bind(i64::from(batch_size))
        .execute(tx.connection())
        .await?
        .rows_affected();
        let event_ids: Vec<String> = sqlx::query_scalar(
            "SELECT e.id FROM events e WHERE e.created_at<? AND NOT EXISTS (SELECT 1 FROM webhook_deliveries d WHERE d.event_id=e.id AND d.status IN ('pending','delivering')) ORDER BY e.created_at LIMIT ?",
        )
        .bind(cutoff)
        .bind(i64::from(batch_size))
        .fetch_all(tx.connection())
        .await?;
        for id in &event_ids {
            sqlx::query("DELETE FROM webhook_deliveries WHERE event_id=?")
                .bind(id)
                .execute(tx.connection())
                .await?;
            sqlx::query("DELETE FROM events WHERE id=?")
                .bind(id)
                .execute(tx.connection())
                .await?;
        }
        tx.commit().await?;
        Ok(CleanupResult {
            jobs,
            events: event_ids.len() as u64,
        })
    }

    pub async fn backup(&self, directory: &Path) -> Result<PathBuf> {
        fs::create_dir_all(directory).map_err(Error::Io)?;
        let timestamp = Utc::now().format("%Y%m%dT%H%M%SZ");
        let nonce = Uuid::new_v4();
        let final_path = directory.join(format!("goipd-{timestamp}-{nonce}.sqlite3"));
        let temporary = directory.join(format!(".goipd-{timestamp}-{}.tmp", Uuid::new_v4()));
        let temporary_string = temporary.to_string_lossy().into_owned();
        let result: Result<()> = async {
            sqlx::query("VACUUM INTO ?")
                .bind(&temporary_string)
                .execute(&self.pool)
                .await?;
            let options = SqliteConnectOptions::new()
                .filename(&temporary)
                .read_only(true);
            let mut connection = SqliteConnection::connect_with(&options).await?;
            let check: String = sqlx::query_scalar("PRAGMA quick_check")
                .fetch_one(&mut connection)
                .await?;
            if check != "ok" {
                return Err(Error::Protocol(format!(
                    "backup integrity check failed: {check}"
                )));
            }
            connection.close().await?;
            fs::File::open(&temporary).map_err(Error::Io)?.sync_all()?;
            fs::rename(&temporary, &final_path).map_err(Error::Io)?;
            if let Ok(handle) = fs::File::open(directory) {
                let _ = handle.sync_all();
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        Ok(final_path)
    }
}

fn job_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<Job> {
    Ok(Job {
        id: row
            .try_get::<String, _>("id")?
            .parse()
            .map_err(|e| Error::Protocol(format!("invalid stored UUID: {e}")))?,
        status: row.try_get("status")?,
        gateway: row.try_get("gateway")?,
        line: row.try_get::<i64, _>("line")? as u16,
        transport: row.try_get::<String, _>("transport")?.parse()?,
        to: row.try_get("destination")?,
        text: row.try_get("text")?,
        response: row
            .try_get::<Option<String>, _>("response")?
            .map(|v| serde_json::from_str(&v))
            .transpose()?,
        error: row.try_get("error")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

trait TransactionConnection {
    fn connection(&mut self) -> &mut SqliteConnection;
}

impl TransactionConnection for Transaction<'_, Sqlite> {
    fn connection(&mut self) -> &mut SqliteConnection {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn inbox_cursor_advances_after_deduplication_and_retention() {
        let dir = tempdir().unwrap();
        let db = Db::connect(&dir.path().join("test.db"), 0).await.unwrap();
        let data = json!({"message":{"attributes":{"source_number":"123","message":"Привет"}}});
        for _ in 0..2 {
            db.publish_gateway_event_with_receipt(
                "gateway.receive",
                "g",
                None,
                data.clone(),
                Some("same"),
            )
            .await
            .unwrap();
        }
        db.publish_gateway_event("gateway.request", "g", None, json!({}))
            .await
            .unwrap();
        let page = db.incoming_sms(0, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].from.as_deref(), Some("123"));
        assert_eq!(page[0].text.as_deref(), Some("Привет"));
        let cursor = page[0].cursor;
        assert!(db.incoming_sms(cursor, 10).await.unwrap().is_empty());
        sqlx::query("DELETE FROM events")
            .execute(&db.pool)
            .await
            .unwrap();
        db.publish_gateway_event("gateway.receive", "g", None, data)
            .await
            .unwrap();
        assert!(db.incoming_sms(cursor, 1).await.unwrap()[0].cursor > cursor);
    }

    #[tokio::test]
    async fn jobs_are_idempotent_and_restart_safe() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("test.db");
        let db = Db::connect(&path, 1).await.unwrap();
        let input = NewJob {
            gateway: "g".into(),
            line: 1,
            transport: Transport::Udp,
            to: "001".into(),
            text: "hello".into(),
        };
        let first = db.enqueue(&input, Some("key"), 10).await.unwrap();
        assert_eq!(
            first.id,
            db.enqueue(&input, Some("key"), 10).await.unwrap().id
        );
        assert!(matches!(
            db.enqueue(
                &NewJob {
                    text: "different".into(),
                    ..input.clone()
                },
                Some("key"),
                10
            )
            .await,
            Err(Error::Conflict)
        ));
        let claimed = db.claim_job().await.unwrap().unwrap();
        assert_eq!(claimed.status, "sending");
        let second = db.enqueue(&input, Some("second"), 10).await.unwrap();
        drop(db);
        let db = Db::connect(&path, 1).await.unwrap();
        assert_eq!(db.get_job(first.id).await.unwrap().status, "uncertain");
        assert_eq!(
            db.enqueue(&input, Some("key"), 10).await.unwrap().id,
            first.id
        );
        assert_eq!(db.claim_job().await.unwrap().unwrap().id, second.id);
        assert!(db.claim_job().await.unwrap().is_none());
        let mut recovered_events = 0;
        while let Some(delivery) = db.next_delivery().await.unwrap() {
            let payload: Value = serde_json::from_str(&delivery.payload).unwrap();
            if payload["data"]["status"] == "uncertain" {
                assert_eq!(payload["data"]["message_id"], first.id.to_string());
                recovered_events += 1;
            }
            db.delivery_succeeded(&delivery).await.unwrap();
        }
        assert_eq!(recovered_events, 1);
    }

    #[tokio::test]
    async fn webhook_delivery_is_claimed_once() {
        let dir = tempdir().unwrap();
        let db = Db::connect(&dir.path().join("test.db"), 1).await.unwrap();
        db.publish_gateway_event("gateway.state", "g", None, json!({}))
            .await
            .unwrap();
        let (left, right) = tokio::join!(db.next_delivery(), db.next_delivery());
        assert_eq!(
            usize::from(left.unwrap().is_some()) + usize::from(right.unwrap().is_some()),
            1
        );
    }

    #[tokio::test]
    async fn upgrades_a_legacy_database() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("legacy.db");
        let mut connection =
            SqliteConnection::connect(&format!("sqlite://{}?mode=rwc", path.to_string_lossy()))
                .await
                .unwrap();
        sqlx::query("CREATE TABLE jobs (id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE, status TEXT NOT NULL, gateway TEXT NOT NULL, line INTEGER NOT NULL, transport TEXT NOT NULL, destination TEXT NOT NULL, text TEXT NOT NULL, response TEXT, error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)")
            .execute(&mut connection)
            .await
            .unwrap();
        connection.close().await.unwrap();
        let db = Db::connect(&path, 0).await.unwrap();
        db.ping().await.unwrap();
        let applied: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(applied, 3);
    }

    #[tokio::test]
    async fn cleanup_preserves_pending_deliveries() {
        let dir = tempdir().unwrap();
        let db = Db::connect(&dir.path().join("test.db"), 1).await.unwrap();
        let input = NewJob {
            gateway: "g".into(),
            line: 1,
            transport: Transport::Udp,
            to: "001".into(),
            text: "hello".into(),
        };
        let job = db.enqueue(&input, None, 10).await.unwrap();
        let old = Utc::now() - chrono::Duration::days(100);
        sqlx::query("UPDATE jobs SET status='sent',updated_at=? WHERE id=?")
            .bind(old)
            .bind(job.id.to_string())
            .execute(&db.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE events SET created_at=?")
            .bind(old)
            .execute(&db.pool)
            .await
            .unwrap();
        let result = db.cleanup(90, 100).await.unwrap();
        assert_eq!(result.jobs, 1);
        assert_eq!(result.events, 0);
        let delivery = db.next_delivery().await.unwrap().unwrap();
        db.delivery_succeeded(&delivery).await.unwrap();
        assert_eq!(db.cleanup(90, 100).await.unwrap().events, 1);
    }

    #[tokio::test]
    async fn backup_connection_does_not_requeue_live_work() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("test.db");
        let db = Db::connect(&path, 0).await.unwrap();
        let input = NewJob {
            gateway: "g".into(),
            line: 1,
            transport: Transport::Udp,
            to: "001".into(),
            text: "hello".into(),
        };
        let job = db.enqueue(&input, None, 10).await.unwrap();
        db.claim_job().await.unwrap().unwrap();
        let backup_connection = Db::connect_for_backup(&path, 0).await.unwrap();
        backup_connection.ping().await.unwrap();
        assert_eq!(db.get_job(job.id).await.unwrap().status, "sending");
    }
}
