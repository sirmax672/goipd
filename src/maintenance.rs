use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use chrono::{DateTime, Datelike, Utc};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::{config::Config, db::Db, metrics::Metrics};

pub async fn run(config: Arc<Config>, db: Db, metrics: Arc<Metrics>, cancel: CancellationToken) {
    let maintenance_interval = Duration::from_secs(config.maintenance.interval_seconds);
    let backup_interval = Duration::from_secs(config.maintenance.backup_interval_seconds);
    let mut next_backup = Instant::now();
    loop {
        if cancel.is_cancelled() {
            return;
        }
        match db
            .cleanup(
                config.maintenance.retention_days,
                config.maintenance.cleanup_batch_size,
            )
            .await
        {
            Ok(result) => {
                metrics
                    .maintenance_jobs_deleted
                    .fetch_add(result.jobs, Ordering::Relaxed);
                metrics
                    .maintenance_events_deleted
                    .fetch_add(result.events, Ordering::Relaxed);
                if result.jobs > 0 || result.events > 0 {
                    info!(
                        jobs = result.jobs,
                        events = result.events,
                        "expired data removed"
                    );
                }
            }
            Err(error) => error!(%error, "maintenance cleanup failed"),
        }
        if let Some(directory) = &config.maintenance.backup_directory {
            if Instant::now() >= next_backup {
                create_backup(&db, &metrics, directory, &config).await;
                next_backup = Instant::now() + backup_interval;
            }
        }
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(maintenance_interval) => {}
        }
    }
}

async fn create_backup(db: &Db, metrics: &Metrics, directory: &Path, config: &Config) {
    let started = Instant::now();
    match db.backup(directory).await {
        Ok(path) => {
            let size = fs::metadata(&path).map(|value| value.len()).unwrap_or(0);
            metrics.backup_last_success_seconds.store(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
                Ordering::Relaxed,
            );
            metrics
                .backup_duration_milliseconds
                .store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
            metrics.backup_size_bytes.store(size, Ordering::Relaxed);
            if let Err(error) = rotate_backups(
                directory,
                config.maintenance.backup_daily_copies,
                config.maintenance.backup_weekly_copies,
            ) {
                metrics.backup_failures.fetch_add(1, Ordering::Relaxed);
                error!(%error, "backup rotation failed");
            }
            info!(path=%path.display(),size,"database backup completed");
        }
        Err(error) => {
            metrics.backup_failures.fetch_add(1, Ordering::Relaxed);
            error!(%error, "database backup failed");
        }
    }
}

fn rotate_backups(directory: &Path, daily: usize, weekly: usize) -> std::io::Result<()> {
    let mut backups: Vec<(PathBuf, DateTime<Utc>)> = fs::read_dir(directory)?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let path = entry.path();
            let name = path.file_name()?.to_str()?;
            let backup_name = name.strip_prefix("goipd-")?.strip_suffix(".sqlite3")?;
            let timestamp = backup_name.get(..16)?;
            let parsed = chrono::NaiveDateTime::parse_from_str(timestamp, "%Y%m%dT%H%M%SZ")
                .ok()?
                .and_utc();
            Some((path, parsed))
        })
        .collect();
    backups.sort_by_key(|(_, timestamp)| std::cmp::Reverse(*timestamp));
    let mut keep = HashSet::new();
    let mut days = HashSet::new();
    for (path, timestamp) in &backups {
        if days.len() < daily && days.insert(timestamp.date_naive()) {
            keep.insert(path.clone());
        }
    }
    let mut weeks = HashSet::new();
    for (path, timestamp) in &backups {
        if days.contains(&timestamp.date_naive()) {
            continue;
        }
        let week = (timestamp.iso_week().year(), timestamp.iso_week().week());
        if weeks.len() < weekly && weeks.insert(week) {
            keep.insert(path.clone());
        }
    }
    for (path, _) in backups {
        if !keep.contains(&path) {
            fs::remove_file(path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn backup_is_valid() {
        let directory = tempdir().unwrap();
        let db = Db::connect(&directory.path().join("source.sqlite3"), 0)
            .await
            .unwrap();
        let backup = db.backup(directory.path()).await.unwrap();
        assert!(backup.exists());
        let restored = Db::connect(&backup, 0).await.unwrap();
        restored.ping().await.unwrap();
    }

    #[test]
    fn rotation_keeps_daily_and_weekly_sets() {
        let directory = tempdir().unwrap();
        for day in [1, 2, 3, 4, 5, 6, 7, 8, 15, 22, 29] {
            fs::write(
                directory
                    .path()
                    .join(format!("goipd-202606{day:02}T000000Z.sqlite3")),
                b"backup",
            )
            .unwrap();
        }
        rotate_backups(directory.path(), 3, 2).unwrap();
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 5);
    }
}
