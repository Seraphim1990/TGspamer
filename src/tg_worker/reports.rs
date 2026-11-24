use std::time::Duration;

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use chrono_tz::{Europe::Kyiv, Tz};
use tokio::sync::mpsc;

#[derive(Clone, Debug)]
pub struct Metrics {
    pub runtime: Duration,
    pub gas: Option<f64>,
    pub observed_only: bool,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            runtime: Duration::ZERO,
            gas: Some(0.0),
            observed_only: false,
        }
    }
}

impl Metrics {
    fn add(&mut self, other: Self) {
        self.runtime += other.runtime;
        self.gas = self.gas.zip(other.gas).map(|(a, b)| a + b);
        self.observed_only |= other.observed_only;
    }
}

pub enum ReportEvent {
    Stopped(Metrics),
    // Uses the same queue as Stopped: all completed runs before this snapshot
    // are processed before publishing/resetting the day's accumulated totals.
    Snapshot(Metrics),
}

pub fn fmt_duration(d: Duration) -> String {
    let s = d.as_secs();
    format!("{} год {:02} хв {:02} с", s / 3600, (s % 3600) / 60, s % 60)
}

pub fn fmt_gas(gas: Option<f64>) -> String {
    gas.map(|v| format!("{v:.2} м³"))
        .unwrap_or_else(|| "недоступно (не задано таблицю витрат)".into())
}

/// Every reporting day runs from 07:00 Kyiv to the following 07:00.
/// Calendar dates (rather than a fixed 24h timer) preserve DST transitions.
pub fn next_deadline(now: DateTime<Utc>) -> DateTime<Tz> {
    let local = now.with_timezone(&Kyiv);
    let today = local.date_naive();
    let at_seven = |date: NaiveDate| {
        Kyiv.from_local_datetime(&date.and_hms_opt(7, 0, 0).unwrap())
            .single()
            .unwrap()
    };
    let deadline = at_seven(today);
    if deadline > local {
        deadline
    } else {
        at_seven(today.succ_opt().unwrap())
    }
}

fn report_text(date: NaiveDate, stats: &Metrics, first: bool) -> String {
    let mut text = format!(
        "Звіт за {} (07:00–07:00, Київ)\nЧас роботи: {}\nОрієнтовно спожито газу: {}",
        date.format("%d.%m.%Y"),
        fmt_duration(stats.runtime),
        fmt_gas(stats.gas)
    );
    if first {
        text.push_str("\nПерший звіт: дані від запуску програми.");
    } else if stats.observed_only {
        text.push_str("\nДані від початку спостереження.");
    }
    text
}

pub fn spawn_report_worker(
    events: mpsc::UnboundedReceiver<ReportEvent>,
    requests: mpsc::UnboundedSender<()>,
    notify: mpsc::UnboundedSender<String>,
) {
    tokio::spawn(report_loop(
        events,
        requests,
        notify,
        next_deadline(Utc::now()),
        Utc::now,
    ));
}

async fn report_loop(
    mut events: mpsc::UnboundedReceiver<ReportEvent>,
    requests: mpsc::UnboundedSender<()>,
    notify: mpsc::UnboundedSender<String>,
    mut deadline: DateTime<Tz>,
    clock: impl Fn() -> DateTime<Utc>,
) {
    let mut totals = Metrics::default();
    let mut pending = false;
    let mut first = true;
    loop {
        // Recheck the wall clock at least every 30 seconds to handle clock
        // adjustments; normally the final sleep expires exactly at 07:00.
        let delay = (deadline.with_timezone(&Utc) - clock())
            .to_std()
            .unwrap_or(Duration::ZERO)
            .min(Duration::from_secs(30));
        tokio::select! {
            event = events.recv() => match event {
                Some(ReportEvent::Stopped(stats)) => totals.add(stats),
                Some(ReportEvent::Snapshot(stats)) => {
                    totals.add(stats);
                    let date = deadline.date_naive().pred_opt().unwrap();
                    let _ = notify.send(report_text(date, &totals, first));
                    totals = Metrics::default();
                    first = false;
                    pending = false;
                    deadline = next_deadline(clock());
                }
                None => break,
            },
            _ = tokio::time::sleep(delay), if !pending => {
                if clock() >= deadline {
                    if requests.send(()).is_err() { break; }
                    pending = true;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_uses_kyiv_and_previous_reporting_date() {
        let before = DateTime::parse_from_rfc3339("2026-11-24T04:59:59Z")
            .unwrap()
            .with_timezone(&Utc);
        let deadline = next_deadline(before);
        assert_eq!(deadline.to_rfc3339(), "2026-11-24T07:00:00+02:00");
        assert_eq!(
            next_deadline(deadline.with_timezone(&Utc))
                .date_naive()
                .to_string(),
            "2026-11-25"
        );
        let text = report_text(
            deadline.date_naive().pred_opt().unwrap(),
            &Metrics::default(),
            false,
        );
        assert!(text.contains("Звіт за 23.11.2026"));
    }

    #[test]
    fn schedule_tracks_dst_calendar_days() {
        for (start, hours) in [
            ("2026-03-28T07:00:00+02:00", 23),
            ("2026-10-24T07:00:00+03:00", 25),
        ] {
            let now = DateTime::parse_from_rfc3339(start)
                .unwrap()
                .with_timezone(&Utc);
            assert_eq!(
                (next_deadline(now).with_timezone(&Utc) - now).num_hours(),
                hours
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn worker_requests_snapshot_adds_completed_runs_and_resets_daily_totals() {
        use std::sync::{Arc, Mutex};
        let time = Arc::new(Mutex::new(
            DateTime::parse_from_rfc3339("2026-11-24T05:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        ));
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let (request_tx, mut requests) = mpsc::unbounded_channel();
        let (notify_tx, mut messages) = mpsc::unbounded_channel();
        let clock = time.clone();
        let deadline = time.lock().unwrap().with_timezone(&Kyiv);
        let task = tokio::spawn(report_loop(
            event_rx,
            request_tx,
            notify_tx,
            deadline,
            move || *clock.lock().unwrap(),
        ));
        let stats = |seconds, gas| Metrics {
            runtime: Duration::from_secs(seconds),
            gas: Some(gas),
            observed_only: false,
        };
        event_tx
            .send(ReportEvent::Stopped(stats(1200, 10.0)))
            .unwrap();
        event_tx
            .send(ReportEvent::Stopped(stats(1800, 15.0)))
            .unwrap();
        requests.recv().await.unwrap();
        // A stop can be queued while the snapshot request is in flight.
        event_tx
            .send(ReportEvent::Stopped(stats(600, 5.0)))
            .unwrap();
        event_tx
            .send(ReportEvent::Snapshot(stats(300, 2.5)))
            .unwrap();
        let report = messages.recv().await.unwrap();
        assert!(report.contains("Звіт за 23.11.2026"));
        assert!(report.contains("1 год 05 хв 00 с"));
        assert!(report.contains("32.50 м³"));
        assert!(report.contains("Перший звіт"));

        // Only work after the previous snapshot belongs in the second day.
        event_tx
            .send(ReportEvent::Stopped(stats(600, 4.0)))
            .unwrap();
        *time.lock().unwrap() += chrono::Duration::days(1);
        tokio::time::advance(Duration::from_secs(30)).await;
        requests.recv().await.unwrap();
        event_tx
            .send(ReportEvent::Snapshot(Metrics::default()))
            .unwrap();
        let report = messages.recv().await.unwrap();
        assert!(report.contains("Звіт за 24.11.2026"));
        assert!(report.contains("0 год 10 хв 00 с"));
        assert!(report.contains("4.00 м³"));
        assert!(!report.contains("Перший звіт"));
        assert!(requests.try_recv().is_err());

        // A day with no runs still produces a zero report.
        *time.lock().unwrap() += chrono::Duration::days(1);
        tokio::time::advance(Duration::from_secs(30)).await;
        requests.recv().await.unwrap();
        event_tx
            .send(ReportEvent::Snapshot(Metrics::default()))
            .unwrap();
        let report = messages.recv().await.unwrap();
        assert!(report.contains("0 год 00 хв 00 с"));
        assert!(report.contains("0.00 м³"));
        drop(event_tx);
        task.await.unwrap();
    }
}
