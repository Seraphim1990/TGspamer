use chrono::Local;
use std::sync::Arc;
use tokio::sync::{broadcast, broadcast::error::RecvError, mpsc};
use tokio::time::Instant;

use super::gas::{GasCounter, GasCurve};
use super::reports::{Metrics, ReportEvent, fmt_duration, fmt_gas};
use crate::web_api::web_api_actor::IncomeData;

const TAG: &str = "KGU_generator_work";

struct Run {
    gas: GasCounter,
    started: Instant,
    known_start: bool,
    segment_started: Instant,
    segment_gas: f64,
    reported: bool,
}

impl Run {
    fn new(curve: GasCurve, now: Instant, known_start: bool) -> Self {
        Self {
            gas: GasCounter::new(curve, now),
            started: now,
            known_start,
            segment_started: now,
            segment_gas: 0.0,
            reported: false,
        }
    }

    fn metrics(&mut self, now: Instant) -> (Metrics, Metrics) {
        let gas = self.gas.checkpoint(now);
        let total = Metrics {
            runtime: now.duration_since(self.started),
            gas,
            observed_only: !self.known_start,
        };
        let segment = Metrics {
            runtime: now.duration_since(self.segment_started),
            gas: gas.map(|v| v - self.segment_gas),
            observed_only: !self.known_start && !self.reported,
        };
        (total, segment)
    }

    fn report(&mut self, now: Instant) -> Metrics {
        let (total, segment) = self.metrics(now);
        self.segment_started = now;
        self.segment_gas = total.gas.unwrap_or(0.0);
        self.reported = true;
        segment
    }

    fn stop(&mut self, now: Instant) -> (String, Metrics) {
        let (total, segment) = self.metrics(now);
        let work = if self.known_start {
            fmt_duration(total.runtime)
        } else {
            "невідомо (запуск був до старту програми)".into()
        };
        let suffix = if self.known_start {
            ""
        } else {
            " від початку спостереження"
        };
        let mut text = format!(
            "Час роботи: {}\nОрієнтовно спожито газу: {}{}",
            work,
            fmt_gas(total.gas),
            suffix
        );
        if self.reported {
            text.push_str(&format!(
                "\nВід останнього звіту:\nЧас роботи: {}\nОрієнтовно спожито газу: {}",
                fmt_duration(segment.runtime),
                fmt_gas(segment.gas)
            ));
        }
        (text, segment)
    }
}

/// A single actor owns both run totals and the report checkpoint. Stop and
/// snapshot events share one queue, preventing double counting at report time.
pub fn spawn_generator_monitor(
    mut data: broadcast::Receiver<Arc<IncomeData>>,
    notify: mpsc::UnboundedSender<String>,
    gas_curve: GasCurve,
    mut report_requests: mpsc::UnboundedReceiver<()>,
    report_events: mpsc::UnboundedSender<ReportEvent>,
) {
    tokio::spawn(async move {
        let mut running: Option<bool> = None;
        let mut run: Option<Run> = None;
        let mut requests_open = true;
        loop {
            let deadline = run.as_ref().map(|r| r.gas.deadline());
            let received = tokio::select! {
                biased;
                request = report_requests.recv(), if requests_open => {
                    if request.is_none() { requests_open = false; continue; }
                    let stats = run.as_mut().map(|r| r.report(Instant::now())).unwrap_or_default();
                    let _ = report_events.send(ReportEvent::Snapshot(stats));
                    continue;
                },
                result = data.recv() => result,
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    if let Some(run) = run.as_mut() { run.gas.advance(Instant::now()); }
                    continue;
                }
            };
            let pkg = match received {
                Ok(p) => p,
                Err(RecvError::Lagged(n)) => {
                    eprintln!("[monitor] пропущено {n} пакетів");
                    continue;
                }
                Err(RecvError::Closed) => break,
            };
            let instant = Instant::now();
            if let Some(run) = run.as_mut() {
                run.gas.advance(instant);
            }
            let curr = pkg
                .get(TAG)
                .copied()
                .flatten()
                .filter(|v| v.is_finite())
                .map(|v| v >= 0.5);
            // Ignore power in the shutdown packet (it is often already zero).
            if running == Some(true) && curr != Some(false) {
                if let (Some(power), Some(run)) = (pkg.get("KGU_gen_power"), run.as_mut()) {
                    run.gas.sample(*power);
                }
            }
            let Some(curr) = curr else { continue };
            if running == Some(curr) {
                continue;
            }
            let first = running.is_none();
            running = Some(curr);
            let now = Local::now();
            if curr {
                let mut current = Run::new(gas_curve.clone(), instant, !first);
                if let Some(power) = pkg.get("KGU_gen_power") {
                    current.gas.sample(*power);
                }
                run = Some(current);
                let text = if first {
                    "Генератор вже працює (станом на"
                } else {
                    "Генератор запущено:"
                };
                let _ = notify.send(format!(
                    "{} {}{}",
                    text,
                    now.format("%d.%m.%Y %H:%M:%S"),
                    if first { ")" } else { "" }
                ));
            } else if first {
                let _ = notify.send(format!(
                    "Тестовий запуск, КГУ стоїть: {}",
                    now.format("%d.%m.%Y %H:%M:%S")
                ));
            } else if let Some(mut current) = run.take() {
                let (text, segment) = current.stop(instant);
                let _ = notify.send(format!(
                    "Генератор зупинено: {}\n{}",
                    now.format("%d.%m.%Y %H:%M:%S"),
                    text
                ));
                let _ = report_events.send(ReportEvent::Stopped(segment));
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn curve() -> GasCurve {
        GasCurve::new(vec![[0.0, 12.0], [100.0, 24.0]]).unwrap()
    }

    #[test]
    fn two_reports_split_runtime_and_gas_without_resetting_run_total() {
        let now = Instant::now();
        let mut run = Run::new(curve(), now, true);
        run.gas.sample(Some(50.0));
        let first = run.report(now + Duration::from_secs(300));
        assert_eq!(first.runtime.as_secs(), 300);
        assert_eq!(first.gas, Some(1.5));
        run.gas.sample(Some(50.0));
        let second = run.report(now + Duration::from_secs(600));
        assert_eq!(second.runtime.as_secs(), 300);
        assert_eq!(second.gas, Some(1.5));
        run.gas.sample(Some(100.0));
        let (text, remainder) = run.stop(now + Duration::from_secs(900));
        assert_eq!(remainder.runtime.as_secs(), 300);
        assert_eq!(remainder.gas, Some(2.0));
        assert!(text.contains("Час роботи: 0 год 15 хв 00 с"));
        assert!(text.contains("Орієнтовно спожито газу: 5.00 м³"));
        assert!(text.contains("Від останнього звіту:\nЧас роботи: 0 год 05 хв 00 с"));
        assert_eq!(
            first.gas.unwrap() + second.gas.unwrap() + remainder.gas.unwrap(),
            5.0
        );
    }

    #[test]
    fn stop_without_report_keeps_original_message_and_resets_next_run() {
        let now = Instant::now();
        let mut run = Run::new(curve(), now, true);
        run.gas.sample(Some(100.0));
        run.gas.sample(None);
        run.gas.sample(Some(f64::NAN));
        let (text, stats) = run.stop(now + Duration::from_secs(600));
        assert_eq!(stats.gas, Some(4.0));
        assert!(!text.contains("Від останнього звіту"));
        assert!(!text.contains("неповний"));
        let mut next = Run::new(curve(), now + Duration::from_secs(900), true);
        next.gas.sample(Some(0.0));
        let (text, stats) = next.stop(now + Duration::from_secs(1200));
        assert_eq!(stats.gas, Some(1.0));
        assert_eq!(stats.runtime.as_secs(), 300);
        assert!(!text.contains("Від останнього звіту"));
    }

    #[test]
    fn unknown_start_only_affects_initial_segment() {
        let now = Instant::now();
        let mut run = Run::new(curve(), now, false);
        run.gas.sample(Some(50.0));
        assert!(run.report(now + Duration::from_secs(300)).observed_only);
        run.gas.sample(Some(50.0));
        let (text, stats) = run.stop(now + Duration::from_secs(600));
        assert!(!stats.observed_only);
        assert!(text.contains("запуск був до старту програми"));
        assert!(text.contains("від початку спостереження"));
        assert!(text.contains("Від останнього звіту"));
    }

    #[tokio::test(start_paused = true)]
    async fn actor_sends_only_unreported_remainder_when_stopping() {
        let (data_tx, data_rx) = broadcast::channel(32);
        let (notify, mut messages) = mpsc::unbounded_channel();
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        spawn_generator_monitor(data_rx, notify, curve(), request_rx, event_tx);
        let send = |values: &[(&str, Option<f64>)]| {
            data_tx
                .send(Arc::new(
                    values
                        .iter()
                        .map(|(tag, value)| (tag.to_string(), *value))
                        .collect::<IncomeData>(),
                ))
                .unwrap();
        };
        send(&[(TAG, Some(0.0))]);
        assert!(messages.recv().await.unwrap().contains("КГУ стоїть"));
        send(&[(TAG, Some(1.0)), ("KGU_gen_power", Some(50.0))]);
        assert!(
            messages
                .recv()
                .await
                .unwrap()
                .contains("Генератор запущено")
        );
        tokio::time::advance(Duration::from_secs(300)).await;
        request_tx.send(()).unwrap();
        let ReportEvent::Snapshot(first) = events.recv().await.unwrap() else {
            panic!("expected snapshot")
        };
        assert_eq!(first.runtime.as_secs(), 300);
        assert_eq!(first.gas, Some(1.5));
        send(&[("KGU_gen_power", None)]);
        send(&[("KGU_gen_power", Some(100.0))]);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(300)).await;
        send(&[(TAG, Some(0.0)), ("KGU_gen_power", Some(0.0))]);
        let stopped = messages.recv().await.unwrap();
        assert!(stopped.contains("3.50 м³"));
        assert!(stopped.contains("Від останнього звіту"));
        let ReportEvent::Stopped(remainder) = events.recv().await.unwrap() else {
            panic!("expected stopped")
        };
        assert_eq!(remainder.runtime.as_secs(), 300);
        assert_eq!(remainder.gas, Some(2.0));
        request_tx.send(()).unwrap();
        let ReportEvent::Snapshot(idle) = events.recv().await.unwrap() else {
            panic!("expected idle snapshot")
        };
        assert_eq!(idle.runtime, Duration::ZERO);
        assert_eq!(idle.gas, Some(0.0));
        send(&[(TAG, Some(1.0)), ("KGU_gen_power", Some(0.0))]);
        assert!(
            messages
                .recv()
                .await
                .unwrap()
                .contains("Генератор запущено")
        );
        tokio::time::advance(Duration::from_secs(300)).await;
        send(&[(TAG, Some(0.0))]);
        let stopped = messages.recv().await.unwrap();
        assert!(stopped.contains("1.00 м³"));
        assert!(!stopped.contains("Від останнього звіту"));
    }

    #[tokio::test(start_paused = true)]
    async fn queued_stop_and_snapshot_are_ordered_and_not_duplicated() {
        let (data_tx, data_rx) = broadcast::channel(4);
        let (notify, mut messages) = mpsc::unbounded_channel();
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (event_tx, mut events) = mpsc::unbounded_channel();
        spawn_generator_monitor(data_rx, notify, curve(), request_rx, event_tx);
        data_tx
            .send(Arc::new(
                [
                    (TAG.into(), Some(1.0)),
                    ("KGU_gen_power".into(), Some(50.0)),
                ]
                .into(),
            ))
            .unwrap();
        assert!(messages.recv().await.unwrap().contains("вже працює"));
        tokio::time::advance(Duration::from_secs(300)).await;
        // Both are ready; the actor handles the report boundary before stop.
        data_tx
            .send(Arc::new([(TAG.into(), Some(0.0))].into()))
            .unwrap();
        request_tx.send(()).unwrap();
        let ReportEvent::Snapshot(first) = events.recv().await.unwrap() else {
            panic!("expected snapshot first")
        };
        let ReportEvent::Stopped(rest) = events.recv().await.unwrap() else {
            panic!("expected stop second")
        };
        assert_eq!(first.gas, Some(1.5));
        assert_eq!(rest.gas, Some(0.0));
        assert_eq!(first.runtime.as_secs() + rest.runtime.as_secs(), 300);
    }
}
