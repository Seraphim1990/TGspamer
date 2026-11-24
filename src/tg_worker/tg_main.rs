use chrono::{DateTime, Local};
use std::{sync::Arc, time::Duration};
use tokio::sync::{broadcast, broadcast::error::RecvError, mpsc};

use super::gas::{GasCounter, GasCurve};
use tokio::time::Instant;

use crate::web_api::web_api_actor::IncomeData;

const TAG: &str = "KGU_generator_work";

fn fmt_duration(d: Duration) -> String {
    let s = d.as_secs();
    format!("{} год {:02} хв {:02} с", s / 3600, (s % 3600) / 60, s % 60)
}

/// Стежить за тегом і шле тексти повідомлень у `notify`.
pub fn spawn_generator_monitor(
    mut data: broadcast::Receiver<Arc<IncomeData>>,
    notify: mpsc::UnboundedSender<String>,
    gas_curve: GasCurve,
) {
    tokio::spawn(async move {
        // None = стан ще невідомий (до першого значення)
        let mut running: Option<bool> = None;
        let mut started: Option<(Instant, DateTime<Local>)> = None;

        let mut gas: Option<GasCounter> = None;
        loop {
            let deadline = gas.as_ref().map(GasCounter::deadline);
            let received = tokio::select! {
                result = data.recv() => result,
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    if let Some(counter) = gas.as_mut() { counter.advance(Instant::now()); }
                    continue;
                }
            };
            let pkg = match received {
                Ok(p) => p,
                Err(RecvError::Lagged(n)) => {
                    if let Some(counter) = gas.as_mut() {
                        counter.mark_incomplete();
                    }
                    eprintln!("[monitor] пропущено {n} пакетів");
                    continue;
                }
                Err(RecvError::Closed) => break,
            };
            let instant = Instant::now();
            if let Some(counter) = gas.as_mut() {
                counter.advance(instant);
            }
            let state = pkg.get(TAG).copied().flatten().filter(|v| v.is_finite());
            let curr = state.map(|v| v >= 0.5);
            // Power-only updates also belong to the active run. Do not count the
            // shutdown packet's power (often zero) in the preceding interval.
            if running == Some(true) && curr != Some(false) {
                if let Some(power) = pkg.get("KGU_gen_power") {
                    if let Some(counter) = gas.as_mut() {
                        counter.sample(*power);
                    }
                }
            }
            // тегу немає в пакеті, або значення відсутнє (None) — ігноруємо
            let Some(curr) = curr else { continue };

            // стан не змінився (залпові дані після оновлення підписки, реконнект)
            if running == Some(curr) {
                continue;
            }

            let first = running.is_none();
            running = Some(curr);
            let now = Local::now();

            if curr {
                let mut counter = GasCounter::new(gas_curve.clone(), instant);
                if let Some(power) = pkg.get("KGU_gen_power") {
                    counter.sample(*power);
                }
                gas = Some(counter);
                started = Some((Instant::now(), now));
                if first {
                    // машина вже працювала до нашого старту — час запуску невідомий
                    let _ = notify.send(format!(
                        "Генератор вже працює (станом на {})",
                        now.format("%d.%m.%Y %H:%M:%S")
                    ));
                    started = None;
                } else {
                    let _ = notify.send(format!(
                        "Генератор запущено: {}",
                        now.format("%d.%m.%Y %H:%M:%S")
                    ));
                }
            } else if first {
                // перше значення — «стоїть», нічого не повідомляємо
                let _ = notify.send(format!(
                    "Тестовий запуск, КГУ стоїть: {}",
                    now.format("%d.%m.%Y %H:%M:%S")
                ));
                started = None;
            } else {
                let known_start = started.is_some();
                let consumption = gas
                    .take()
                    .map(|counter| counter.finish(instant, known_start))
                    .unwrap_or_else(|| "Орієнтовно спожито газу: недоступно".into());
                let work = match started.take() {
                    Some((t, _)) => fmt_duration(t.elapsed()),
                    None => "невідомо (запуск був до старту програми)".into(),
                };
                let _ = notify.send(format!(
                    "Генератор зупинено: {}\nЧас роботи: {}\n{}",
                    now.format("%d.%m.%Y %H:%M:%S"),
                    work,
                    consumption
                ));
            }
        }
    });
}
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn monitor_handles_power_only_packets_and_repeated_runs() {
        let (tx, rx) = broadcast::channel(32);
        let (notify, mut messages) = mpsc::unbounded_channel();
        spawn_generator_monitor(rx, notify, GasCurve::default());
        let send = |values: &[(&str, f64)]| {
            tx.send(Arc::new(
                values
                    .iter()
                    .map(|(tag, value)| (tag.to_string(), Some(*value)))
                    .collect::<IncomeData>(),
            ))
            .unwrap();
        };
        send(&[(TAG, 0.0)]);
        assert!(messages.recv().await.unwrap().contains("КГУ стоїть"));
        for _ in 0..2 {
            send(&[(TAG, 1.0)]);
            assert!(
                messages
                    .recv()
                    .await
                    .unwrap()
                    .contains("Генератор запущено")
            );
            send(&[("KGU_gen_power", 50.0)]);
            send(&[(TAG, 1.0)]);
            send(&[(TAG, 0.0), ("KGU_gen_power", 0.0)]);
            let stopped = messages.recv().await.unwrap();
            assert!(stopped.contains("Час роботи:"));
            assert!(stopped.contains("не задано таблицю витрат"));
            assert!(messages.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn already_running_keeps_unknown_start_time() {
        let (tx, rx) = broadcast::channel(4);
        let (notify, mut messages) = mpsc::unbounded_channel();
        spawn_generator_monitor(rx, notify, GasCurve::default());
        for (state, expected) in [(1.0, "вже працює"), (0.0, "запуск був до старту програми")]
        {
            tx.send(Arc::new([(TAG.to_string(), Some(state))].into()))
                .unwrap();
            assert!(messages.recv().await.unwrap().contains(expected));
        }
    }
}
