use std::{sync::Arc, time::{Duration, Instant}};
use chrono::{DateTime, Local};
use tokio::sync::{broadcast, broadcast::error::RecvError, mpsc};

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
) {
    tokio::spawn(async move {
        // None = стан ще невідомий (до першого значення)
        let mut running: Option<bool> = None;
        let mut started: Option<(Instant, DateTime<Local>)> = None;

        loop {
            let pkg = match data.recv().await {
                Ok(p) => p,
                Err(RecvError::Lagged(n)) => {
                    eprintln!("[monitor] пропущено {n} пакетів");
                    continue;
                }
                Err(RecvError::Closed) => break,
            };
            // тегу немає в пакеті, або значення відсутнє (None) — ігноруємо
            let Some(Some(v)) = pkg.get(TAG) else { continue };
            let curr = *v >= 0.5; // 1 -> працює, 0 -> стоїть

            // стан не змінився (залпові дані після оновлення підписки, реконнект)
            if running == Some(curr) {
                continue;
            }

            let first = running.is_none();
            running = Some(curr);
            let now = Local::now();

            if curr {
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
                let work = match started.take() {
                    Some((t, _)) => fmt_duration(t.elapsed()),
                    None => "невідомо (запуск був до старту програми)".into(),
                };
                let _ = notify.send(format!(
                    "Генератор зупинено: {}\nЧас роботи: {}",
                    now.format("%d.%m.%Y %H:%M:%S"),
                    work
                ));
            }
        }
    });
}