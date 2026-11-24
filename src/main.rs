mod tg_worker;
mod web_api;

use std::{
    io::{self, IsTerminal, Write},
    process::ExitCode,
};

use tg_worker::tg_main::spawn_generator_monitor;
use tg_worker::tg_sender;
use tokio::sync::mpsc;
use web_api::web_api_actor::{ApiClient, Config, Subscription};

fn main() -> ExitCode {
    // Keep startup errors and panic diagnostics visible in an interactive console.
    let status = match std::panic::catch_unwind(run) {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(error)) => {
            eprintln!("Помилка: {error}");
            ExitCode::FAILURE
        }
        Err(_) => ExitCode::FAILURE, // The default panic hook prints the details.
    };
    if io::stdin().is_terminal() {
        eprint!("Натисніть Enter, щоб закрити програму...");
        let _ = io::stderr().flush();
        let mut input = String::new();
        let _ = io::stdin().read_line(&mut input);
    }
    status
}

#[tokio::main]
async fn run() -> Result<(), String> {
    #[cfg(windows)]
    let _ = colored::control::set_virtual_terminal(true);
    tracing_subscriber::fmt::init();

    let cfg = Config::load("setting/settings.ini")?;
    let client = ApiClient::spawn(cfg);

    let tg_cfg = tg_sender::TelegramConfig::hardcoded();

    let (notify_tx, notify_rx) = mpsc::unbounded_channel::<String>();
    tg_sender::spawn_telegram_worker(tg_cfg, notify_rx);

    let gas_curve = tg_worker::gas::GasCurve::load("setting/settings.ini")?;
    let (report_tx, report_rx) = mpsc::unbounded_channel();
    let (request_tx, request_rx) = mpsc::unbounded_channel();
    tg_worker::reports::spawn_report_worker(report_rx, request_tx, notify_tx.clone());
    spawn_generator_monitor(client.data(), notify_tx, gas_curve, request_rx, report_tx);

    client.subscribe(Subscription {
        tags: vec!["KGU_generator_work".into(), "KGU_gen_power".into()],
        nodes: vec![],
    });

    tokio::signal::ctrl_c().await.map_err(|e| e.to_string())?;
    Ok(())
}
