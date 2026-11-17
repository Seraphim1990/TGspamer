mod web_api;
mod tg_worker;

use tokio::sync::mpsc;
use web_api::web_api_actor::{ApiClient, Config, Subscription};
use tg_worker::tg_main::{spawn_generator_monitor};
use tg_worker::tg_sender;

#[tokio::main]
async fn main() {
    #[cfg(windows)]
    let _ = colored::control::set_virtual_terminal(true);
    tracing_subscriber::fmt::init();

    let cfg = Config::load("setting/settings.ini").expect("settings.ini");
    let client = ApiClient::spawn(cfg);

    let tg_cfg = tg_sender::TelegramConfig::hardcoded();

    let (notify_tx, notify_rx) = mpsc::unbounded_channel::<String>();
    tg_sender::spawn_telegram_worker(tg_cfg, notify_rx);

    let gas_curve = tg_worker::gas::GasCurve::load("setting/settings.ini")
        .expect("invalid gas configuration");
    spawn_generator_monitor(client.data(), notify_tx, gas_curve);

    client.subscribe(Subscription {
        tags: vec!["KGU_generator_work".into(), "KGU_gen_power".into()],
        nodes: vec![],
    });

    tokio::signal::ctrl_c().await.unwrap();
}