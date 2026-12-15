use lobby_server::{
    allowlist::{self, Allowlist},
    config::Config,
    hub::{Hub, Totals},
    server,
};
use std::{collections::HashMap, process::ExitCode, sync::Arc, time::Duration};
use tokio::{net::TcpListener, signal};

const REPORT_EVERY: Duration = Duration::from_secs(5 * 60);

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let config = Config::from_env()?;
    let hub = Arc::new(Hub::new(config.clone(), first_allowlist(&config).await?));
    let listener = TcpListener::bind(("0.0.0.0", config.port))
        .await
        .map_err(|error| format!("could not listen on port {}: {error}", config.port))?;
    println!("lobby server listening on port {}", config.port);
    tokio::spawn(report(hub.clone()));
    tokio::select! {
        served = server::serve(listener, hub.clone()) => served.map_err(|error| error.to_string()),
        () = stopped() => {
            hub.shutdown();
            // Long enough for members to be told.
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(())
        }
    }
}

/// A file that cannot be read is a mistake, and stops the server. An address may only be
/// down for now: until it answers, no key is served.
async fn first_allowlist(config: &Config) -> Result<Allowlist, String> {
    let Some(source) = config.allowlist.clone() else {
        println!("no LOBBY_ALLOWLIST: serving every key");
        return Ok(Allowlist::Everyone);
    };
    let address = allowlist::is_address(&source);
    let token = config.allowlist_token.clone();
    let loaded = tokio::task::spawn_blocking(move || allowlist::load(&source, token.as_deref()))
        .await
        .map_err(|error| error.to_string())?;
    match loaded {
        Err(error) if address => {
            eprintln!("allowlist not loaded, serving no key until it is: {error}");
            Ok(Allowlist::Only(HashMap::new()))
        }
        other => other.map_err(|error| format!("could not read LOBBY_ALLOWLIST: {error}")),
    }
}

/// Counts only. `joins` minus `connected` is how many players a relay might have helped.
async fn report(hub: Arc<Hub>) {
    let mut last = Totals::default();
    loop {
        tokio::time::sleep(REPORT_EVERY).await;
        let totals = hub.totals();
        if totals != last {
            println!(
                "since start: lobbies={} joins={} connected={} failed={}; open now: {}",
                totals.lobbies,
                totals.joins,
                totals.connected,
                totals.failed,
                hub.open_lobbies()
            );
            last = totals;
        }
    }
}

async fn stopped() {
    #[cfg(unix)]
    {
        use signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("a signal handler");
        tokio::select! {
            _ = signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = signal::ctrl_c().await;
}
