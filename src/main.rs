mod store;

use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use dcb_http_gateway::{ServerOptions, Software};

use store::{Connection, Postgres};

/// Offers the DCB HTTP API in front of events in PostgreSQL.
#[derive(Parser)]
#[command(version)]
struct Options {
    /// Where the events are, with sslmode=require for TLS
    #[arg(
        long,
        env = "DCB_HTTP_POSTGRES_URL",
        default_value = "postgres://postgres@127.0.0.1:5432/postgres",
        hide_env_values = true
    )]
    postgres: String,

    /// PEM file of the certificate authority that signed PostgreSQL's
    /// certificate, instead of those the system trusts
    #[arg(long, env = "DCB_HTTP_POSTGRES_CA")]
    postgres_ca: Option<String>,

    /// Seconds to wait for an answer of PostgreSQL
    #[arg(long, env = "DCB_HTTP_POSTGRES_TIMEOUT", default_value_t = 10)]
    postgres_timeout: u64,

    /// Milliseconds between two looks for new events, for each subscription
    #[arg(long, env = "DCB_HTTP_POSTGRES_POLL_INTERVAL", default_value_t = 500)]
    postgres_poll_interval: u64,

    #[command(flatten)]
    server: ServerOptions,
}

#[tokio::main]
async fn main() -> ExitCode {
    let options = Options::parse();
    let connection = Connection {
        url: options.postgres,
        ca_path: options.postgres_ca,
        timeout: Duration::from_secs(options.postgres_timeout.max(1)),
        poll_interval: Duration::from_millis(options.postgres_poll_interval.max(10)),
        // A gateway that only reads leaves the database as it is.
        create_table: options.server.allow_append,
    };
    let gateway = Software { name: env!("CARGO_PKG_NAME"), version: env!("CARGO_PKG_VERSION") };
    dcb_http_gateway::run(gateway, options.server, Postgres::connect(connection)).await
}
