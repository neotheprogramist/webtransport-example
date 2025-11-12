use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "webtransport-client")]
#[command(about = "WebTransport client example", long_about = None)]
pub struct ClientConfig {
    #[arg(
        long,
        default_value = "https://127.0.0.1:4433",
        help = "Server URL to connect to"
    )]
    pub server: String,

    #[arg(long, help = "Skip TLS certificate verification (for self-signed certs)")]
    pub insecure: bool,

    #[arg(
        long,
        default_value = "3",
        help = "Number of concurrent bidirectional streams to open"
    )]
    pub streams: usize,

    #[arg(
        long,
        default_value = "2000",
        help = "Interval in milliseconds for sending ping messages"
    )]
    pub ping_interval_ms: u64,
}
