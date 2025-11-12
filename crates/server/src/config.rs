use std::path::PathBuf;

use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "webtransport-server")]
#[command(about = "WebTransport server example", long_about = None)]
pub struct ServerConfig {
    #[arg(
        long,
        default_value = "0.0.0.0:4433",
        help = "Server bind address and port"
    )]
    pub addr: String,

    #[arg(
        long,
        default_value = "./certs",
        help = "Directory to store/load TLS certificates"
    )]
    pub cert_dir: PathBuf,

    #[arg(
        long,
        default_value = "5000",
        help = "Interval in milliseconds for sending random data to clients"
    )]
    pub random_send_interval_ms: u64,
}
