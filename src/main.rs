use std::fs::File;
use std::io::{self, BufReader, BufWriter, Write};

use rust_stream_reliability::ingest;

fn main() {
    if let Err(error) = run() {
        eprintln!("rust-stream-reliability: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: rust-stream-reliability <path|-> (use - to read standard input)")?;
    let rows = if path == "-" {
        ingest(io::stdin().lock(), 10_000)?
    } else {
        ingest(BufReader::new(File::open(path)?), 10_000)?
    };

    let stdout = io::stdout();
    let mut output = BufWriter::new(stdout.lock());
    for row in rows {
        serde_json::to_writer(&mut output, &row)?;
        output.write_all(b"\n")?;
    }
    output.flush()?;
    Ok(())
}
