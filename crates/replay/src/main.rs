use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use ground::replay::replay;
use ground::report;

#[derive(Parser, Debug)]
#[command(about = "Replay a telemetry-rs ground station recording")]
struct Args {
    /// The recording (from `ground --record FILE`).
    file: PathBuf,
    /// Print only the summary, not each event.
    #[arg(long)]
    quiet: bool,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let file = match File::open(&args.file) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("replay: {}: {e}", args.file.display());
            return ExitCode::FAILURE;
        }
    };
    let quiet = args.quiet;
    let result = replay(BufReader::new(file), |t_ns, event| {
        if !quiet {
            println!("[{:9.3}s] {event}", t_ns as f64 / 1e9);
        }
    });
    let mut r = match result {
        Ok(r) => r,
        Err(e) => {
            eprintln!("replay: {}: {e}", args.file.display());
            return ExitCode::FAILURE;
        }
    };

    let start = r.processor.start();
    report::print_table(
        &mut r.processor.fleet,
        start + Duration::from_nanos(r.last_ns),
        Duration::ZERO,
    );
    println!(
        "\nreplayed {} records, {} events{}",
        r.records,
        r.events.len(),
        if r.truncated {
            " (the recording ends mid-record: the live run was cut off while writing)"
        } else {
            ""
        }
    );
    ExitCode::SUCCESS
}
