//! `ouch-bench`: the DeepOUCH open-loop client.
//!
//! ```text
//! ouch-bench --connect 127.0.0.1:9880 --seats seats.toml \
//!            --seat 1 --seat 2 --rate 12500 --samples 750000 --warmup 62500 \
//!            --workload crossing --price 10025 --qty 1 --symbol 1 --json
//! ```
//!
//! Every `--seat` is one connection to the same `--connect`; the rate is the
//! total across them. `--workload pipe` is the acknowledgement-only path;
//! `crossing` alternates a resting 1-lot BUY and a crossing 1-lot SELL on each
//! connection. The old single-seat form (`--seat` + `--token`) still works.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deepbook_bench::obs::{self, COMPONENTS, Tool};
use deepbook_bench::ouch::{OuchBenchConfig, SeatTarget, Workload, run};
use deepbook_bench::seats::{self, Protocol, SeatSpec};
use deepmsg_log::Guard;

fn main() -> ExitCode {
    let _log = match Guard::from_env_with(Tool, &COMPONENTS, None) {
        Ok(guard) => guard,
        Err(error) => {
            eprintln!("ouch-bench: the log configuration is refused: {error}");
            return ExitCode::FAILURE;
        }
    };
    let options = match Options::parse() {
        Ok(options) => options,
        Err(error) => {
            eprintln!("ouch-bench: {error}");
            return ExitCode::FAILURE;
        }
    };
    obs::benchmark_start(options.rate, options.samples, options.warmup);
    match run(&options.config) {
        Ok(report) => {
            let summary = report.aggregate.summary();
            obs::benchmark_end(&report.aggregate, &summary);
            if options.json {
                println!("{}", report.to_json());
            } else {
                print!("{}", report.aggregate.to_table());
                for (seat, report) in &report.per_connection {
                    print!("seat {seat}: {}", report.to_table());
                }
            }
            if report.aggregate.completed == 0 {
                eprintln!("ouch-bench: no report was received");
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(error) => {
            eprintln!("ouch-bench: {error}");
            ExitCode::FAILURE
        }
    }
}

struct Options {
    config: OuchBenchConfig,
    rate: u64,
    samples: u64,
    warmup: u64,
    json: bool,
}

impl Options {
    fn parse() -> Result<Self, String> {
        let mut address: SocketAddr = "127.0.0.1:9880".parse().expect("default address");
        let mut seats_file: Option<PathBuf> = None;
        let mut seat_ids: Vec<u16> = Vec::new();
        let mut single_seat: Option<u16> = None;
        let mut token: Option<[u8; 32]> = None;
        let mut price = 10_025_i64;
        let mut qty = 1_u64;
        let mut symbol = 1_u16;
        let mut rate = 10_000_u64;
        let mut samples = 100_000_u64;
        let mut warmup = 5_000_u64;
        let mut timeout = Duration::from_secs(60);
        let mut workload = Workload::Pipe { price, qty, symbol };
        let mut series: Option<PathBuf> = None;
        let mut cl_ord_base = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos() as u64);
        let mut json = false;

        let arguments: Vec<String> = std::env::args().skip(1).collect();
        let mut index = 0;
        while index < arguments.len() {
            let option = arguments[index].as_str();
            index += 1;
            let mut value = |name: &str| -> Result<String, String> {
                let value = arguments
                    .get(index)
                    .ok_or_else(|| format!("{name} needs a value"))?;
                index += 1;
                Ok(value.clone())
            };
            match option {
                "--connect" => {
                    address = value("--connect")?
                        .parse()
                        .map_err(|_| "--connect must be IP:PORT".to_owned())?;
                }
                "--seats" => seats_file = Some(PathBuf::from(value("--seats")?)),
                "--seat" => {
                    let id: u16 = value("--seat")?
                        .parse()
                        .map_err(|_| "--seat must be a number".to_owned())?;
                    single_seat = Some(id);
                    seat_ids.push(id);
                }
                "--token" => token = Some(parse_token(&value("--token")?)?),
                "--price" => {
                    price = value("--price")?
                        .parse()
                        .map_err(|_| "--price must be an integer".to_owned())?;
                }
                "--qty" => {
                    qty = value("--qty")?
                        .parse()
                        .map_err(|_| "--qty must be a number".to_owned())?;
                }
                "--symbol" => {
                    symbol = value("--symbol")?
                        .parse()
                        .map_err(|_| "--symbol must be a number".to_owned())?;
                }
                "--rate" => {
                    rate = value("--rate")?
                        .parse()
                        .map_err(|_| "--rate must be a number".to_owned())?;
                }
                "--samples" => {
                    samples = value("--samples")?
                        .parse()
                        .map_err(|_| "--samples must be a number".to_owned())?;
                }
                "--warmup" => {
                    warmup = value("--warmup")?
                        .parse()
                        .map_err(|_| "--warmup must be a number".to_owned())?;
                }
                "--timeout-ms" => {
                    timeout = Duration::from_millis(
                        value("--timeout-ms")?
                            .parse()
                            .map_err(|_| "--timeout-ms must be a number".to_owned())?,
                    );
                }
                "--workload" => {
                    workload = match value("--workload")?.as_str() {
                        "pipe" => Workload::Pipe { price, qty, symbol },
                        "crossing" => Workload::Crossing { price, qty, symbol },
                        other => return Err(format!("unknown workload {other:?} (pipe|crossing)")),
                    };
                }
                "--series" => series = Some(PathBuf::from(value("--series")?)),
                "--cl-ord-base" => {
                    cl_ord_base = value("--cl-ord-base")?
                        .parse()
                        .map_err(|_| "--cl-ord-base must be a number".to_owned())?;
                }
                "--json" => json = true,
                "--help" | "-h" => {
                    println!(
                        "ouch-bench --connect ADDR --seats FILE --seat ID [--seat ID ...] \
                         [--rate N] [--samples N] [--warmup N] [--workload pipe|crossing] \
                         [--price TICKS] [--qty N] [--symbol N] [--series PATH] [--json]\n\
                         ouch-bench --connect ADDR --seat ID --token HEX [--rate N] ..."
                    );
                    std::process::exit(0);
                }
                other => return Err(format!("unknown argument {other}")),
            }
            // The workload carries its price/qty/symbol; keep it in sync with
            // options that appeared before or after --workload.
            workload = match workload {
                Workload::Pipe { .. } => Workload::Pipe { price, qty, symbol },
                Workload::Crossing { .. } => Workload::Crossing { price, qty, symbol },
            };
        }

        if samples == 0 {
            return Err("--samples must be positive".to_owned());
        }
        let connections = match seats_file {
            Some(file) => {
                if seat_ids.is_empty() {
                    return Err("--seats needs at least one --seat".to_owned());
                }
                let text = std::fs::read_to_string(&file)
                    .map_err(|error| format!("{}: {error}", file.display()))?;
                let registry = seats::parse(&text).map_err(|error| error.to_string())?;
                seat_ids
                    .iter()
                    .map(|id| {
                        let seat = registry
                            .get(id)
                            .ok_or_else(|| format!("seat {id} is not in {}", file.display()))?;
                        if seat.protocol != Protocol::Ouch {
                            return Err(format!("seat {id} is not an OUCH seat"));
                        }
                        Ok(SeatTarget {
                            address,
                            seat: seat.clone(),
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()?
            }
            None => {
                let seat_id = single_seat.ok_or_else(|| "--seat is required".to_owned())?;
                let token = token.ok_or_else(|| "--token is required".to_owned())?;
                vec![SeatTarget {
                    address,
                    seat: SeatSpec {
                        seat_id,
                        account_id: 0,
                        protocol: Protocol::Ouch,
                        token: Some(token),
                    },
                }]
            }
        };

        Ok(Self {
            config: OuchBenchConfig {
                connections,
                rate_per_second: rate,
                samples,
                warmup,
                timeout,
                workload,
                series,
                cl_ord_base,
            },
            rate,
            samples,
            warmup,
            json,
        })
    }
}

fn parse_token(text: &str) -> Result<[u8; 32], String> {
    if text.len() != 64 {
        return Err("--token must be 64 hex digits".to_owned());
    }
    let mut token = [0_u8; 32];
    for (index, byte) in token.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16)
            .map_err(|_| "--token must be hexadecimal".to_owned())?;
    }
    Ok(token)
}
