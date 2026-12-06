//! `questdb-sink`: replay a recorded cluster log into QuestDB.

use std::process::ExitCode;

fn main() -> ExitCode {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let config = match deepbook_questdb_sink::config::parse(args) {
        Ok(config) => config,
        Err(error) if error == "help" => return ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("questdb-sink: {error}");
            return ExitCode::FAILURE;
        }
    };
    match deepbook_questdb_sink::sink::run(config) {
        Ok(stats) => {
            println!(
                "questdb-sink: messages={} events={} rows={} flushes={} destination={:?} \
                 log_pos={} replay_position={} md_seq={}",
                stats.messages,
                stats.events,
                stats.rows,
                stats.flushes,
                stats.destination,
                stats.log_pos,
                stats.replay_position,
                stats.md_seq
            );
            println!(
                "questdb-sink: fills={} book_hash={:016x} market_sequence={:?}",
                stats.fills, stats.book_hash, stats.market_sequence
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("questdb-sink: {error}");
            ExitCode::FAILURE
        }
    }
}
