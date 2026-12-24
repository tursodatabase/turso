//! The checkpoint command: pick a checkpoint mode and run PRAGMA
//! wal_checkpoint.

use rand::Rng;

use crate::protocol::{Check, TxMode};
use crate::rng::CommandRng;
use crate::session::{Session, Stop};

/// Run a WAL checkpoint. The server examines the (busy, log, checkpointed)
/// row of the result. Lock contention is skipped; the server fails the run
/// on an error that shows an engine bug.
pub(crate) async fn run(
    session: &mut Session,
    rng: &mut CommandRng,
    tx_mode: TxMode,
) -> Result<(), Stop> {
    let mode = pick_mode(rng, tx_mode);
    let sql = format!("PRAGMA wal_checkpoint({mode})");
    let check = Check::Checkpoint {
        mode: mode.to_string(),
    };
    let _ = session.check(&sql, check).await?;
    Ok(())
}

/// Pick a checkpoint mode: PASSIVE-heavy with occasional
/// RESTART/TRUNCATE/FULL in SQLite mode. PASSIVE checkpoints in MVCC mode
/// need the experimental passive-checkpoint flag, which this binary does
/// not enable, so pick from the other modes there.
fn pick_mode(rng: &mut CommandRng, tx_mode: TxMode) -> &'static str {
    match tx_mode {
        TxMode::SQLite => {
            let pick: u32 = rng.random_range(0..100);
            if pick < 70 {
                "PASSIVE"
            } else if pick < 85 {
                "RESTART"
            } else if pick < 95 {
                "TRUNCATE"
            } else {
                "FULL"
            }
        }
        TxMode::Concurrent => match rng.random_range(0..3) {
            0 => "FULL",
            1 => "RESTART",
            _ => "TRUNCATE",
        },
    }
}
