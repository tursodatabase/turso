use super::database::MVCC_META_TABLE_NAME;
use crate::security::permission::Action;
use crate::sync::atomic::Ordering;
use crate::sync::Arc;
use crate::{Connection, LimboError, Result, Value, MAIN_DB_ID};
use std::num::NonZeroUsize;

const KEY_PREFIX: &str = "commit_receipt:";
const FORMAT_VERSION: i64 = 1;
pub(crate) const RECEIPT_FILTER: &str =
    "k >= 'commit_receipt:' AND k < 'commit_receipt;'";

impl Connection {
    pub fn stage_mvcc_commit_receipt(self: &Arc<Self>, revision: u64, id: [u8; 16]) -> Result<()> {
        if self.get_auto_commit()
            || self.is_closed()
            || self.is_readonly(MAIN_DB_ID)
            || self.is_query_only()
        {
            return Err(LimboError::InvalidArgument(
                "a commit receipt requires an explicit write transaction".into(),
            ));
        }
        if self.n_active_writes.load(Ordering::SeqCst) > 0 {
            return Err(LimboError::StatementsInProgress(
                "cannot stage a receipt while a write statement is active",
            ));
        }
        self.require_mvcc_replication_role(Action::Write)?;
        if !self.mvcc_enabled() {
            return Err(LimboError::InvalidArgument(
                "commit receipts require MVCC journaling".into(),
            ));
        }
        let rowid = receipt_rowid(revision)?;
        let mut stmt = self.prepare_engine_schema_statement(&format!(
            "INSERT OR IGNORE INTO main.{MVCC_META_TABLE_NAME}(rowid, k, v) VALUES (?1, ?2, {FORMAT_VERSION})"
        ))?;
        stmt.bind_at(NonZeroUsize::MIN, Value::from_i64(rowid))?;
        stmt.bind_at(
            NonZeroUsize::new(2).unwrap(),
            Value::build_text(format!("{KEY_PREFIX}{}", hex::encode_upper(id))),
        )?;
        stmt.run_ignore_rows()?;
        if stmt.n_change() == 0 {
            return Err(LimboError::InvalidArgument(
                "commit receipt revision already exists".into(),
            ));
        }
        Ok(())
    }

    pub fn mvcc_commit_receipt(self: &Arc<Self>, revision: u64) -> Result<Option<[u8; 16]>> {
        self.require_mvcc_replication_role(Action::Read)?;
        if revision == 0 {
            return Ok(None);
        }
        let mut stmt = self.prepare_engine_metadata_read(&format!(
            "SELECT k, v FROM main.{MVCC_META_TABLE_NAME} WHERE rowid = ?1 AND {RECEIPT_FILTER}"
        ))?;
        stmt.bind_at(NonZeroUsize::MIN, Value::from_i64(receipt_rowid(revision)?))?;
        let mut receipt = None;
        stmt.run_with_row_callback(|row| {
            receipt = Some(receipt_id(row.get(0)?, row.get(1)?)?);
            Ok(())
        })?;
        Ok(receipt)
    }

    pub fn latest_mvcc_commit_receipt(self: &Arc<Self>) -> Result<Option<(u64, [u8; 16])>> {
        self.require_mvcc_replication_role(Action::Read)?;
        let mut stmt = self.prepare_engine_metadata_read(&format!(
            "SELECT rowid, k, v FROM main.{MVCC_META_TABLE_NAME} WHERE {RECEIPT_FILTER} ORDER BY rowid DESC LIMIT 1"
        ))?;
        let mut receipt = None;
        stmt.run_with_row_callback(|row| {
            let rowid = row.get::<i64>(0)?;
            receipt = Some((
                receipt_revision(rowid)?,
                receipt_id(row.get(1)?, row.get(2)?)?,
            ));
            Ok(())
        })?;
        Ok(receipt)
    }
}

fn receipt_id(key: &str, value: &Value) -> Result<[u8; 16]> {
    if let Some(encoded) = key.strip_prefix(KEY_PREFIX) {
        let mut id = [0; 16];
        if value.as_int() == Some(FORMAT_VERSION) && hex::decode_to_slice(encoded, &mut id).is_ok()
        {
            return Ok(id);
        }
    }
    Err(LimboError::Corrupt(
        "invalid commit receipt identifier".into(),
    ))
}

// Keep revision order in SQLite's signed rowids. Row 1 stores the checkpoint timestamp.
fn receipt_rowid(revision: u64) -> Result<i64> {
    let index = revision.checked_sub(1).ok_or_else(|| {
        LimboError::InvalidArgument("commit receipt revisions start at one".into())
    })?;
    let rowid = (index ^ (1 << 63)) as i64;
    Ok(if rowid >= 1 { rowid + 1 } else { rowid })
}

fn receipt_revision(rowid: i64) -> Result<u64> {
    if rowid == 1 {
        return Err(LimboError::Corrupt(
            "commit receipt occupies checkpoint metadata row".into(),
        ));
    }
    let slot = if rowid > 1 { rowid - 1 } else { rowid };
    Ok(((slot as u64) ^ (1 << 63)) + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mvcc_commit_receipt_rowid_order_covers_all_nonzero_revisions() {
        let revisions = [
            1,
            2,
            i64::MAX as u64,
            1 << 63,
            (1 << 63) + 1,
            (1 << 63) + 2,
            u64::MAX,
        ];
        let rows = revisions.map(|revision| receipt_rowid(revision).unwrap());
        assert!(rows.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            rows.map(|rowid| receipt_revision(rowid).unwrap()),
            revisions
        );
        assert!(receipt_rowid(0).is_err());
        assert!(receipt_revision(1).is_err());
    }
}
