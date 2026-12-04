//! One state row per operator instance, and the IPC form of buffered batches.
//!
//! A pipeline declares one state type, so every operator of that type in it
//! shares one [`State<C>`](crate::sdk::State) resource. Each instance owns the
//! row whose `operator` field equals its state id and leaves every other row
//! alone. A missing row is a cold start for that instance only.

use arrow_array::RecordBatch;

use crate::error::SaciResult;

use super::time::{RecordBatchWrap, batch_to_ipc, ipc_to_batch};

/// An operator state struct that is one row per operator instance.
pub(crate) trait StateRow: Default {
    /// The state id of the instance this row belongs to.
    fn operator(&self) -> &str;

    /// Claim a fresh row for the instance `id`.
    fn set_operator(&mut self, id: &str);
}

/// The row of `rows` that belongs to the instance `id`, created cold when the
/// instance has none.
pub(crate) fn row_mut<'a, C: StateRow>(rows: &'a mut Vec<C>, id: &str) -> &'a mut C {
    let index = match rows.iter().position(|row| row.operator() == id) {
        Some(index) => index,
        None => {
            let mut row = C::default();
            row.set_operator(id);
            rows.push(row);
            rows.len() - 1
        }
    };
    &mut rows[index]
}

/// The IPC bytes of a buffered batch; none for no batch or a batch with no rows.
pub(crate) fn encode_buffer(buffer: Option<&RecordBatch>) -> SaciResult<Vec<u8>> {
    match buffer {
        Some(batch) if batch.num_rows() > 0 => batch_to_ipc(&RecordBatchWrap(batch)),
        _ => Ok(Vec::new()),
    }
}

/// The buffered batch the IPC `bytes` hold; empty bytes mean no batch.
pub(crate) fn decode_buffer(bytes: &[u8]) -> Result<Option<RecordBatch>, String> {
    ipc_to_batch(bytes).map_err(|e| e.to_string())
}
