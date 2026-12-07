use crate::{
    DELETED_AT_COLUMN, ID_COLUMN, IDX_COLUMN, IS_CURRENT_COLUMN, LOAD_EPOCH_COLUMN,
    LOADED_AT_COLUMN, OP_COLUMN, PARENT_ID_COLUMN, RESERVED_PREFIX, ROOT_ID_COLUMN,
    ROW_HASH_COLUMN, SEQ_COLUMN, UNCHANGED_COLUMN, VALID_FROM_COLUMN, VALID_TO_COLUMN,
};

#[test]
fn every_column_the_engine_keeps_starts_with_the_reserved_prefix() {
    let columns = [
        LOAD_EPOCH_COLUMN,
        LOADED_AT_COLUMN,
        ID_COLUMN,
        PARENT_ID_COLUMN,
        ROOT_ID_COLUMN,
        IDX_COLUMN,
        DELETED_AT_COLUMN,
        VALID_FROM_COLUMN,
        VALID_TO_COLUMN,
        IS_CURRENT_COLUMN,
        ROW_HASH_COLUMN,
        OP_COLUMN,
        SEQ_COLUMN,
        UNCHANGED_COLUMN,
    ];
    for column in columns {
        assert!(column.starts_with(RESERVED_PREFIX), "{column}");
        assert!(column.len() > RESERVED_PREFIX.len(), "{column}");
    }
}
