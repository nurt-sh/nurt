use super::Memory;

#[test]
fn a_size_reads_in_whole_mebibytes_where_it_is_some_and_in_bytes_otherwise() {
    let read = |bytes: usize| Memory(bytes).to_string();
    assert_eq!(read(64 << 20), "64 MiB");
    assert_eq!(read((64 << 20) + 1), "67108865 bytes");
    assert_eq!(read(2), "2 bytes");
    assert_eq!(read(1), "1 byte");
    assert_eq!(read(0), "0 bytes");
}
