# tidesdb-go

tidesdb-go is the official Go binding for TidesDB.

TidesDB is a fast and efficient key-value storage engine library written in C. The underlying data structure is based on a log-structured merge-tree (LSM-tree). This Go binding provides a safe, idiomatic Go interface to TidesDB with full support for all features.

This release (0.10.1) binds TidesDB 10.3.0. For the Go reference see [doc/go.md](doc/go.md) or the [TidesDB Go Reference](https://tidesdb.com/docs/v10/bindings/go/reference/).

TidesDB 10 cannot open TidesDB 9 data and there is no migration tool; see [Upgrading from TidesDB 9](doc/go.md#upgrading-from-tidesdb-9-tidesdb-go-09x) and [Migrating from 0.9.x](doc/go.md#migrating-from-09x).

## License

Multiple licenses apply:

- Mozilla Public License Version 2.0 (TidesDB)
- BSD 3-Clause (Snappy)
- BSD 2-Clause (LZ4)
- BSD 2-Clause (xxHash - Yann Collet)
- BSD (Zstandard)

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.
