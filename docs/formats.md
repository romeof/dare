# Formats

These are the initial readers of a format-agnostic framework: each example file holds the same synthetic dataset, and
every reader yields the same common representation.

| Format | Example file | Reader | Common representation |
|---|---|---|---|
| HDF5 | `data/example/sensors.h5` | `hdf5` (`src/dare/readers/hdf5.py`): one dataset per column under group `sensors`, read in whole chunks | `Batch`: 1-D NumPy arrays, `time_ns` int64, `sensor_id` int32, `temperature`, `pressure`, `humidity` float32 |
| ROOT | `data/example/sensors.root` | `root` (`src/dare/readers/root.py`): the branches of TTree `sensors`, through uproot as NumPy arrays | the same `Batch` |
| Parquet | `data/example/sensors.parquet` | `parquet` (`src/dare/readers/parquet.py`): a file or a directory of part files, one row group at a time, projected | the same `Batch`, converted from Arrow without a copy when null-free |
| Arrow IPC | `data/example/sensors.arrow` | `arrow` (`src/dare/readers/arrow.py`): the stored record batches, projected at read time | the same `Batch`, converted from Arrow without a copy when null-free |
| CSV | `data/example/sensors.csv` | `csv` (`src/dare/readers/delimited.py`): parsed straight into the contract's types | the same `Batch` |
| JSON Lines | `data/example/sensors.jsonl` | `jsonl` (`src/dare/readers/jsonl.py`): parsed against the contract's schema | the same `Batch` |
| NPY directory | `data/example/sensors_npy/` | `npy` (`src/dare/readers/npy.py`): one `<column>.npy` file per column, read in lockstep | the same `Batch` |

## Why these seven

| Format | Structure exercised | Why it is useful |
|---|---|---|
| HDF5 | hierarchical: a group of datasets | scientific arrays and simulation output |
| ROOT | tree: TTree branches stored in baskets | high-energy physics and event data |
| Parquet | columnar on disk, row groups | the standard for analytics data at rest |
| Arrow IPC | columnar in memory, record batches | zero-copy interchange between tools and processes |
| CSV | row text, positional, typed only by the contract | the universal export format |
| JSON Lines | semi-structured row text, keys per row | logs, event streams and machine-learning datasets |
| NPY directory | one array per column: a multi-file layout | training data stored as arrays, memory-mappable |

Together they span hierarchical, tree, columnar (on disk and in memory), row-text, semi-structured and multi-file
layouts, so the reader contract is exercised rather than repeated.
