# Performance

Measured on one machine: AMD Ryzen 7 7735HS (8 cores, 16 threads), 29.75 GiB RAM, NVMe SSD, Windows 11 Pro,
CPython 3.13.18, with the locked environment. The commands, with a data directory of your choice; the second multiplies
the batches ([Many batches](#many-batches)):

```
uv run python dev/scripts/benchmark.py --data <bench-dir> --scales 100 1000 10000
uv run python dev/scripts/benchmark.py --data <bench-dir> --scales 10 100 1000 --batch-rows 64
```

## Method

- **Input.** The example dataset at scale k: k blocks of 2,000 rows (24 bytes per row decoded: int64 time, int32 key,
  three float32 channels), written by `dev/scripts/generate.py` in chunks of 64,000 rows, in all seven formats; the Parquet
  input with the intermediate's writer settings (no dictionary, integers delta-encoded, floats byte-stream-split, a
  checksum on every page). Scale 10,000 is 20 million rows, 457.8 MiB decoded, 4.7 GiB of files, 171.0 MiB of them
  the Parquet input; scale 100 is 47.9 MiB of files and scale 1,000 478.3 MiB. Above 256 chunks (scale 8,192) the
  Parquet input is a directory of part files, as DARE stores its intermediate: two at scale 10,000.
- **Cells.** Each reader streams through `stream` (the re-batcher and the prefetcher, the tasks' own composition) into
  a sink that reads every value once and counts the rows; Arrow IPC and NPY also run with `memory_map: true`. Reading
  runs on the HDF5 input; Preprocessing on the output of one Reading cell. Every cell runs at prefetch 0 and 2.
- **Processes.** Every cell runs in a fresh child process: the peak only grows within a process, so one process per
  cell is the only exact measure. Wall time covers the cell's work, not its imports. Peak RSS is the process's own peak
  (Windows `PeakWorkingSetSize`, Linux `VmHWM`), so it includes the benchmark child's import baseline of about 87 MiB
  (`dev/scripts/benchmark.py` imports every format library through `dev/scripts/generate.py`). Every cell is bounded at
  3,600 s, above the slowest measured cell (622.8 s, [Larger than RAM](#larger-than-ram)).
- **File cache.** Before the timed cells of an input, one untimed read warms the cache; the prefetch order alternates
  between inputs, so cache state cannot favour one depth.
- **One benchmark run per `--data` directory.** The generated inputs and the task targets reuse fixed names under it,
  so two runs sharing one directory replace each other's files.

## Scales and the memory bound

The bound: at three or more scales spanning at least 100x rows, the largest decoding to at least twice the smallest
scale's largest peak, every reader's and every task's peak RSS grows by at most 25 %.

- **Scales 100, 1,000 and 10,000**: a 100x span, and scale 10,000 decodes to 4.04x the largest peak at scale 100. A
  reader holding its whole input would grow by more than 250 %.
- **Why not scale 1.** Scale 1 holds 2,000 rows: less than one 65,536-row batch, so its peak is the import baseline
  alone. Readers have fixed working sets (a full batch, a parser's blocks in flight) that reach their working size
  between scales 1 and 100 and then stay constant; measured from scale 1 they read as growth. At scale 100 every
  buffer is at its working size.

Every default reader and both tasks stay within the bound, with growth between 0.1 % and 7.2 % (the tasks at their
shipped prefetch settings: 7.0 % and 7.2 %); see the second table. The memory-mapped reads grow with the file, as
resident mapped pages count toward peak RSS: the bound covers the readers at their defaults and both tasks; the opt-in
memory map is outside it by design and stays available. A term that grows per batch rather than per row would hide in
these scales, which hold at most 306 batches; the [many-batch run](#many-batches) measures it.

## Results

| Kind | Name | Scale | Rows | Prefetch | Wall (s) | Million rows/s | Peak RSS (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| reader | hdf5 | 100 | 200000 | 0 | 0.023 | 8.82 | 94.9 |
| reader | hdf5 | 100 | 200000 | 2 | 0.022 | 9.21 | 95.0 |
| reader | root | 100 | 200000 | 2 | 0.024 | 8.44 | 93.9 |
| reader | root | 100 | 200000 | 0 | 0.025 | 8.15 | 93.8 |
| reader | parquet | 100 | 200000 | 0 | 0.011 | 17.73 | 99.5 |
| reader | parquet | 100 | 200000 | 2 | 0.011 | 17.46 | 100.9 |
| reader | arrow | 100 | 200000 | 2 | 0.008 | 26.33 | 96.1 |
| reader | arrow | 100 | 200000 | 0 | 0.009 | 22.40 | 94.8 |
| reader | arrow (memory map) | 100 | 200000 | 0 | 0.011 | 18.85 | 99.2 |
| reader | arrow (memory map) | 100 | 200000 | 2 | 0.008 | 24.05 | 99.6 |
| reader | csv | 100 | 200000 | 0 | 0.067 | 3.01 | 104.2 |
| reader | csv | 100 | 200000 | 2 | 0.066 | 3.04 | 106.2 |
| reader | jsonl | 100 | 200000 | 2 | 0.051 | 3.89 | 112.6 |
| reader | jsonl | 100 | 200000 | 0 | 0.051 | 3.89 | 113.3 |
| reader | npy | 100 | 200000 | 0 | 0.008 | 25.60 | 90.5 |
| reader | npy | 100 | 200000 | 2 | 0.008 | 23.75 | 92.2 |
| reader | npy (memory map) | 100 | 200000 | 2 | 0.013 | 15.84 | 92.6 |
| reader | npy (memory map) | 100 | 200000 | 0 | 0.012 | 16.67 | 92.1 |
| task | Reading | 100 | 200000 | 2 | 0.136 | 1.47 | 99.2 |
| task | Reading | 100 | 200000 | 0 | 0.149 | 1.34 | 99.2 |
| task | Preprocessing | 100 | 199200 | 0 | 0.150 | 1.33 | 103.9 |
| task | Preprocessing | 100 | 199200 | 2 | 0.147 | 1.36 | 104.6 |
| reader | hdf5 | 1000 | 2000000 | 0 | 0.186 | 10.77 | 95.9 |
| reader | hdf5 | 1000 | 2000000 | 2 | 0.151 | 13.24 | 95.7 |
| reader | root | 1000 | 2000000 | 2 | 0.185 | 10.79 | 94.4 |
| reader | root | 1000 | 2000000 | 0 | 0.196 | 10.22 | 94.0 |
| reader | parquet | 1000 | 2000000 | 0 | 0.069 | 29.15 | 100.0 |
| reader | parquet | 1000 | 2000000 | 2 | 0.045 | 44.87 | 103.5 |
| reader | arrow | 1000 | 2000000 | 2 | 0.040 | 50.40 | 97.9 |
| reader | arrow | 1000 | 2000000 | 0 | 0.057 | 34.99 | 94.9 |
| reader | arrow (memory map) | 1000 | 2000000 | 0 | 0.072 | 27.91 | 140.7 |
| reader | arrow (memory map) | 1000 | 2000000 | 2 | 0.044 | 45.06 | 142.5 |
| reader | csv | 1000 | 2000000 | 0 | 0.604 | 3.31 | 105.8 |
| reader | csv | 1000 | 2000000 | 2 | 0.590 | 3.39 | 109.1 |
| reader | jsonl | 1000 | 2000000 | 2 | 0.414 | 4.83 | 115.4 |
| reader | jsonl | 1000 | 2000000 | 0 | 0.451 | 4.43 | 116.9 |
| reader | npy | 1000 | 2000000 | 0 | 0.051 | 38.89 | 90.7 |
| reader | npy | 1000 | 2000000 | 2 | 0.040 | 49.75 | 93.6 |
| reader | npy (memory map) | 1000 | 2000000 | 2 | 0.072 | 27.64 | 133.4 |
| reader | npy (memory map) | 1000 | 2000000 | 0 | 0.061 | 32.78 | 133.3 |
| task | Reading | 1000 | 2000000 | 2 | 0.295 | 6.78 | 102.6 |
| task | Reading | 1000 | 2000000 | 0 | 0.424 | 4.72 | 100.1 |
| task | Preprocessing | 1000 | 1992000 | 0 | 0.398 | 5.00 | 104.4 |
| task | Preprocessing | 1000 | 1992000 | 2 | 0.370 | 5.39 | 109.8 |
| reader | hdf5 | 10000 | 20000000 | 0 | 1.732 | 11.55 | 97.6 |
| reader | hdf5 | 10000 | 20000000 | 2 | 1.411 | 14.18 | 97.7 |
| reader | root | 10000 | 20000000 | 2 | 1.850 | 10.81 | 95.7 |
| reader | root | 10000 | 20000000 | 0 | 2.038 | 9.81 | 95.7 |
| reader | parquet | 10000 | 20000000 | 0 | 0.620 | 32.28 | 103.6 |
| reader | parquet | 10000 | 20000000 | 2 | 0.369 | 54.19 | 105.9 |
| reader | arrow | 10000 | 20000000 | 2 | 0.346 | 57.88 | 99.8 |
| reader | arrow | 10000 | 20000000 | 0 | 0.532 | 37.61 | 96.4 |
| reader | arrow (memory map) | 10000 | 20000000 | 0 | 0.681 | 29.37 | 554.4 |
| reader | arrow (memory map) | 10000 | 20000000 | 2 | 0.426 | 46.92 | 555.3 |
| reader | csv | 10000 | 20000000 | 0 | 6.016 | 3.32 | 106.2 |
| reader | csv | 10000 | 20000000 | 2 | 5.590 | 3.58 | 109.2 |
| reader | jsonl | 10000 | 20000000 | 2 | 4.054 | 4.93 | 119.8 |
| reader | jsonl | 10000 | 20000000 | 0 | 4.470 | 4.47 | 118.5 |
| reader | npy | 10000 | 20000000 | 0 | 0.499 | 40.08 | 90.5 |
| reader | npy | 10000 | 20000000 | 2 | 0.342 | 58.45 | 93.6 |
| reader | npy (memory map) | 10000 | 20000000 | 2 | 0.537 | 37.26 | 545.4 |
| reader | npy (memory map) | 10000 | 20000000 | 0 | 0.543 | 36.81 | 545.3 |
| task | Reading | 10000 | 20000000 | 2 | 1.843 | 10.85 | 106.2 |
| task | Reading | 10000 | 20000000 | 0 | 2.916 | 6.86 | 102.6 |
| task | Preprocessing | 10000 | 19920000 | 0 | 2.803 | 7.11 | 107.1 |
| task | Preprocessing | 10000 | 19920000 | 2 | 2.504 | 7.96 | 112.2 |

| Kind | Name | Prefetch | Peak RSS at scale 100 (MiB) | at scale 10000 (MiB) | Growth | Wall at scale 10000 (s) |
|---|---|---:|---:|---:|---:|---:|
| reader | hdf5 | 0 | 94.9 | 97.6 | +2.9 % | 1.732 |
| reader | hdf5 | 2 | 95.0 | 97.7 | +2.8 % | 1.411 |
| reader | root | 0 | 93.8 | 95.7 | +2.0 % | 2.038 |
| reader | root | 2 | 93.9 | 95.7 | +2.0 % | 1.850 |
| reader | parquet | 0 | 99.5 | 103.6 | +4.1 % | 0.620 |
| reader | parquet | 2 | 100.9 | 105.9 | +4.9 % | 0.369 |
| reader | arrow | 0 | 94.8 | 96.4 | +1.6 % | 0.532 |
| reader | arrow | 2 | 96.1 | 99.8 | +3.8 % | 0.346 |
| reader | arrow (memory map) | 0 | 99.2 | 554.4 | +459.1 % | 0.681 |
| reader | arrow (memory map) | 2 | 99.6 | 555.3 | +457.6 % | 0.426 |
| reader | csv | 0 | 104.2 | 106.2 | +2.0 % | 6.016 |
| reader | csv | 2 | 106.2 | 109.2 | +2.8 % | 5.590 |
| reader | jsonl | 0 | 113.3 | 118.5 | +4.6 % | 4.470 |
| reader | jsonl | 2 | 112.6 | 119.8 | +6.4 % | 4.054 |
| reader | npy | 0 | 90.5 | 90.5 | +0.1 % | 0.499 |
| reader | npy | 2 | 92.2 | 93.6 | +1.5 % | 0.342 |
| reader | npy (memory map) | 0 | 92.1 | 545.3 | +492.0 % | 0.543 |
| reader | npy (memory map) | 2 | 92.6 | 545.4 | +489.3 % | 0.537 |
| task | Reading | 0 | 99.2 | 102.6 | +3.5 % | 2.916 |
| task | Reading | 2 | 99.2 | 106.2 | +7.0 % | 1.843 |
| task | Preprocessing | 0 | 103.9 | 107.1 | +3.1 % | 2.803 |
| task | Preprocessing | 2 | 104.6 | 112.2 | +7.2 % | 2.504 |

Largest scale decodes to 457.8 MiB = 4.04 x the largest peak RSS at scale 100 (113.3 MiB); rows span 100x.
Faster prefetch at scale 10000 (a lead under 5% is a tie, which keeps the lowest):
- reader hdf5: 2 (0: 1.732 s, 2: 1.411 s)
- reader root: 2 (0: 2.038 s, 2: 1.850 s)
- reader parquet: 2 (0: 0.620 s, 2: 0.369 s)
- reader arrow: 2 (0: 0.532 s, 2: 0.346 s)
- reader arrow (memory map): 2 (0: 0.681 s, 2: 0.426 s)
- reader csv: 2 (0: 6.016 s, 2: 5.590 s)
- reader jsonl: 2 (0: 4.470 s, 2: 4.054 s)
- reader npy: 2 (0: 0.499 s, 2: 0.342 s)
- reader npy (memory map): 0 (0: 0.543 s, 2: 0.537 s)
- task Reading: 2 (0: 2.916 s, 2: 1.843 s)
- task Preprocessing: 2 (0: 2.803 s, 2: 2.504 s)

## Many batches

One row group is written per batch, and a Parquet footer holds the metadata of every row group in its file: a writer
keeps it until the file closes, and a reader holds it while it streams the file. At five columns that is about 9.5 KiB
per row group in a writer and about 5 KiB in a reader (pyarrow alone, measured during the build with the previous
writer settings: dictionary encoding, no page checksums), a term that grows with the number of batches, not with their
size. It hides at scale 10,000 (306 batches), but an intermediate of 22,000 row groups written as one file would add
about 200 MiB to its writer and 100 MiB to its reader. DARE therefore stores its intermediate as a directory of part
files of at most 256 row groups (`src/dare/storage.py`), the generator writes a Parquet output of more than 256 chunks
the same way, and the Parquet reader holds one part's footer at a time. Measured with pyarrow alone during the build,
with those writer settings (64-row row groups, five columns, one fresh process per cell):

| Row groups | One file: writer | One file: reader | Parts of 256: writer | Parts of 256: reader |
|---:|---:|---:|---:|---:|
| 300 | 50.0 MiB | 44.8 MiB | 49.6 MiB | 45.0 MiB |
| 3,000 | 76.0 MiB | 57.7 MiB | 49.8 MiB | 46.6 MiB |
| 22,000 | 251.7 MiB | 148.2 MiB | 50.1 MiB | 46.6 MiB |

Through the pipeline, the second command runs every cell at `--batch-rows 64` over scales 10, 100 and 1,000: both tasks
go from 313 to 31,250 batches (123 part files), a 100x span over which only a per-batch term can grow. The decode
condition of the scaled run does not apply: 2 million rows decode to 45.8 MiB, under the import baseline. Both tasks
grew by 2.7 % to 3.9 % and every default reader by at most 7.4 %; the memory-mapped reads grow with the file, as above.
Wall times here measure the per-batch overhead of 64-row batches, not throughput.

| Kind | Name | Prefetch | Peak RSS at scale 10 (MiB) | at scale 1000 (MiB) | Growth | Wall at scale 1000 (s) |
|---|---|---:|---:|---:|---:|---:|
| reader | hdf5 | 0 | 89.7 | 92.7 | +3.3 % | 0.622 |
| reader | hdf5 | 2 | 89.8 | 93.1 | +3.7 % | 1.218 |
| reader | root | 0 | 88.6 | 90.3 | +1.9 % | 5.853 |
| reader | root | 2 | 88.1 | 90.2 | +2.4 % | 7.378 |
| reader | parquet | 0 | 91.4 | 93.3 | +2.1 % | 2.951 |
| reader | parquet | 2 | 91.4 | 93.4 | +2.2 % | 2.648 |
| reader | arrow | 0 | 89.1 | 91.6 | +2.8 % | 0.500 |
| reader | arrow | 2 | 89.6 | 91.9 | +2.5 % | 1.144 |
| reader | arrow (memory map) | 0 | 89.7 | 137.4 | +53.3 % | 0.520 |
| reader | arrow (memory map) | 2 | 89.9 | 137.8 | +53.4 % | 1.146 |
| reader | csv | 0 | 92.6 | 95.8 | +3.4 % | 1.179 |
| reader | csv | 2 | 92.6 | 95.9 | +3.5 % | 1.752 |
| reader | jsonl | 0 | 95.4 | 102.4 | +7.4 % | 0.968 |
| reader | jsonl | 2 | 95.6 | 99.2 | +3.7 % | 1.609 |
| reader | npy | 0 | 87.2 | 87.9 | +0.8 % | 2.774 |
| reader | npy | 2 | 87.9 | 87.8 | -0.2 % | 3.901 |
| reader | npy (memory map) | 0 | 87.9 | 133.6 | +52.0 % | 1.382 |
| reader | npy (memory map) | 2 | 88.0 | 133.7 | +52.0 % | 2.235 |
| task | Reading | 0 | 95.2 | 98.3 | +3.3 % | 9.096 |
| task | Reading | 2 | 95.2 | 98.4 | +3.4 % | 10.825 |
| task | Preprocessing | 0 | 95.4 | 98.0 | +2.7 % | 21.843 |
| task | Preprocessing | 2 | 95.7 | 99.4 | +3.9 % | 18.643 |

## Prefetch defaults

The rule: each task's `prefetch_batches` default in `configs/workflow.yaml` is the faster of 0 and 2 for that task on
the default input (HDF5) at the largest scale; a lead under 5 % is a tie, which keeps 0, the simpler. Two series of six
alternating runs per depth, measured on the shipped code, decide by their pooled median; earlier series are quoted
beside, never pooled. Measured (medians of the twelve runs per depth):

| Task | Prefetch 0 | Prefetch 2 | Default |
|---|---:|---:|---:|
| Reading | 2.947 s | 1.793 s | 2 (pooled median lead 39.4 %) |
| Preprocessing | 2.809 s | 2.496 s | 2 (pooled median lead 11.5 %) |

Each series runs the benchmark's own child at scale 10,000, the depths alternating and a fresh `--target` per run
(`dev/scripts/benchmark.py --measure reading --format hdf5 --input <bench-dir>/scale-10000/sensors.h5 --depth 0`, then
`--depth 2`; Preprocessing with `--measure preprocessing --format parquet --input <bench-dir>/scale-10000/reading-2`),
the first series starting at depth 0 and the second at depth 2. Median leads per series: Reading 39.1 % and 39.7 %,
Preprocessing 10.5 % and 12.0 %. Earlier Preprocessing series, all on the previous intermediate writer (dictionary
encoding, no page checksums), quoted beside: four during the build, on the code before `3a2c075`, with median leads of
3.7 %, 4.5 %, 3.2 % and 7.5 % (pooled 4.2 % over the two on the build's final code, 4.8 % over all four), a tie that
kept 0; two on `3a2c075`, pooled 1.7 %. Absolute times vary with the machine's load between runs; the alternating
order gives both depths the same conditions.

The producer thread pays off where reading and processing overlap: in Reading, decompressing HDF5 while the consumer
writes Parquet; in Preprocessing, decoding the intermediate while the consumer applies the rules and writes. The
plain-read reader cells favour 2 for every format, with the largest gains on the columnar formats; the format overlays
set no stream setting, so the task defaults apply to every format, and an overlay of one's own may still set
`reading.prefetch_batches`. The producer thread costs memory: up to two batches queued and one in production. Measured,
peak RSS at prefetch 2 minus prefetch 0 ranges from -1.5 MiB (jsonl reader, scale 1,000) to +5.4 MiB (Preprocessing,
scale 1,000), and stays within 1 MiB at every scale for the hdf5 and root readers and the memory-mapped npy reader.

## Memory maps

At scale 10,000, prefetch 0:

| Reader | Default (plain reads) | `memory_map: true` |
|---|---|---|
| arrow | 0.532 s, 96.4 MiB | 0.681 s, 554.4 MiB |
| npy | 0.499 s, 90.5 MiB | 0.543 s, 545.3 MiB |

A memory-mapped read keeps every page of the file resident once it is read, so peak RSS grows with the input: about
the decoded size here. On this machine it is not faster either, with the file cache warm. Both readers therefore read
through plain file reads by default; `memory_map: true` remains an option.

## CSV parser block

Both text parsers read 64 KiB blocks by default. A 256 KiB CSV block was measured as a candidate default on the csv
reader at scales 1,000 and 10,000: it qualifies at a prefetch depth when its peak RSS rises from scale 1,000 to 10,000
by no more than the 64 KiB block's rise plus max(2 MiB, 2 % of its own peak at scale 10,000). Medians of eight runs
per cell:

| Prefetch | Block | Peak at scale 1,000 (MiB) | Peak at scale 10,000 (MiB) | Rise (MiB) |
|---:|---|---:|---:|---:|
| 0 | 64 KiB | 106.3 | 106.6 | +0.3 |
| 0 | 256 KiB | 124.0 | 127.3 | +3.2 |
| 2 | 64 KiB | 109.0 | 109.6 | +0.5 |
| 2 | 256 KiB | 127.7 | 127.1 | -0.6 |

| Prefetch | 256 KiB rise minus 64 KiB rise (MiB) | Tolerance (MiB) | Verdict |
|---:|---:|---:|---|
| 0 | +2.9 | 2.5 | fails |
| 2 | -1.1 | 2.5 | passes |

The 256 KiB block fails at prefetch 0, by 0.4 MiB over its tolerance, so CSV keeps the 64 KiB default, as JSON Lines
does. Its peaks also spread more from run to run: 121.9 to 137.1 MiB at scale 10,000, against 106.4 to 110.2 MiB for
the 64 KiB block. It is faster: at scale 10,000 by 6.9 % at prefetch 0 (all eight paired rounds faster) and by 3.9 %
at prefetch 2 (two rounds slower, below the 5 % claim threshold), for 17.6 to 20.5 MiB more peak memory.

Method: `dev/scripts/benchmark.py --measure reader --format csv --input <bench-dir>/scale-<k>/sensors.csv --depth <d>
--option block_size=<bytes>`, both blocks set explicitly; eight runs per cell in balanced alternating order (64 KiB
then 256 KiB, then the reverse), the input warm-read before each block of runs.

## What the measurements changed

During the build, a first run (scales 1, 100 and 10,000) found readers whose peak RSS grew with the input. Each cause
was isolated in a probe and fixed in its reader. Peak RSS at scale 10,000, prefetch 0, in the build's first and final
runs, both measured on the code before `3a2c075` with the previous intermediate writer (dictionary encoding, no page
checksums); the [Results](#results) give the same cells on the current code:

| Cell | First run | Final run | Cause and fix |
|---|---:|---:|---|
| reader parquet | 461.1 MiB | 108.3 MiB | Reading all row groups in one call pre-buffers and decodes ahead across them. Now one row group at a time, pre-buffering off. |
| task Preprocessing | 475.5 MiB | 122.9 MiB | It reads the intermediate through the Parquet reader: the same fix. |
| reader hdf5 | 155.0 MiB | 97.7 MiB | The chunk cache and its buffers grew to tens of MiB. Now the cache is off and every read covers whole chunks, so no chunk is decompressed twice. |
| task Reading | 171.5 MiB | 113.2 MiB | It reads the HDF5 input: the same fix. |
| reader csv | 188.9 MiB | 106.1 MiB | The parser's read-ahead holds many 1 MiB blocks. Now 64 KiB blocks, coalesced into units of `batch_rows` rows before conversion. |
| reader jsonl | 237.7 MiB | 119.0 MiB | The same read-ahead, larger for JSON: the same fix. |

A later review found the one term these scales could not show, the Parquet footer's growth with the number of batches;
the [part files](#many-batches) bound it.

Wall times of the two runs do not compare: the first run's sink only counted rows, the final run's reads every value.
The speed cost of each fix, measured during the build with one probe before and after (the reader alone, rows counted,
prefetch 0, scale 10,000, one run each), except the parquet row: remeasured on `3a2c075` in four paired rounds, on an
input of two part files where the build's probe read one file:

| Reader | Before | After | Change |
|---|---:|---:|---|
| parquet (pyarrow alone) | 0.299 s | 0.260 s | faster: no read-ahead across row groups |
| hdf5 | 1.362 s | 1.631 s | +20 %; concatenating the 64,000-row chunks into 65,536-row batches costs +1.6 % at prefetch 0, within the noise, and +17.0 % at prefetch 2 (measured on `3a2c075`) |
| csv | 5.729 s | 6.217 s | +9 %: more, smaller blocks |
| jsonl | 3.363 s | 4.356 s | +30 %: more, smaller blocks |

Coalescing the small parser blocks is the one speed technique beyond plain vectorized calls in this change; without it
(64 KiB blocks, same probe) every block paid the per-unit conversion and validation on its own:

| Reader | Without coalescing | With coalescing |
|---|---:|---:|
| csv | 6.856 s | 6.217 s |
| jsonl | 5.479 s | 4.356 s |

### Dictionary-free intermediate and lazy reader imports

The intermediate is written without dictionaries (integers delta-encoded, floats byte-stream-split) and with a checksum
on every page, which the reader verifies. Against `3a2c075`, which wrote it with dictionary encoding and no page
checksums, at scale 10,000:

| Figure | `3a2c075` | Current code | Change |
|---|---:|---:|---:|
| Reading wall | 6.703 s | 1.783 s | -73.5 % |
| Preprocessing wall | 7.790 s | 2.557 s | -67.1 % |
| Reading peak RSS | 116.6 MiB | 105.3 MiB | -9.6 % |
| Preprocessing peak RSS | 131.7 MiB | 111.9 MiB | -15.1 % |
| Reading's output | 352.0 MiB | 170.7 MiB | -51.5 % |

Both versions' outputs hold equal values, and their Preprocessing reports are byte-equal. The page checksums cost
under 5 % of either task's wall (eight paired rounds on the current code, with against without: Reading 1.814 against
1.785 s, Preprocessing 2.538 against 2.480 s) and 36,314 bytes (0.02 %) of Reading's output.

Method: both tasks at prefetch 2 through each version's own `benchmark.py --measure reading --format hdf5
--input <bench-dir>/scale-10000/sensors.h5`, then `--measure preprocessing --format parquet` on that version's Reading
output; four rounds, the versions alternating, every round agreeing; times and peaks are medians, a change the median
of the rounds' paired changes, and the output's size is one run's.

The built-in reader modules are imported when first needed, no longer all at once by `dare.readers`. Importing it (a
fresh process per run that imports `dare.readers` and exits, its wall from start to exit and its peak RSS, four paired
rounds, every round agreeing) takes 0.484 s and 37.9 MiB against 1.245 s and 83.1 MiB on `3a2c075` (-61.3 % and
-54.4 %). The README's example run (`pipeline.py --config configs/workflow.yaml --overlay configs/formats/hdf5.yaml`,
a fresh outputs root per run, measured the same way) takes 1.208 s and 79.2 MiB against 1.699 s and 97.9 MiB on
`3a2c075` (-29.2 % and -19.2 %): the total of every change since `3a2c075`, the writer and Preprocessing's prefetch
default among them, not the imports alone.

## Larger than RAM

Measured on the code before `3a2c075`, with the previous intermediate writer; not rerun here. A literal run of an
input that cannot fit in memory: scale 750,000, 1.5 billion rows, 33.5 GiB decoded, 1.13 times this machine's
29.75 GiB of RAM, at prefetch 2 (about 120 GB of temporary disk):

```
uv run python dev/scripts/benchmark.py --data <bench-dir> --scales 750000 --formats parquet --prefetch 2
```

| Kind | Name | Rows | Wall (s) | Million rows/s | Peak RSS (MiB) | Peak at 20 million rows (MiB) | Ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| reader | parquet | 1,500,000,000 | 45.155 | 33.22 | 119.3 | 108.3 | 1.10 |
| task | Reading | 1,500,000,000 | 550.515 | 2.72 | 138.5 | 116.9 | 1.18 |
| task | Preprocessing | 1,494,000,000 | 622.841 | 2.40 | 156.1 | 135.2 | 1.15 |

Every peak stays within 1.25 times its peak at 20 million rows in the build's scaled run on the same code, over 75
times the rows.

## Known limits

- **A single Parquet input file.** Its footer, held while the reader streams the file, grows with its row groups: for
  a file written with dictionary encoding and no page checksums, about 5 KiB per row group at five columns ([measured
  during the build](#many-batches)), so a file of 20,000 row groups adds about 100 MiB. A directory of part files
  avoids it, since the reader holds one part's footer at a time; DARE's own files are written that way. Neither a
  larger `batch_rows`, which leaves an input's footer as it is, nor writing without column statistics, which saved
  about 3 % in a reader in the same measurement, bounds it.
- **Page checksums.** The reader verifies the checksum of every page that carries one, and DARE writes one on every
  page; a Parquet input written without checksums is read as before, unverified (`dev/tests/test_readers.py`).
- **One platform.** These numbers are from Windows; on Linux the benchmark reads `VmHWM` instead and has not been run
  here.
