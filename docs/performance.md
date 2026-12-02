# Performance

Measured on one machine: AMD Ryzen 7 7735HS (8 cores, 16 threads), 29.75 GiB RAM, NVMe SSD, Windows 11 Pro,
CPython 3.13.18, with the locked environment. The commands, with a data directory of your choice; the second multiplies
the batches ([Many batches](#many-batches)):

```
uv run python scripts/benchmark.py --data <bench-dir> --scales 100 1000 10000
uv run python scripts/benchmark.py --data <bench-dir> --scales 10 100 1000 --batch-rows 64
```

## Method

- **Input.** The example dataset at scale k: k blocks of 2,000 rows (24 bytes per row decoded: int64 time, int32 key,
  three float32 channels), written by `scripts/generate.py` in chunks of 64,000 rows, in all seven formats. Scale
  10,000 is 20 million rows, 457.8 MiB decoded, 4.8 GiB of files. Above 256 chunks (scale 8,192) the Parquet input is
  a directory of part files, as DARE stores its intermediate: two at scale 10,000.
- **Cells.** Each reader streams through `stream` (the re-batcher and the prefetcher, the tasks' own composition) into
  a sink that reads every value once and counts the rows; Arrow IPC and NPY also run with `memory_map: true`. Reading
  runs on the HDF5 input; Preprocessing on the output of one Reading cell. Every cell runs at prefetch 0 and 2.
- **Processes.** Every cell runs in a fresh child process: the peak only grows within a process, so one process per
  cell is the only exact measure. Wall time covers the cell's work, not its imports. Peak RSS is the process's own peak
  (Windows `PeakWorkingSetSize`, Linux `VmHWM`), so it includes the import baseline of about 85 to 95 MiB. Every cell
  is bounded at 3,600 s, above the slowest measured cell (622.8 s, [Larger than RAM](#larger-than-ram)).
- **File cache.** Before the timed cells of an input, one untimed read warms the cache; the prefetch order alternates
  between inputs, so cache state cannot favour one depth.
- **One benchmark run per `--data` directory.** The generated inputs and the task targets reuse fixed names under it,
  so two runs sharing one directory replace each other's files.

## Scales and the memory bound

The bound: at three or more scales spanning at least 100x rows, the largest decoding to at least twice the smallest
scale's largest peak, every reader's and every task's peak RSS grows by at most 25 %.

- **Scales 100, 1,000 and 10,000**: a 100x span, and scale 10,000 decodes to 3.80x the largest peak at scale 100. A
  reader holding its whole input would grow by more than 250 %.
- **Why not scale 1.** Scale 1 holds 2,000 rows: less than one 65,536-row batch and less than one text-parser block,
  so its peak is the import baseline alone. Readers have fixed working sets (a full batch, a parser's blocks in flight)
  that first appear between scales 1 and 100 and then stay constant; measured from scale 1 they read as growth. At
  scale 100 every buffer is at its working size.

Every default reader and both tasks stay within the bound, with growth between 0.2 % and 12.2 % (the tasks at their
shipped prefetch settings: 9.1 % and 5.1 %); see the second table. The memory-mapped reads grow with the file, as
resident mapped pages count toward peak RSS: the bound covers the readers at their defaults and both tasks; the opt-in
memory map is outside it by design and stays available. A term that grows per batch rather than per row would hide in
these scales, which hold at most 306 batches; the [many-batch run](#many-batches) measures it.

## Results

| Kind | Name | Scale | Rows | Prefetch | Wall (s) | Million rows/s | Peak RSS (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| reader | hdf5 | 100 | 200000 | 0 | 0.023 | 8.59 | 95.1 |
| reader | hdf5 | 100 | 200000 | 2 | 0.023 | 8.83 | 95.3 |
| reader | root | 100 | 200000 | 2 | 0.022 | 8.98 | 94.0 |
| reader | root | 100 | 200000 | 0 | 0.025 | 7.95 | 94.2 |
| reader | parquet | 100 | 200000 | 0 | 0.013 | 15.97 | 102.2 |
| reader | parquet | 100 | 200000 | 2 | 0.012 | 16.62 | 102.1 |
| reader | arrow | 100 | 200000 | 2 | 0.008 | 24.50 | 96.0 |
| reader | arrow | 100 | 200000 | 0 | 0.009 | 21.16 | 95.2 |
| reader | arrow (memory map) | 100 | 200000 | 0 | 0.011 | 17.95 | 99.4 |
| reader | arrow (memory map) | 100 | 200000 | 2 | 0.008 | 24.37 | 99.8 |
| reader | csv | 100 | 200000 | 0 | 0.068 | 2.96 | 104.6 |
| reader | csv | 100 | 200000 | 2 | 0.076 | 2.62 | 104.3 |
| reader | jsonl | 100 | 200000 | 2 | 0.053 | 3.74 | 112.8 |
| reader | jsonl | 100 | 200000 | 0 | 0.049 | 4.09 | 112.9 |
| reader | npy | 100 | 200000 | 0 | 0.008 | 25.60 | 90.5 |
| reader | npy | 100 | 200000 | 2 | 0.009 | 22.42 | 92.1 |
| reader | npy (memory map) | 100 | 200000 | 2 | 0.013 | 15.95 | 92.6 |
| reader | npy (memory map) | 100 | 200000 | 0 | 0.011 | 17.49 | 92.2 |
| task | Reading | 100 | 200000 | 2 | 0.186 | 1.07 | 107.1 |
| task | Reading | 100 | 200000 | 0 | 0.192 | 1.04 | 108.2 |
| task | Preprocessing | 100 | 199200 | 0 | 0.217 | 0.92 | 116.9 |
| task | Preprocessing | 100 | 199200 | 2 | 0.198 | 1.00 | 120.5 |
| reader | hdf5 | 1000 | 2000000 | 0 | 0.184 | 10.89 | 96.0 |
| reader | hdf5 | 1000 | 2000000 | 2 | 0.160 | 12.47 | 96.1 |
| reader | root | 1000 | 2000000 | 2 | 0.189 | 10.56 | 94.7 |
| reader | root | 1000 | 2000000 | 0 | 0.214 | 9.35 | 94.6 |
| reader | parquet | 1000 | 2000000 | 0 | 0.089 | 22.50 | 105.2 |
| reader | parquet | 1000 | 2000000 | 2 | 0.050 | 39.90 | 104.7 |
| reader | arrow | 1000 | 2000000 | 2 | 0.042 | 47.35 | 98.0 |
| reader | arrow | 1000 | 2000000 | 0 | 0.056 | 36.01 | 95.1 |
| reader | arrow (memory map) | 1000 | 2000000 | 0 | 0.072 | 27.71 | 140.5 |
| reader | arrow (memory map) | 1000 | 2000000 | 2 | 0.043 | 46.03 | 142.4 |
| reader | csv | 1000 | 2000000 | 0 | 0.624 | 3.21 | 106.4 |
| reader | csv | 1000 | 2000000 | 2 | 0.590 | 3.39 | 109.5 |
| reader | jsonl | 1000 | 2000000 | 2 | 0.507 | 3.94 | 122.2 |
| reader | jsonl | 1000 | 2000000 | 0 | 0.482 | 4.15 | 117.9 |
| reader | npy | 1000 | 2000000 | 0 | 0.054 | 37.32 | 90.6 |
| reader | npy | 1000 | 2000000 | 2 | 0.040 | 50.36 | 93.7 |
| reader | npy (memory map) | 1000 | 2000000 | 2 | 0.060 | 33.32 | 133.4 |
| reader | npy (memory map) | 1000 | 2000000 | 0 | 0.059 | 34.04 | 133.7 |
| task | Reading | 1000 | 2000000 | 2 | 0.870 | 2.30 | 113.2 |
| task | Reading | 1000 | 2000000 | 0 | 0.941 | 2.13 | 109.8 |
| task | Preprocessing | 1000 | 1992000 | 0 | 0.981 | 2.03 | 123.2 |
| task | Preprocessing | 1000 | 1992000 | 2 | 0.926 | 2.15 | 134.1 |
| reader | hdf5 | 10000 | 20000000 | 0 | 1.785 | 11.20 | 97.7 |
| reader | hdf5 | 10000 | 20000000 | 2 | 1.416 | 14.12 | 97.9 |
| reader | root | 10000 | 20000000 | 2 | 1.867 | 10.71 | 96.2 |
| reader | root | 10000 | 20000000 | 0 | 2.322 | 8.61 | 95.8 |
| reader | parquet | 10000 | 20000000 | 0 | 0.744 | 26.88 | 108.3 |
| reader | parquet | 10000 | 20000000 | 2 | 0.400 | 50.01 | 108.3 |
| reader | arrow | 10000 | 20000000 | 2 | 0.362 | 55.25 | 99.8 |
| reader | arrow | 10000 | 20000000 | 0 | 0.541 | 36.99 | 96.6 |
| reader | arrow (memory map) | 10000 | 20000000 | 0 | 0.662 | 30.23 | 554.4 |
| reader | arrow (memory map) | 10000 | 20000000 | 2 | 0.398 | 50.29 | 557.6 |
| reader | csv | 10000 | 20000000 | 0 | 7.693 | 2.60 | 106.1 |
| reader | csv | 10000 | 20000000 | 2 | 7.264 | 2.75 | 110.2 |
| reader | jsonl | 10000 | 20000000 | 2 | 4.291 | 4.66 | 119.1 |
| reader | jsonl | 10000 | 20000000 | 0 | 4.813 | 4.16 | 119.0 |
| reader | npy | 10000 | 20000000 | 0 | 0.515 | 38.82 | 90.7 |
| reader | npy | 10000 | 20000000 | 2 | 0.350 | 57.12 | 94.3 |
| reader | npy (memory map) | 10000 | 20000000 | 2 | 0.540 | 37.03 | 545.4 |
| reader | npy (memory map) | 10000 | 20000000 | 0 | 0.561 | 35.63 | 545.4 |
| task | Reading | 10000 | 20000000 | 2 | 8.066 | 2.48 | 116.9 |
| task | Reading | 10000 | 20000000 | 0 | 9.535 | 2.10 | 113.2 |
| task | Preprocessing | 10000 | 19920000 | 0 | 10.148 | 1.96 | 122.9 |
| task | Preprocessing | 10000 | 19920000 | 2 | 9.613 | 2.07 | 135.2 |

| Kind | Name | Prefetch | Peak RSS at scale 100 (MiB) | at scale 10000 (MiB) | Growth | Wall at scale 10000 (s) |
|---|---|---:|---:|---:|---:|---:|
| reader | hdf5 | 0 | 95.1 | 97.7 | +2.8 % | 1.785 |
| reader | hdf5 | 2 | 95.3 | 97.9 | +2.7 % | 1.416 |
| reader | root | 0 | 94.2 | 95.8 | +1.8 % | 2.322 |
| reader | root | 2 | 94.0 | 96.2 | +2.3 % | 1.867 |
| reader | parquet | 0 | 102.2 | 108.3 | +5.9 % | 0.744 |
| reader | parquet | 2 | 102.1 | 108.3 | +6.1 % | 0.400 |
| reader | arrow | 0 | 95.2 | 96.6 | +1.5 % | 0.541 |
| reader | arrow | 2 | 96.0 | 99.8 | +4.0 % | 0.362 |
| reader | arrow (memory map) | 0 | 99.4 | 554.4 | +457.6 % | 0.662 |
| reader | arrow (memory map) | 2 | 99.8 | 557.6 | +458.7 % | 0.398 |
| reader | csv | 0 | 104.6 | 106.1 | +1.4 % | 7.693 |
| reader | csv | 2 | 104.3 | 110.2 | +5.6 % | 7.264 |
| reader | jsonl | 0 | 112.9 | 119.0 | +5.4 % | 4.813 |
| reader | jsonl | 2 | 112.8 | 119.1 | +5.6 % | 4.291 |
| reader | npy | 0 | 90.5 | 90.7 | +0.2 % | 0.515 |
| reader | npy | 2 | 92.1 | 94.3 | +2.5 % | 0.350 |
| reader | npy (memory map) | 0 | 92.2 | 545.4 | +491.4 % | 0.561 |
| reader | npy (memory map) | 2 | 92.6 | 545.4 | +489.2 % | 0.540 |
| task | Reading | 0 | 108.2 | 113.2 | +4.6 % | 9.535 |
| task | Reading | 2 | 107.1 | 116.9 | +9.1 % | 8.066 |
| task | Preprocessing | 0 | 116.9 | 122.9 | +5.1 % | 10.148 |
| task | Preprocessing | 2 | 120.5 | 135.2 | +12.2 % | 9.613 |

Largest scale decodes to 457.8 MiB = 3.80 x the largest peak RSS at scale 100 (120.5 MiB); rows span 100x.
Faster prefetch at scale 10000 (a lead under 5% is a tie, which keeps the lowest):
- reader hdf5: 2 (0: 1.785 s, 2: 1.416 s)
- reader root: 2 (0: 2.322 s, 2: 1.867 s)
- reader parquet: 2 (0: 0.744 s, 2: 0.400 s)
- reader arrow: 2 (0: 0.541 s, 2: 0.362 s)
- reader arrow (memory map): 2 (0: 0.662 s, 2: 0.398 s)
- reader csv: 2 (0: 7.693 s, 2: 7.264 s)
- reader jsonl: 2 (0: 4.813 s, 2: 4.291 s)
- reader npy: 2 (0: 0.515 s, 2: 0.350 s)
- reader npy (memory map): 0 (0: 0.561 s, 2: 0.540 s)
- task Reading: 2 (0: 9.535 s, 2: 8.066 s)
- task Preprocessing: 2 (0: 10.148 s, 2: 9.613 s)

## Many batches

One row group is written per batch, and a Parquet footer holds the metadata of every row group in its file: a writer
keeps it until the file closes, and a reader holds it while it streams the file. At five columns that is about 9.5 KiB
per row group in a writer and about 5 KiB in a reader, a term that grows with the number of batches, not with their
size. It hides at scale 10,000 (306 batches), but an intermediate of 22,000 row groups written as one file would add
about 200 MiB to its writer and 100 MiB to its reader. DARE therefore stores its intermediate as a directory of part
files of at most 256 row groups (`src/dare/storage.py`), the generator writes a Parquet output of more than 256 chunks
the same way, and the Parquet reader holds one part's footer at a time. Measured with pyarrow alone (64-row row groups,
five columns, one fresh process per cell):

| Row groups | One file: writer | One file: reader | Parts of 256: writer | Parts of 256: reader |
|---:|---:|---:|---:|---:|
| 300 | 50.0 MiB | 44.8 MiB | 49.6 MiB | 45.0 MiB |
| 3,000 | 76.0 MiB | 57.7 MiB | 49.8 MiB | 46.6 MiB |
| 22,000 | 251.7 MiB | 148.2 MiB | 50.1 MiB | 46.6 MiB |

Through the pipeline, the second command runs every cell at `--batch-rows 64` over scales 10, 100 and 1,000: both tasks
go from 313 to 31,250 batches (123 part files), a 100x span over which only a per-batch term can grow. The decode
condition of the scaled run does not apply: 2 million rows decode to 45.8 MiB, under the import baseline. Both tasks
grew by 2.2 % to 4.6 % and every default reader by at most 8.0 %; the memory-mapped reads grow with the file, as above.
Wall times here measure the per-batch overhead of 64-row batches, not throughput.

| Kind | Name | Prefetch | Peak RSS at scale 10 (MiB) | at scale 1000 (MiB) | Growth | Wall at scale 1000 (s) |
|---|---|---:|---:|---:|---:|---:|
| reader | hdf5 | 0 | 89.9 | 93.2 | +3.6 % | 0.621 |
| reader | hdf5 | 2 | 90.1 | 93.0 | +3.3 % | 1.173 |
| reader | root | 0 | 88.3 | 90.3 | +2.3 % | 8.026 |
| reader | root | 2 | 88.4 | 90.5 | +2.4 % | 8.456 |
| reader | parquet | 0 | 91.8 | 97.5 | +6.2 % | 3.414 |
| reader | parquet | 2 | 92.1 | 99.4 | +8.0 % | 2.651 |
| reader | arrow | 0 | 89.5 | 91.9 | +2.7 % | 0.624 |
| reader | arrow | 2 | 90.0 | 91.9 | +2.2 % | 1.055 |
| reader | arrow (memory map) | 0 | 90.0 | 137.5 | +52.9 % | 0.592 |
| reader | arrow (memory map) | 2 | 90.0 | 138.1 | +53.5 % | 1.429 |
| reader | csv | 0 | 92.4 | 95.2 | +3.0 % | 1.380 |
| reader | csv | 2 | 92.2 | 95.5 | +3.5 % | 2.561 |
| reader | jsonl | 0 | 95.7 | 100.9 | +5.5 % | 1.354 |
| reader | jsonl | 2 | 95.6 | 98.1 | +2.6 % | 2.446 |
| reader | npy | 0 | 87.7 | 87.7 | +0.1 % | 3.829 |
| reader | npy | 2 | 87.9 | 87.9 | +0.1 % | 6.031 |
| reader | npy (memory map) | 0 | 88.3 | 134.0 | +51.8 % | 1.680 |
| reader | npy (memory map) | 2 | 88.5 | 134.0 | +51.4 % | 3.695 |
| task | Reading | 0 | 95.6 | 98.9 | +3.5 % | 19.520 |
| task | Reading | 2 | 95.8 | 98.6 | +2.9 % | 21.568 |
| task | Preprocessing | 0 | 95.9 | 98.0 | +2.2 % | 35.954 |
| task | Preprocessing | 2 | 96.4 | 100.9 | +4.6 % | 31.904 |

## Prefetch defaults

The rule: each task's `prefetch_batches` default in `configs/workflow.yaml` is the faster of 0 and 2 for that task on
the default input (HDF5) at the largest scale; a lead under 5 % is a tie, which keeps 0, the simpler. Where single runs
fall on both sides of the threshold, series of six alternating runs per depth are measured, and the pooled median of
every series decides. Measured:

| Task | Prefetch 0 | Prefetch 2 | Default |
|---|---:|---:|---:|
| Reading | 9.535 s | 8.066 s | 2 (15 % faster) |
| Preprocessing | 10.148 s | 9.613 s | 0 (a tie: pooled median leads of 4.2 % and 4.8 %) |

Preprocessing's lead for prefetch 2 sits on the threshold: single runs have measured it between -1.3 % and +8.4 %, and
at 5.3 % in the run above. Series of six runs per depth of the benchmark's own child at scale 10,000, in alternating
order
(`scripts/benchmark.py --measure preprocessing --format parquet --input <bench-dir>/scale-10000/reading-2 --depth 0`,
then `--depth 2`, each with a fresh `--target`), were measured four times during the build, with median leads of 3.7 %,
4.5 %, 3.2 % and 7.5 %: a single series falls on either side of the threshold. Pooled, the two series on the final
code give a 4.2 % median lead (12 pairs) and all four give 4.8 % (24 pairs): a tie, which keeps 0. The 3.2 % series
measured medians of 11.453 s at prefetch 0 and 11.081 s at prefetch 2. Absolute times vary with the machine's load
between runs; the alternating order gives both depths the same conditions.

The producer thread pays off where reading and processing overlap: decompressing HDF5 while the consumer writes
Parquet. Preprocessing reads its input faster than it applies the rules and writes, so a reader ahead of it gains less
than the 5 % tie threshold. The plain-read reader cells favour 2 for every format, with the largest gains on the
columnar formats; the format overlays set no stream setting, so the task defaults apply to every format, and an overlay
of one's own may still set `reading.prefetch_batches`. The producer thread costs memory: up to two batches queued and
one in production. Measured, peak RSS at prefetch 2 minus prefetch 0 ranges from -1.1 MiB (Reading, scale 100) to
+12.3 MiB (Preprocessing, scale 10,000), and stays within 1 MiB at every scale for the hdf5, root and parquet readers
and the memory-mapped npy reader.

## Memory maps

At scale 10,000, prefetch 0:

| Reader | Default (plain reads) | `memory_map: true` |
|---|---|---|
| arrow | 0.541 s, 96.6 MiB | 0.662 s, 554.4 MiB |
| npy | 0.515 s, 90.7 MiB | 0.561 s, 545.4 MiB |

A memory-mapped read keeps every page of the file resident once it is read, so peak RSS grows with the input: about
the decoded size here. On this machine it is not faster either, with the file cache warm. Both readers therefore read
through plain file reads by default; `memory_map: true` remains an option.

## What the measurements changed

A first run (scales 1, 100 and 10,000) found readers whose peak RSS grew with the input. Each cause was isolated in a
probe and fixed in its reader. Peak RSS at scale 10,000, prefetch 0:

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
The speed cost of each fix, measured with one probe before and after (the reader alone, rows counted, prefetch 0,
scale 10,000, one run each):

| Reader | Before | After | Change |
|---|---:|---:|---|
| parquet (pyarrow alone) | 0.399 s | 0.265 s | faster: no read-ahead across row groups |
| hdf5 | 1.362 s | 1.631 s | +20 %: the 64,000-row chunk units are concatenated into 65,536-row batches |
| csv | 5.729 s | 6.217 s | +9 %: more, smaller blocks |
| jsonl | 3.363 s | 4.356 s | +30 %: more, smaller blocks |

Coalescing the small parser blocks is the one speed technique beyond plain vectorized calls in this change; without it
(64 KiB blocks, same probe) every block paid the per-unit conversion and validation on its own:

| Reader | Without coalescing | With coalescing |
|---|---:|---:|
| csv | 6.856 s | 6.217 s |
| jsonl | 5.479 s | 4.356 s |

## Larger than RAM

A literal run of an input that cannot fit in memory: scale 750,000, 1.5 billion rows, 33.5 GiB decoded, 1.13 times
this machine's 29.75 GiB of RAM, at prefetch 2 (about 120 GB of temporary disk):

```
uv run python scripts/benchmark.py --data <bench-dir> --scales 750000 --formats parquet --prefetch 2
```

| Kind | Name | Rows | Wall (s) | Million rows/s | Peak RSS (MiB) | Peak at 20 million rows (MiB) | Ratio |
|---|---|---:|---:|---:|---:|---:|---:|
| reader | parquet | 1,500,000,000 | 45.155 | 33.22 | 119.3 | 108.3 | 1.10 |
| task | Reading | 1,500,000,000 | 550.515 | 2.72 | 138.5 | 116.9 | 1.18 |
| task | Preprocessing | 1,494,000,000 | 622.841 | 2.40 | 156.1 | 135.2 | 1.15 |

Every peak stays within 1.25 times its peak at 20 million rows, the scaled run's largest scale, over 75 times the rows.

## Known limits

- **A single Parquet input file.** Its footer, held while the reader streams the file, grows with its row groups:
  about 5 KiB per row group at five columns ([measured](#many-batches)), so a file of 20,000 row groups adds about
  100 MiB. A directory of part files avoids it, since the reader holds one part's footer at a time; DARE's own files
  are written that way. Neither a larger `batch_rows`, which leaves an input's footer as it is, nor writing without
  column statistics, which saves about 3 % in a reader, bounds it.
- **One platform.** These numbers are from Windows; on Linux the benchmark reads `VmHWM` instead and has not been run
  here.
