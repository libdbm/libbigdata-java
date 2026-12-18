# libbigdata bugs

Defects found in libbigdata (`com.libdbm:libbigdata`, source at
`~/DEVELOPMENT/PERSONAL/PUBLISHED/libbigdata-java`) while building the cold store. Each entry gives
the version it was found in, how to reproduce it, the workaround in Tritempora if there is one, and
its status upstream. Remove a workaround once the fixed version is adopted, and record that here.

Missing features and design choices (for example, whole-chunk reads under the `page` limit) are not
listed as bugs; their analysis belongs in `docs/cold-store-spec.md`. Proposed changes, each with the
measurement behind it, are listed under [Proposals](#proposals) for the owner to accept or decline.

| # | Found | Version | Summary | Status |
|---|---|---|---|---|
| 1 | 2026-12-04 | 1.0.3 | `ParquetFile.read(group, columns, rows)` with an empty `rows` returns every column as an empty `ListColumn` | Open: the owner is fixing it upstream |

## 1. An empty row selection returns list columns

**Found:** 2026-12-04, stage C2 task 6, in libbigdata 1.0.3.

**Behaviour:** `ParquetFile.read(group, columns, new int[0])` returns a table whose schema is right
but whose columns are all `ListColumn`s of size 0, whatever their types. The same read with one row,
`new int[] {0}`, returns the right column classes (`IntegerColumn`, `FixedColumn` and so on). A
caller that casts columns by schema type, as `Reader.facts` does, fails with a
`ClassCastException`.

**Expected:** an empty table whose columns have the same classes as a non-empty selection, or at
least classes that match the schema.

**Reproduce:** with any fact file, read the payload columns of group 0 with no rows and inspect
`table.column(1).getClass()`; for the fact file schema, `observed_at` comes back as a `ListColumn`.

**Cause:** in `format/parquet/internal/reader/Reader.group`, a selection with no rows yields no
spans, and the read returns `Table.empty(NAME, schema)`. `core/internal/Columns.empty` gives every
field a boxed `ListColumn`, which is its documented behaviour, whereas decoding gives each column
the class of its type (`FixedColumn` for a UUID, `IntegerColumn` for an int64). `Columns.of(field,
data)` is not a fix as it stands: it leaves UUID fields boxed, where the decoder gives a
`FixedColumn`.

**Workaround in Tritempora:** `Reader.facts` returns an empty list for no picks without reading
(`modules/tritempora-storage-columnar/src/main/java/com/tritempora/storage/columnar/Reader.java`), covered by
`ReaderTests.testNoPicksBuildNoFacts`. Reading nothing is the better behaviour anyway, so the guard
can stay after a fix.

**Status:** open; the owner is fixing it in libbigdata (2026-12-04).

## Proposals

Written at stage C5B, task 8 (2026-12-13), against libbigdata 1.0.6 and libcompress 1.1.1, from the
measurements in section 2.8 of `docs/cold-store-spec.md`. None is a defect; each is a change the
cold store would use. The source was read at the 1.0.6 commit; no libbigdata file was edited.

| # | Proposal | Measurement | Expected gain |
|---|---|---|---|
| P1 | Judge chosen groups, and each alternative of an OR, with statistics and filters together | resolve: a third of the samples | resolve about a third faster |
| P2 | Keep the Bloom filters read | resolve: every call rereads them | fewer reads per resolve |
| P3 | Expose each page's bounds and first row | 65,536-row groups: lookups 11 to 27 times slower | large groups at small-group read cost |
| P4 | A compact read plan per column chunk in place of the Thrift footer | 17.5 KB a row group; 2.6 GB at 390M facts | most of the open tier's heap |
| P5 | Write `sorting_columns` | none; for other engines | other engines learn the file order |
| P6 | A compression level, with faster levels in libcompress | ZSTD 31% of sync; levels 1 to 3 cost the same | up to a quarter of sync, with LZ4 as the bound |

### P1. Judge chosen groups, and each alternative of an OR, with statistics and filters together

**Now:** `ParquetFile.groups(RowFilter)` builds a reader and judges every group of the file
(`Reader.kept`), and a group is dropped only if its statistics rule out the whole filter, or else
its Bloom filters do. Asked about many targets at once as one `OR` of `EQ`s, a retraction index kept
78 of its 79 groups, since some target lies within almost every group's bounds even when none is in
its filter.

**Tritempora's workaround:** `Retractions.probed` asks once for each index group whose bounds admit
the targets, with only the targets inside those bounds. That keeps 3 of 79 groups, but each call
judges every group of the file again. In the profile of resolve on the full dbpedia store, that
judging is about a third of the samples (section 2.8, task 4).

**Proposed:** either `groups(RowFilter, int[] candidates)`, judging only the groups named, or the
judgement made per alternative: an `OR`'s alternative survives a group only if both the statistics
and the filter admit it, and the group is kept if any alternative survives. Either removes the
workaround's repeated passes; the second also serves engines that send one `IN` list.

**Expected gain:** the third of resolve's samples, so resolve on the full store from about 7.4 ms
towards 5 ms (an estimate).

**Stage C5C (2026-12-14):** the entity probe (C5C-1) meets the same cost on every lookup. With
`groups(RowFilter)`, the entity p50 went from 1,533 to 4,142 us on the synced store, and from 263
to 2,206 us on the bulk store, whose files hold no entity filters. Almost all of that is the judging
of every group in the file. The first form, written as `groups(RowFilter, List<Integer> candidates)`
(candidates in any order, a repeat judged once, one out of range INVALID), has been written and
tested against a copy of 1.0.6, with `Reader.kept` taking the candidates and two tests in
`ParquetFileTests`. One test damages the filters of the groups not named, and fails when every group
is judged. The patch is held until the owner's current libbigdata changes settle; nothing in
libbigdata's tree was left changed.

### P2. Keep the Bloom filters read

**Now:** a filter is read from storage on first use by each `groups(RowFilter)` call, so a resolve
that asks about many index groups reads the same filters repeatedly.

**Proposed:** keep the filters read with the open `ParquetFile`, within its read budget, as the
footer is kept. Retraction filters cost 2.0 B an entry: 28 MB for the full store's 13.8M entries.

**Expected gain:** fewer storage reads per resolve. The share was not measured apart from P1's.

### P3. Expose each page's bounds and first row

**Now:** libbigdata writes page indexes (each page's min, max and null count, and where each page
is) and uses the offset index to skip pages when `read(group, columns, rows)` names rows. The
bounds are not exposed, so a caller cannot ask which pages hold a key.

**Measurement:** with 65,536-row groups and 32 KiB page splits on the 40M slice, the open tier's heap
halved (17.4 to 8.1 B a fact; footer objects 152 MB to 5 MB), but every lookup was 11 to 27 times
slower, as each decodes its whole group (section 2.8, task 7). Without page bounds, a lookup would
have to decode the whole group's `entity` column to find its rows.

**Proposed:** `ParquetFile.pages(group, column)`, each page's first row, row count, min and max from
the column and offset indexes, decoded on request.

**Expected gain:** a lookup reads one page of each column in a large group, about what a 2,048-row
group costs today, so the group size can be raised for heap without the read cost.

### P4. A compact read plan per column chunk in place of the Thrift footer

**Now:** an open file keeps the whole parsed footer: for every column chunk a `ColumnMetaData`, a
`ColumnChunk`, `Statistics`, decoded `ColumnBounds` and their maps, names and boxed values. In the
open tier of the full dbpedia store (237 files, 395,037 row groups, 6.8M column chunks) those
objects were 2.6 GB, and most of a further 3.7 GB of byte arrays was likely footers too: about
17.5 KB a row group, or about 180 GB of heap at 10 billion facts in 2,048-row groups (measurement 6).

**Proposed:** keep, per column chunk, what a read needs (offsets, sizes, codec, encodings, page
index locations, row count) in flat arrays, and decode a group's statistics only when asked, and
only for the columns asked (`Group.bounds` would become a call).

**Expected gain:** the open tier's heap from about 17.5 KB to a few hundred bytes a row group, at
any group size. With P3 it decides section 5.3's row group size.

### P5. Write `sorting_columns`

**Now:** no `sorting_columns` is written in a row group's metadata, and `ParquetOptions` has no way
to state it. The cold store's fact files are sorted by realm, graph, entity and attribute, then
`applies_from`, `created_at` and id descending (section 5.3), and its valued copies by key.

**Proposed:** `ParquetOptions.sorting(List<SortingColumn>)`, written into each row group.

**Expected gain:** none in Tritempora, which knows the order from the format version
(`tritempora.cold.format`). It lets Spark and DuckDB know the order (stage goal 7, Parquet's own features first).

### P6. A compression level, with faster levels in libcompress

**Now:** libbigdata's Parquet `Codecs` always builds `ZSTDOptions.defaults().withChecksum(true)`,
level 3. libcompress offers `ZSTDOptions.withLevel`, from 1 to 22. In the profile of a columnar sync
of the 40M slice (task 6), ZSTD is 31.2% of the samples: 16.9% compressing valued copies, 14.3% fact
files. Match finding (`Finder`) is 15.8% and the frame checksum 0.5%.

**Measurement:** 400 row groups of a valued copy, 228 MB once decoded, rebuilt as PLAIN-style pages
of at most 1 MiB (an approximation of libbigdata's pages: no dictionary or delta encoding) and
compressed with libcompress:

| Codec | Of raw size | Compress | Decompress |
|---|---|---|---|
| ZSTD level 3 (libbigdata's) | 0.203 | 309 MB/s | 1,713 MB/s |
| ZSTD level 1 | 0.208 | 340 MB/s | 1,734 MB/s |
| ZSTD level 4 | 0.198 | 103 MB/s | |
| ZSTD level 6 | 0.193 | 69 MB/s | |
| LZ4 (`LZ4_RAW`) | 0.263 | 1,495 MB/s | 4,655 MB/s |
| Snappy | 0.287 | 1,637 MB/s | 3,904 MB/s |

- A level alone buys little: level 1 compresses 10% faster than level 3 in libcompress, and
  levels above 3 are three to four times slower for 2% to 5% smaller pages. Reference ZSTD's
  levels 1 and 2 and its negative (fast) levels use cheaper match finders; libcompress's levels 1
  to 3 appear to cost the same.
- LZ4, already offered as `LZ4_RAW`, compresses five times and decompresses 2.7 times as fast as
  ZSTD level 3, for pages 29% larger.

**Proposed:** a `level` in `ParquetOptions`, passed to the codec (and the same in libbigdata's other
writers); and in libcompress, cheaper match finding at levels 1 and 2 and the negative levels.

**Expected gain:** with a level alone, about 1% to 3% of sync. With fast levels, between that and
LZ4's bound: the valued copies in LZ4 would save about 13% of sync CPU (16.9% at a fifth of the
cost), and every file in LZ4 about 25%, for about 29% more bytes. Choosing a codec for the copies
needs no libbigdata change; it is the owner's decision at checkpoint C.

