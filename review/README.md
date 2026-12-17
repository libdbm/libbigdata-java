# Engineering review of libbigdata-java

**16–17 December 2026 · 1.1.0 working tree · HEAD `1fe606a` plus ten edited Java files**

**Verification** · 12,858 passed, 1 failed, 17 skipped. The reference build stopped at the recovery shutdown test. A separate formatting check also failed. See [verification](#7-verification-and-reproducibility).

**Release recommendation — hold mixed transactional writes until uncertain decisions can be reconciled.** I reproduced a transaction that committed a file and lost its in-memory insert in the same live engine. A caller could reasonably retry after the reported I/O error. Standalone read-only analytics have a different risk profile. The immediate concerns there are inconsistent result contracts, deadlines and memory limits.

The most promising measured optimization is in Parquet random access. With 4,096 row groups, reusing row offsets and omitting an unused array cut caller-thread allocation for one selected row from about 63 KB to 13–14 KB in an isolated prototype. This is a useful first change before redesigning the footer.

| Priority | Finding | Evidence | Completion criterion |
|---|---|---|---|
| High | H1 · Ambiguous commit can split a mixed transaction | [Two lost replies](probes/DecisionProbe.java) | File and catalog agree after recovery, or the affected names remain explicitly unavailable |
| High | H2 · Shutdown and session queueing can exceed the requested deadline | [Paused session](probes/ReviewProbe.java) and failing recovery test | A blocked operation returns TIMEOUT within tolerance, cleanup finishes exactly once after release |
| High | H3 · Arrow limits and Parquet schemas depend on the entry point | [Reader probes](probes/ReviewProbe.java) | Equal logical results, including schema order, for equivalent requests |
| High | H4 · DataFrame terminals bypass statement settings | [Fixed clock and timed sort](probes/ReviewProbe.java) | Same statement time, deadline and planning limits across terminals |
| High | H5 · Strict Top-N can retain unaccounted state | EXPLAIN, [probe](probes/ReviewProbe.java) and reservation code | Spill or return LIMIT on refusal, including scratch and independent keys |
| Medium | M1 · A point read pays for every row group | [Allocation probe](probes/SparseProbe.java) | Flat per-read group bookkeeping after open |
| Medium | M2 · Repeated recovery listings, worker growth and duplicate dispatch | [Log history probe](probes/HistoryProbe.java) and source inspection | Bounded admission, measured listing cost and one write dispatcher |
| Medium / Low | M3 · Interoperability, published API and documentation drift | Build and API inspection | Explicit compatibility matrix, clean verification and accurate defaults |

## 1. Architecture and design patterns

### Purpose and boundaries

This is an embedded analytical database library with its own data model, planner, execution engine, codecs and lake table protocols. It can also be used purely as a file library. A Java application can register data, query files in place, stream results and coordinate changes across local or object storage without a separate query service. The CLI is one consumer. A second concrete workload, described in the local `libbigdata-bugs.md`, is long-lived Parquet handles serving sparse lookups. Those two workloads reward different optimizations.

I reviewed the current source, build, tests, benchmark harness and the existing draft `FIX-PLAN.md`. The scope was a repository-wide inventory plus selected end-to-end paths and fault injection. Individual codecs and every SQL expression were not exhaustively audited. I assumed both analytics and sparse lookups matter, with application-controlled SQL and potentially untrusted files. The engine itself advertises untrusted SQL, so the review also considers a shared service. All experiments used copies or in-memory fixtures. The existing source and test edits remain intact.

The [module descriptor](../src/main/java/module-info.java) exports 15 packages and registers seven format providers. The snapshot contains 503 production Java files with 147,253 physical lines and 662 test-side Java files with 175,754 lines, counting blanks and comments. SQL accounts for 58,443 production lines and the format packages together account for 57,049. One Maven artifact keeps deployment straightforward. JPMS hides implementation packages from consumers, while internal layering depends on convention and [LayerTests](../src/test/java/com/libdbm/bigdata/LayerTests.java#L32).

```text
CLI / Java callers
 ├─ Session → SQLEngine → parser → bindings → logical plan ─┐
 ├─ DataFrame → immutable operations → logical plan ────────┤
 │                                                       ↓
 │                       pushdown → physical plan → Operator.next()
 │                                ↙                 ↓             ↘
 │                  registered tables           file scans       spill
 │                                                   ↓
 └─ Public readers / writers ──────────────── Format / Scan / Sink
                                                     ↓
                              Storage → local files / memory / S3

Writes → catalog overlay + pinned participants → intent → sorted locks
       → prepare → durable decision → catalog swap → apply → finish
```

- **Facade and command objects.** [SQLEngine](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L1187), Session and DataFrame present separate entry points. Statement variants retain syntax. Frame operations defer execution while deriving the schema opportunistically. [QueryPlanner](../src/main/java/com/libdbm/bigdata/sql/internal/planner/QueryPlanner.java#L49) applies filter then projection pushdown. The physical layer selects kernels, join shapes and materialization strategies.
- **Composite, iterator and strategy.** Logical and physical plans are trees. Operators pull batches through `next()`, signaling failure separately from end of input. [PhysicalFilter](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalFilter.java#L117) returns the original batch when all rows pass, propagates selected indices when possible and gathers otherwise. [Pruning](../src/main/java/com/libdbm/bigdata/sql/internal/planner/Pruning.java#L22) conservatively translates predicates. SQL retains the exact predicate. A direct scan's filter may only eliminate whole groups.
- **Registry, factory and adapters.** [Formats](../src/main/java/com/libdbm/bigdata/scan/Formats.java#L52) discovers implementations with ServiceLoader and supports explicit registries. Delta precedes Iceberg for overlapping metadata. [Storage](../src/main/java/com/libdbm/bigdata/storage/Storage.java#L12) models range reads, publish and staged writes without requiring filesystem rename semantics. MemoryStorage and fault hooks make the protocols testable.
- **Transaction coordinator and unit of work.** [Catalog](../src/main/java/com/libdbm/bigdata/sql/internal/Catalog.java#L312) tracks first-access pins and changed names. [Commit](../src/main/java/com/libdbm/bigdata/sql/Commit.java#L86) coordinates durable participants. [Followed](../src/main/java/com/libdbm/bigdata/scan/internal/Followed.java#L152) overlays unresolved log decisions for cooperating readers. Separate readers of underlying files can see intermediate physical publication. Registered tables live in process memory. Neither a global start-time snapshot nor persistence of that catalog across a restart should be promised.
- **Scoped execution context.** Deadlines, start instants, bindings, budgets and transaction visibility flow through scoped values. This avoids passing a dozen arguments down every operator. It also makes missing bindings hard to spot at a new terminal or thread boundary, as H4 demonstrates.

### SOLID assessment

| Principle | Assessment and concrete change |
|---|---|
| Single responsibility | Strong around individual scans and many kernels. SQLEngine also owns admission, thread handoff, stream cleanup, catalog mutation, authorization and transaction coordination. Extract lifecycle and execution policy before subdividing the grammar. |
| Open/closed | The format registry extends file access cleanly. Table functions, COPY options and some SQL paths still know concrete formats. Keep SQL syntax in the planner and move format-specific option validation into provider adapters as new formats arrive. |
| Liskov substitution | Storage adapters share contract tests. Callers switching between readers and scans can observe different column order, limits and empty representations. Define common logical guarantees and separately document which physical column types are guaranteed. |
| Interface segregation | Scan, Sink, Mutations, Input and Prepared separate capabilities well. [ParquetScan](../src/main/java/com/libdbm/bigdata/format/parquet/ParquetScan.java#L39) exposes unexported Sized, Profiled and Profile types. Move planner-only access behind an adapter or publish a supported profile DTO with a migration path. |
| Dependency inversion | Formats depend on scan and storage abstractions, and the core stays below them. The SQL and DataFrame packages import each other. Keep public convenience methods, but move shared terminal execution into one internal component. Check dependencies in compiled classes as well as import text. |


## 2. Algorithmic efficiency and complexity

These are source-derived bounds, independent of the timing experiments. Unless stated otherwise, assume constant-width keys and values, one operation per expression node, expected constant-time hash access, and exclude final output storage. Strings, nested values, decimal arithmetic and spilled I/O add costs proportional to the values touched. An eager terminal also holds the result, sometimes alongside the source batches during concatenation.

### Query planning and execution

| Function or path | Time | Auxiliary space | Why it matters |
|---|---|---|---|
| [Bindings.of](../src/main/java/com/libdbm/bigdata/sql/internal/Bindings.java#L64), A syntax nodes and P positional markers | O(A + P log P) plus parameter validation | O(A + P) | Walks every node, collects parameters and sorts `?` by text position. Parsing and planning have separate work limits. |
| [Profiles.sketch](../src/main/java/com/libdbm/bigdata/sql/internal/Profiles.java#L39) and [Sketch](../src/main/java/com/libdbm/bigdata/core/internal/Sketch.java#L12), N rows, H registers | O(N + H) plus text bytes | O(H) plus largest encoded value | H is 4,096. A cold profile scans the column, including UTF-8 conversion for text. A cached hit is expected O(1). Concurrent misses can repeat the scan. |
| [Orders.exhaustive](../src/main/java/com/libdbm/bigdata/sql/internal/planner/Orders.java#L122), T tables, E equalities | Conservative O(3^T · T · E) | O(2^T + E) | Enumerates subset splits. Connectivity and size scan edges, and an improving split recomputes both side sizes. Limited to eight tables. |
| [Orders.greedy](../src/main/java/com/libdbm/bigdata/sql/internal/planner/Orders.java#L167) | O(T³ · E) upper bound | O(T + E) | O(T²) candidates can each rescan T leaves and E edges per leaf. Applies to connected graphs with 9–30 leaves. Disconnected or larger graphs skip this reorder. |
| [PhysicalFilter](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalFilter.java#L117), N rows, B per batch, C columns, R retained rows | O(N + R·C) for a simple predicate and gathering | O(B) indices plus up to O(B·C) copied values | A selection vector can defer or avoid gathering. One call can skip many empty batches. |
| [PhysicalHashJoin](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalHashJoin.java#L49), L probes, R build rows, J candidate matches | Expected O(L + R + J), worst O(L·R + L + R) | O(R) build plus output batch in memory | J includes residual failures. A hot key can dominate even with few outputs. Salted repartitioning cannot split one identical key. The depth fallback uses block nested loops. |
| [PhysicalAggregate](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalAggregate.java#L198), S grouping sets, G total groups | Expected O(N·S) for simple fixed-state aggregates | O(G + D), D retained distinct or aggregate values | A global count uses constant state. LIST and ordered aggregates can retain input-sized state and ordering adds sorting. Overflow groups are partitioned 16 ways, up to eight repartitions. |
| [Ordering.sorted](../src/main/java/com/libdbm/bigdata/sql/internal/physical/Ordering.java#L235), N rows, P radix passes, R digit buckets | Fixed-width radix O(P·(N + R)), comparator path O(N log N) comparisons | O(N + R) for fixed key width | Stable typed paths exploit constant bits and existing order. Long shared string prefixes require more work. |
| [PhysicalSort](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalSort.java#L244), U initial runs, F ≤ 64 active cursors | Run sorting plus O(N log F) per merging pass, up to ⌈log₆₄ U⌉ passes for U > 1 | Run buffer or O(F·B) merge rows plus run metadata and disk | Every additional pass rereads intermediate data. Merge heap growth currently recopies its array for each nonempty cursor. |
| [PhysicalTopN.Ranker](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalTopN.java#L131), K winners, Q = max(K, 1024) | O(N + Σ sort(K + candidates per flush)) upper bound for fixed keys | O(K + Q + B) rows plus keys and merge scratch | This is buffered sorting. Frequent reservation refusals can sort the same winners again on every input batch. A heap-based complexity claim would misdescribe it. |
| [PhysicalWindow.framed](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalWindow.java#L1769), W rows in a partition after sorting | O(W) prefix sums or monotonic queue, O(W log W) moving floating sums, O(Σ frame lengths) generic fallback | O(W) for common in-memory frame arrays, plus aggregate-specific state | Generic recomputation can be quadratic before the work cap. Floating segment trees avoid carrying NaN or cancellation across frames. |
| [DataFrame.add](../src/main/java/com/libdbm/bigdata/dataframe/DataFrame.java#L573), K successive operations | O(K²) total reference copying plus schema derivation | O(K) final chain, O(K²) if all prefixes retained | The builder copies its growing operation list on every append. Relevant to generated pipelines. |

Two low-risk reductions follow directly from the loops. Cache cardinality by mask inside `Orders.exhaustive` and compare the cached child sizes when orienting a pair. In `PhysicalWindow.framed`, a COUNT-only frame allocates and populates integer and double arrays it never queries. Specialize that branch to a single non-null prefix array, or compute frame length directly for COUNT(*) where the frame semantics allow it. Keep the existing floating-point path for SUM and AVG.

### Formats, discovery and durability

| Path | Time and storage | Practical consequence |
|---|---|---|
| [Glob.matches](../src/main/java/com/libdbm/bigdata/format/dataset/internal/Glob.java#L57) | O(path length × pattern tokens) time, O(tokens) space per match | Four reusable state arrays per call avoid recursive backtracking. Directory listing and repeated matching still scale with all visited names. |
| [JSONReader](../src/main/java/com/libdbm/bigdata/format/json/JSONReader.java#L297) | O(input bytes) decoding for a full read plus schema inference and conversion. Uncapped storage reads retain O(input bytes) text. | The capped storage path samples and batches. The InputStream overload collects text before parsing. A small row prefix alone does not guarantee small memory. |
| [ParquetFile.groups](../src/main/java/com/libdbm/bigdata/format/parquet/ParquetFile.java#L112) and [Reader.kept](../src/main/java/com/libdbm/bigdata/format/parquet/internal/reader/Reader.java#L434) | With G groups, C flat chunks each and F filter nodes, group metadata is O(G·C) at open for a fixed schema. Filtering is roughly O(G·(C + F)) plus Bloom bytes and requests. | The public handle retains decoded bounds in addition to the footer. Each filter call rebuilds group state and may reread Bloom filters. Nested schema paths add work. |
| [Reader.group](../src/main/java/com/libdbm/bigdata/format/parquet/internal/reader/Reader.java#L463) | O(G + S + K) setup for K picked rows and schema work S, then page-index work and decoding. O(G + K) extra array slots plus schema and decoding buffers. | Even a one-row indexed read traverses all G groups. Missing indexes or nested data may require whole chunks. See M1. |
| [DeltaLog.listing and fold](../src/main/java/com/libdbm/bigdata/format/delta/DeltaLog.java#L166) | O(V log V) sorting V versions, plus listing, checkpoint and replay work. Space includes O(V) version data and live snapshot state. | The same-target memo check follows listing. Reuse reduces replay, while remote listing remains. Contiguity checks protect against missing actions. |
| [Iceberg Planner.plan](../src/main/java/com/libdbm/bigdata/format/iceberg/internal/Planner.java#L331) | Manifest discovery visits M list records and A entries in selected manifests, O(M + A) for fixed schema and predicate before delete association. Space includes selected manifests and file/delete descriptors. | Partition summaries skip data manifests. The list is still read each plan. Retain the snapshot-wide cap even when entries are streamed. |
| [StorageTransactionLog.pending](../src/main/java/com/libdbm/bigdata/storage/StorageTransactionLog.java#L497) | O(H log(T + 1)) expected indexing for H listed objects in T transaction folders plus record I/O. O(H) names plus decoded pending records. | The method materializes the listing before returning a stream. Finished transactions also enter the map before filtering. Grace-period compaction limits age, not write volume. |
| [Commit.lakes](../src/main/java/com/libdbm/bigdata/sql/Commit.java#L86) | O(P log P) sorting P participants, O(P) participant references plus records and staged data. | Includes ordered remote calls, retries, lease waits and recovery scans. No CPU bound describes elapsed time when a backend stalls. |

### M1 · A measured Parquet optimization

A single-row read goes through the [Reader constructor](../src/main/java/com/libdbm/bigdata/format/parquet/internal/reader/Reader.java#L172), which rebuilds a prefix-sum array and allocates a boxed verdict array for the whole file. [Part](../src/main/java/com/libdbm/bigdata/format/parquet/internal/reader/Reader.java#L1385) needs one start. The public file already knows that number. [skip](../src/main/java/com/libdbm/bigdata/format/parquet/internal/reader/Reader.java#L879) returns immediately without a filter.

I ran [SparseProbe](probes/SparseProbe.java) on JDK 25 with MemoryStorage, four rows per group, one integer column, repeated reads of group zero and row zero, 1,500 warm-ups and 3,000 measured calls per sample. The JVM thread allocation counter excludes file creation and opening.

| Groups | Current bytes per read | Prototype bytes per read |
|---:|---:|---:|
| 1 | 13,136–14,807 | 13,112–14,765 |
| 256 | 16,192–16,671 | 13,112–13,821 |
| 4,096 | 62,373–63,266 | 13,204–14,221 |

The temporary variants computed starts once on the parsed footer and allocated verdicts only when filtering. The observed difference at 4,096 groups is consistent with about 12 bytes per group per call on this JVM. The counter measures allocated bytes only. Retained heap, S3 latency and application throughput require separate tests. The table uses the version with a private offset array. It passed 258 focused Parquet tests in a temporary copy. Neither prototype was merged or tested across the full suite. For production, keep any shared array private and immutable after construction, expose `firstRow(index)`, include retained bytes in the estimate, or pass the existing `Group.first()` directly for random access.

The tested constructor change in the temporary copy was small. The prototype also changed the internal Parsed record into a class that owns a private final array, initialized it once from the footer and counted it in the memory estimate. A production change should check whether any users of that internal type rely on record equality.

```java
// Reader constructor. Parsed owns its immutable row offsets.
this.starts = parsed == null ? starts(this.footer.groups()) : parsed.starts;
this.verdicts = filter == null ? null : new Boolean[this.footer.groups().size()];
```

The next optimization should limit the groups considered. Add a candidate-list overload with validated and deduplicated indexes, avoiding a file-sized scratch array for a sparse set. Evaluate statistics and Bloom membership together for each equality in an OR. Today [judge](../src/main/java/com/libdbm/bigdata/format/parquet/internal/reader/Reader.java#L906) can admit alternative A by statistics and a different alternative B by Bloom membership, even when neither survives both. This costs reads while preserving correctness. Keep unknown evidence conservative. Test missing statistics, nulls, repeated fields and damaged indexes against an unpruned scan.

Only then consider a bounded per-file Bloom cache and optional page bounds. [Parquet's page index specification](https://parquet.apache.org/docs/file-format/pageindex/) distinguishes locating candidate values with ColumnIndex from locating rows with OffsetIndex. Expose both lazily, support missing indexes and avoid treating approximate bounds as exact matches. Revisit compact footer storage if heap profiles still show retained metadata dominating. The local consumer notes are historical workload evidence, not measurements of this snapshot.

### M2 · The cost of an empty transaction log result

[HistoryProbe](probes/HistoryProbe.java) wrote completed, aborted transactions through the public log API. Each left a decision and a finished marker. Every call to `pending()` returned zero records. The test used MemoryStorage, a 768 MiB Java heap limit, five warm-up calls and nine measured calls per size. Setup was excluded. The process shared the machine with other tests, so treat elapsed times as indicative.

| Finished transactions | Median time to discover zero pending | Median caller-thread allocation |
|---:|---:|---:|
| 0 | 0.002 ms | 656 B |
| 1,000 | 1.080 ms | 1,610,464 B |
| 10,000 | 5.862 ms | 13,933,624 B |
| 100,000 | 47.845 ms | 139,681,936 B |

[MemoryStorage.list](../src/main/java/com/libdbm/bigdata/storage/MemoryStorage.java#L232) creates a snapshot of the entries. The log then groups their names before removing finished transactions from consideration. The measurement includes both steps and does not predict remote request latency. The allocation cost is significant even without active work. A lower-risk first step is to remove duplicate discovery within one consistent read phase. An active-only index would require a durable ordering protocol for adding intents, recording decisions and retiring entries. Test a crash after every transition and ensure an index rebuild yields the same visible participants as a full scan. Preserve compatibility with existing logs and other writers.

## 3. Code quality and maintainability

**Strengths.** The comments often explain the invariant that makes an optimization safe, including join nullability, stable ordering, missing statistics and the point beyond which a transaction may no longer be undone. Records and sealed alternatives make many transformations explicit. The tests include external readers, fault injection, resource cleanup, process death, layer checks and SQL/DataFrame parity. The existing suite is unusually broad. Its main missing dimension is combinations of failures and public entry points.

**Concentration of responsibility.** Twenty-two production files have at least 1,000 lines. The largest are Grammar (4,179), LogicalPlanBuilder (2,790), PhysicalPlanBuilder (2,382), PhysicalHashJoin (2,307) and PhysicalWindow (1,959). Length alone is a poor reason to split a grammar. More useful boundaries are join partition scheduling versus match semantics, window frame bounds versus evaluation, and statement lifecycle versus dispatch. Preserve specialized loops and test them against a simple reference implementation before merging them into generic abstractions.

**Duplication with consequences.** Compare [eager dispatch](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L1187) with [stream dispatch](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L1240). Both bind parameters, establish four scopes, check write permissions, dispatch DML and decide whether to acquire table locks. `held` and `writable` classify the same statement types again. A new write variant could be handled in one switch and silently accepted by the default branch of another. Use exhaustive classification, a single non-query executor and two result adapters. Keep the stream lazy. Check target overlaps for CREATE and COPY TO separately from the table mutations.

**Naming and documentation.** Names such as `held`, `known`, `deep`, `pass` and `made` require reading the bodies to discover what they do. Prefer `withTargetLock`, `validateFilterColumns`, `runOnWorker` and `recoverPending` at boundaries. Describe current Java behavior directly where comments refer to a Dart counterpart. The [capabilities document](../CAPABILITIES.md) points at a missing TODO.md, describes a deadline for every statement and advertises a single 8,192-row batch size. [Defaults](../src/main/java/com/libdbm/bigdata/sql/EngineOptions.java#L151) specify no timeout. [PhysicalTableScan](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalTableScan.java#L39) defaults to 1,024 rows, [Scan](../src/main/java/com/libdbm/bigdata/scan/Scan.java#L34) to 10,000 and [Spill](../src/main/java/com/libdbm/bigdata/sql/internal/spill/Spill.java#L42) uses 8,192. [Runner.session](../src/main/java/com/libdbm/bigdata/sql/internal/Runner.java#L164) still describes the former explicit-only budget behavior. Generate a defaults table from contract tests and document the distinct result, decoder, operator and spill budgets.

**Error handling.** `Result<T, ErrorDetails>` and [Kind](../src/main/java/com/libdbm/bigdata/core/Kind.java) make missing input, invalid SQL, resource limits and ambiguous writes distinguishable. Public preconditions can still throw. [Runner.report](../src/main/java/com/libdbm/bigdata/sql/internal/Runner.java#L53) maps several programming errors to INVALID and logs the exception. [Commit.guard](../src/main/java/com/libdbm/bigdata/sql/Commit.java#L316) turns runtime exceptions into IO with `error.toString()` and loses the structured cause. Preserve causes internally, add phase and transaction identifiers, and give clients a stable safe summary. Count internal faults separately from bad user requests. Correctness-critical cleanup outcomes need explicit handling even when logging is disabled. The CLI's shaded dependencies include SLF4J API without a production provider in the POM.

## 4. Security and robustness

This is a defensive review of the design and selected code. The following items distinguish implemented controls from residual risks. I did not perform a dependency vulnerability scan or certify hostile-input resistance.

| Boundary | Existing protection | Residual risk and practical control |
|---|---|---|
| SQL values and expressions | [Bindings](../src/main/java/com/libdbm/bigdata/sql/internal/Bindings.java#L64) matches parameter nodes and validates count and types. The parser and planner bound work. [Regex](../src/main/java/com/libdbm/bigdata/sql/internal/Regex.java#L12) uses a Pike VM with explicit pattern and program limits. | `DataFrame.filter(String)` and `withColumn` accept executable expressions. Pass data through parameters, map identifiers to permitted names and keep raw fragments application-controlled. This distinction follows [OWASP's parameterization and allow-list guidance](https://cheatsheetseries.owasp.org/cheatsheets/SQL_Injection_Prevention_Cheat_Sheet.html). Add a typed expression or bound-predicate API for frames. |
| Files, metadata and tenants | Engine defaults are read-only and rooted at the working directory. [Sources.resolve](../src/main/java/com/libdbm/bigdata/sql/internal/Sources.java#L52) and [LocalStorage.confine](../src/main/java/com/libdbm/bigdata/storage/LocalStorage.java#L731) canonicalize paths. | Read-only still grants reads within the mount. The code documents a remaining check/open race if another party can change the resolved tree. Use dedicated, least-privilege roots, separate writable outputs, restrict who can change parent directories and isolate different tenants. Keep external paths disabled. |
| Resource exhaustion | [Limits](../src/main/java/com/libdbm/bigdata/core/internal/Limits.java#L46) covers footer, nesting, metadata, vector and partition sizes. SQL has configurable output, spill, pair and recursion limits. | Independent caps do not add up to a process-wide ceiling. Validate combinations under load, cap concurrent statements and streams, bound disk usage and restrict access to spill directories. Use an explicit deadline for externally triggered work. H2, H4 and H5 currently weaken enforcement. |
| Transaction records | The log uses a first-writer decision and retains tombstones. | [StorageTransactionLog.read](../src/main/java/com/libdbm/bigdata/storage/StorageTransactionLog.java#L672) reads an entire object using `Math.toIntExact`. [Followed.bytes](../src/main/java/com/libdbm/bigdata/scan/internal/Followed.java#L185) narrows length with a cast. Treat log storage as privileged, validate lengths against a configured record cap before allocation and stream hashing where only a digest is needed. Return typed errors for oversized records. |
| S3 and observability | [Credentials.toString](../src/main/java/com/libdbm/bigdata/storage/s3/Credentials.java#L45) omits secret and session token. [S3 XML parsing](../src/main/java/com/libdbm/bigdata/storage/s3/internal/Errors.java#L52) rejects DTDs. Retry and transport tests cover stalled replies. | Paths, transaction keys, identifiers and exception text may still appear in warnings. Redact at the client/log boundary, restrict log readers and add tests with synthetic sensitive values. A key ID alone is still an identifier. |
| Dependencies and extensions | [POM](../pom.xml) pins SLF4J 2.0.17 and libcompress 1.1.1, with optional picocli 4.7.7. [CI](../.github/workflows/ci.yml) pins actions and runs OSV. | Verify actual advisory job results for a release, include shaded artifacts in the dependency inventory and restrict provider installation to trusted code. Explicit `Formats.of` avoids an unintentional classpath provider. |

**Concurrency model.** Eager statements serialize through a fair engine lock. A stream takes that lock for setup, then pulls outside it under its own guard. A session adds a fair lock for its calls. Transactional streams use volatile ownership flags and check for termination around a pull. These flags indicate state, while a pull and a commit can still overlap. Test a stalled pull raced with COMMIT, ROLLBACK and cancel, including a failed late batch. Avoid holding session locks while calling application callbacks.

[Worker](../src/main/java/com/libdbm/bigdata/sql/internal/Worker.java#L29) requests a 256 MiB platform-thread stack. The pool bounds idle carriers only. [perform](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L566) creates a worker before obtaining the engine lock. Occupied streams keep their workers. The stack size is a JVM hint, not an observed resident allocation. Bound outstanding work before creating workers, include admission in the deadline, allow cleanup through a separate path and report queue depth, active streams and late workers. Measure stack requirements on deeply nested valid queries before lowering the requested size.

## 5. Actionable recommendations

### High · H1. Preserve the outcome of an uncertain mixed transaction

**Reproduced.** [DecisionProbe](probes/DecisionProbe.java) stages an insert into registered table `m` and a COPY to a memory-backed CSV. A transaction-log wrapper lets the underlying decisions execute, then drops the replies to both COMMITTED and the fallback ABORTED. Both underlying calls return COMMITTED. The caller receives `Err(io: lost response)`. The log still contains COMMITTED. `recover()` succeeds and publishes the file. The same live engine returns only `[2]` from `m`, missing `3`. No process restart is involved.

[Session.answer](../src/main/java/com/libdbm/bigdata/sql/Session.java#L251) detaches the overlay before committing. [Commit.failed](../src/main/java/com/libdbm/bigdata/sql/Commit.java#L176) swaps it when reconciliation sees COMMITTED, but returns the original error if reconciliation also fails. Recovery can replay the durable participants. It has no reference to the detached catalog overlay. The [existing lost-answer test](../src/test/java/com/libdbm/bigdata/sql/SessionCommitTests.java#L355) covers only one missing reply.

**Immediate mitigation.** Until fixed, keep registered-table mutations and durable writes in separate transactions where the application can tolerate separate outcomes. Where atomicity is required, keep the affected state on durable participants and use a reconciliation key before any retry. An ordinary IO or TIMEOUT result on this path is insufficient evidence of rollback.

**Design sketch.** Register the in-memory overlay and reserve its affected names under the engine lock before issuing a decision. Route access to those names through the same gate, including new registrations. Give the log an authoritative lookup by transaction ID that still works after `finish` while the decision is retained. An empty pending list does not prove abortion. The following illustrates the state transitions, using proposed helper methods.

```java
// Run under the engine lock. Installation and removal must be idempotent.
return switch (lookupDecision(tx.id())) {
    case COMMITTED -> {
        installOverlayOnce(tx);
        releaseNameReservations(tx);
        yield resumePublication(tx);
    }
    case ABORTED -> {
        discardOverlayAndStaging(tx);
        releaseNameReservations(tx);
        yield Result.err(tx.originalFailure());
    }
    case UNKNOWN -> {
        keepOverlayAndReservations(tx);
        yield Result.fail(Kind.INDETERMINATE,
                "Decision unavailable for transaction " + tx.id());
    }
};
```

Schedule durable publication outside the engine lock. Retain the overlay until resolution, bound pending entries, and surface an actionable error if the authoritative decision is no longer available. A simpler interim policy is to refuse mixed transactions before preparation if reconciliation cannot be provided. That changes the public contract and warrants an explicit compatibility decision.

Also replace the separate `decisionStarted` flag and [worker abandonment CAS](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L1079) with one transition shared by the caller and worker. There is a source-level race between [the final deadline check and marking the decision started](../src/main/java/com/libdbm/bigdata/sql/Commit.java#L125). I did not force that particular interleaving. The timeout must win `PREPARING → ABANDONED` or the worker must win `PREPARING → DECIDING`. A worker that loses the transition must unwind without issuing COMMITTED. A caller that loses it should wait under an explicit decision policy or report an indeterminate outcome with an ID.

Finally, [Commit.lakes](../src/main/java/com/libdbm/bigdata/sql/Commit.java#L101) and [autocommit held](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L514) ignore failures returned from [Recovery.pass](../src/main/java/com/libdbm/bigdata/sql/Recovery.java#L79). Propagate a failed listing before new intent, inside the existing failure and cleanup path. Preserve the current engine-before-sorted-participant lock order. Fault-test zero, one and two lost replies, a failure before intent, expiry, repeated recovery, publication after a lost response and unrelated session access to unresolved names.

### High · H2. Apply one deadline to queueing and shutdown

[Session.execute and stream](../src/main/java/com/libdbm/bigdata/sql/Session.java#L128) create the deadline after an untimed lock acquisition. [SQLEngine.dispose](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L902) marks the engine disposed and calls [Session.close](../src/main/java/com/libdbm/bigdata/sql/Session.java#L205) synchronously before its timed waits. The latter takes an untimed lock and may run participant cleanup. With an injected clock blocking a session until a 300 ms watchdog released it, `dispose(20 ms)` returned success at roughly 304–306 ms. [session()](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L230) also checks openness separately from registering the new session, allowing registration to race the shutdown snapshot.

Use `OPEN → CLOSING → CLOSED` under one monitor. Atomically check and register sessions under that monitor. During disposal, transition and snapshot once. Start tracked closes outside the monitor, signaling completion from each cleanup's `finally` block. Wait only for the remaining monotonic time across session work, recovery and active workers. Return TIMEOUT while cleanup remains outstanding, preserve the spill directory, and let the next call finish the same cleanup. Avoid joining a thread while holding a monitor it needs. Preserve shared-engine behavior.

For statements, create the deadline at API entry and acquire the fair session lock with the remaining duration. Use interruptible waiting when uncapped, preserve the interrupt flag and distinguish CANCELLED from TIMEOUT. Test that a timed-out queued write never runs later.

The working tree already checks whether recovery is alive after a timed join. [testDisposeWaitsForRecovery](../src/test/java/com/libdbm/bigdata/sql/SessionRecoveryTests.java#L770) expects success while its release latch is held. I recommend asserting TIMEOUT while blocked, releasing in `finally`, calling dispose again, then preserving the assertion that no recovery writes happened after shutdown. First wait for an explicit “listing entered” signal so the test cannot pass just because recovery never started.

### High · H3. Make reader contracts independent of input and cardinality

The current edits route five direct storage readers through scans for non-null limits. This improves the common case. The following differences remain observable in [ReviewProbe](probes/ReviewProbe.java).

| Request | Observed | Recommended implementation |
|---|---|---|
| Arrow IPC with 100,000 rows, limits 0 and 1 | [Storage overload](../src/main/java/com/libdbm/bigdata/format/arrow/ArrowReader.java#L246) returns 0 and 1. [Byte array overload](../src/main/java/com/libdbm/bigdata/format/arrow/ArrowReader.java#L362) returns 100,000 for both. | Extract a collector working from the existing Input abstraction. Stop before asking for another block, enforce decoder caps before allocation, trim the final batch before result accounting, and preserve the fast unlimited path. |
| Parquet file `[id, n]`, projection `[n, id]` | Limit zero produces `[n, id]`, limit one produces `[id, n]`. | [Scan.read](../src/main/java/com/libdbm/bigdata/scan/Scan.java#L118) synthesizes an empty result in request order. The direct reader documents file order. Reuse an explicit projected-schema policy for empty and populated results. Preserve file order for that reader and request order for `ParquetFile.read` unless choosing a versioned API change. |
| `ParquetFile.read` picking zero versus one integer row | Same logical field, `ListColumn` versus `IntegerColumn`. | [Reader.group](../src/main/java/com/libdbm/bigdata/format/parquet/internal/reader/Reader.java#L469) falls back to generic `Table.empty`. Share the decoder's physical column factory for typed empty outputs if that behavior is promised. Include UUID, nested and nullable columns. Callers relying on casts need a documented contract. |

The third finding is an interoperability hazard. Generic tables explicitly allow boxed columns. Avoid changing every empty table globally to accommodate one specialized API. Also check the shared read budget. [ParquetReader](../src/main/java/com/libdbm/bigdata/format/parquet/ParquetReader.java#L84) creates a fresh scan for limited reads. [ParquetScan.batches](../src/main/java/com/libdbm/bigdata/format/parquet/ParquetScan.java#L207) has no reference to that reader's shared Budget. Parallel limited reads can therefore lose the shared whole-chunk bound. Thread the budget into the input-level collector.

Use one parameterized suite across Arrow, Avro, Parquet, Delta and Iceberg. Cover zero, one, exact size, above size and absent limits, invalid projections, column permutations, no matches, deletes, nullable schemas and caps on either side of the prefix. Track storage opens, closes and bytes read. Assert values and schema metadata, not just row counts. Separate pruning hints from exact row filters.

### High · H4. Give each terminal one execution context

With `Clock.fixed(Instant.EPOCH, UTC)`, SQL returned the epoch. [DataFrame.execute](../src/main/java/com/libdbm/bigdata/dataframe/DataFrame.java#L639) and [stream](../src/main/java/com/libdbm/bigdata/dataframe/internal/Batches.java#L90) returned wall-clock timestamps. A 100,000-row descending frame sort with a 1 ms timeout succeeded in roughly 12–15 ms in illustrative runs. The clock mismatch is deterministic. The timing varies by machine.

The edited [Runner.scope](../src/main/java/com/libdbm/bigdata/sql/internal/Runner.java#L185) now uses the effective default memory budget. It still binds only spill and memory. Capture the deadline and statement time once. Apply them on the worker during planning, open and every pull. Reuse the engine scope for registered frames. Here is a proposed helper for a standalone terminal using existing primitives.

```java
record Execution(Deadline deadline, Instant started, Runner.Scope scope) {
    <T> T call(Supplier<T> work) {
        return deadline.run(() -> Started.run(started, () -> scope.run(work)));
    }

    <T> T plan(EngineOptions options, Supplier<T> work) {
        return call(() -> Bodies.run(options.bodies(), work));
    }
}
```

Run the whole planning phase under a single body counter. Keep an existing enclosing counter for nested plans. Binding a deadline enables cooperative checks. The hard caller timeout additionally needs the worker handoff currently in `SQLEngine.deep`, with late cleanup owned by the worker. Never reset the deadline per pull or make an expired deadline prevent closing. Exercise an intentionally paused stream, a no-op frame and a blocked input.

### High · H5. Enforce strict memory before retaining buffers

EXPLAIN selected `TopN 100` over 100,000 generated rows. The query returned all 100 winners with `memory(1L).strict(true)`. Returning a result larger than a managed budget alone would prove little. The critical evidence is in [Ranker.add and flush](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalTopN.java#L157). Candidates are retained before reservation, separately materialized sort keys are omitted from the charge and the winner reservation result is ignored. Winners remain necessary across batches, before ownership passes to the caller. [PhysicalSort](../src/main/java/com/libdbm/bigdata/sql/internal/physical/PhysicalSort.java#L168) also appends before trying to reserve and then sorts the oversized buffer to spill.

1. Define the strict cap as the sum of live managed allocations. Document the treatment of input batches, decoder buffers, output, JVM overhead, reservations shared between streams and `threshold(0)`. The current [engine scope](../src/main/java/com/libdbm/bigdata/sql/SQLEngine.java#L158) omits its shared manager when spilling is disabled.
2. Reserve an upper bound before retaining candidates or allocating the merged pool. Count unique backing storage, independent key columns, permutation vectors and scratch space. Hold the old reservation until replacement succeeds.
3. On refusal, spill within already reserved capacity or return LIMIT. A full-sort fallback needs the same guarantee for run creation and merge cursors. Use `Reservation.keep` after releasing references to transient buffers and `release` on all terminal paths.
4. Verify live retained buffers independently of the manager's own counters. Test wide keys, OFFSET, stable ties, skew, cancellation, exceptions and concurrent streams. Require zero reservations and no leaked runs after closing.

### Medium · Performance, concurrency and extensibility

| Order | Change | Evidence and acceptance |
|---|---|---|
| M1 | Remove per-read group arrays, then add candidate pruning and bounded index reuse. | Use the allocation experiment above. Compare p50/p95 latency, retained heap, bytes decoded and range requests for local and object storage with random, sorted and repeated keys. |
| M2a | Instrument the engine before widening concurrency. | Measure queue, parse, bind, plan, first batch, execute, storage wait, spill bytes, recovery scan and commit phases. Compare cold profiles with warm ones. Use these counters for a future EXPLAIN ANALYZE. |
| M2b | Address transaction discovery and lock contention. | `pending()` and `Followed.list` can both list the log. Repeat the history probe on local and S3 storage with fixed active work. Prefer exact transaction lookups for reconciliation and a rebuildable active index only after crash, stale-index and rollback tests. Do not cache away visibility of new decisions. |
| M2c | Share binding, permission checks and mutation execution. | Make read/write classification exhaustive. Compare eager and streamed paths under both read-only settings. Verify a stream that is never pulled has no unintended DML effects. Audit CREATE and COPY targets. |
| M2d | Apply bounded admission and evaluate read concurrency. | Measure identical workloads on one engine and several engines. Consider executing reads over immutable bound snapshots outside the engine lock only after validating file pins, catalog isolation, cancellation and memory sharing. |
| M3 | Make interoperability a required, reproducible CI lane. | Record Python packages, JDKs, skipped tests and reasons, local S3 fixture and Spark dependencies. Pin a reference matrix. Keep optional developer skips separate from mandatory release coverage. Build a downstream JPMS sample. |

### Low · Cleanup after correctness gates

- Preallocate `PhysicalSort.Merge`'s heap to `group.size()` instead of copying for every cursor. The current O(F²) reference copying is bounded at 64 cursors, so prioritize larger costs first.
- Use a shared immutable operation chain or a bulk frame builder only if long pipelines are common. Benchmark construction separately from execution. Avoid a global lock around profile computation when deduplicating cold misses.
- Resolve detached Javadocs, serial warnings, unchecked casts and misleading defaults. Keep existing dialect examples while adding a short Java embedding example with explicit timeouts, a dedicated mount and try-with-resources.
- Add an optional JDBC adapter only if existing Java tools are a target audience. The more immediate feature gaps are typed frame parameters, query profiling, explicit page-index access and transaction outcome inspection.

## 6. Comparisons and feature gaps

| System | Where it has an advantage | When libbigdata is appealing |
|---|---|---|
| DuckDB | [Java JDBC integration](https://duckdb.org/docs/stable/clients/java), persistent database files, profiling and [parallel analytical execution](https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads). Strong baseline for single-machine interactive SQL. | Choose libbigdata for a pure-Java distribution, direct Java column access, custom Storage implementations or control over prepared lake writes. Account for JDK 25 adoption, proprietary API integration and serialized eager execution. |
| Apache Spark SQL | [Distributed executors](https://spark.apache.org/docs/latest/cluster-overview.html), cluster scheduling and [adaptive execution using runtime statistics](https://spark.apache.org/docs/latest/sql-performance-tuning.html). Prefer for work that requires multiple hosts or an existing Spark platform. | A small embedded process can query local and mounted data without running a Spark application. Its low scheduling overhead helps small jobs. There is no comparable distributed execution layer here. |
| Apache Parquet Java | The Apache [ParquetFileReader implementation](https://raw.githubusercontent.com/apache/parquet-java/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ParquetFileReader.java) exposes direct column-index and offset-index reads. Useful for applications owning the entire read plan. | `ParquetFile.read(group, columns, rows)` provides a compact high-level handle integrated with the same Table, SQL and storage types. Candidate-group pruning, public page bounds and allocation scaling are the main gaps for the sparse use case. |

### What the benchmark data supports

I recomputed the following geometric means from the 42 rounded rows in [BENCHMARKS.md](../BENCHMARKS.md#L24). They describe the repository's December 1 measurements on an Apple M5 Max, DuckDB 1.5.5 and Spark 4.1.1. They are not new head-to-head runs.

| Comparator | libbigdata elapsed / comparator elapsed | Queries with lower libbigdata time |
|---|---:|---:|
| DuckDB, 18 threads | 3.62 | 4 / 42 |
| DuckDB, 1 thread | 1.16 | 14 / 42 |
| Spark local, all cores | 0.113 | 42 / 42 |
| Spark local, 1 thread | 0.090 | 42 / 42 |

A lower ratio favors libbigdata. On this dataset, sorting one million IDs by a numeric value took 15.5 ms versus DuckDB's 37.3 ms on one thread and 6.7 ms on 18 threads. A filtered count took 5.5 ms versus 0.6 ms and 0.4 ms respectively. The contrast makes fixed overhead, cold profiling and batch setup good measurement targets. It cannot by itself attribute causality to the planner.

The [Java harness](../bench/Bench.java#L86) materializes a Java table, the [Python harness](../bench/engines/sql.py#L20) uses a DuckDB temporary table or a Spark noop sink. Multi-row answers are summarized as row counts. Equal counts cannot establish equal values, sort order, null handling or types. The published best-of-two method may also favor low-noise passes. For the next comparison, validate canonicalized values outside the timer, compare ordered rows only where order is specified, use explicit numeric tolerances and report all forks. Add scan-only, full consumption, first-batch, concurrent, spilling and sparse object-storage workloads. Include allocation, peak heap, live spill bytes, requests and p95 alongside the median.

### Suggested delivery sequence

1. **Correctness gate.** Add the double-loss reproducer and name-reservation tests. Fix uncertain results, recovery failure propagation and bounded shutdown. Run both execute and stream contention cases, including cross-engine writers. Do not mix a transaction-log format change into this work.
2. **API gate.** Pin the clock and deadline across terminals, fix reader cardinality and schema order, and enforce strict reservation behavior. Run parity tests on both empty and nonempty inputs and with spills enabled and disabled.
3. **Performance gate.** Adopt the measured point-read fix after resource and concurrency checks. Track group and page reads, costs by phase, history size and skew before implementing an index, broader cache or parallel execution.
4. **Maintenance gate.** Consolidate dispatch, address the JPMS surface, make the compatibility matrix visible and repair the public docs. Keep performance baselines separate from CI correctness tests.

## 7. Verification and reproducibility

### Build results

I ran Maven 3.8.8 with JDK 25.0.4.1 on macOS ARM64, using isolated copies of the working source. The reference run used Python 3.12.1, PyArrow 24.0.0, DuckDB 1.5.5, PyIceberg 0.11.1, fastavro 1.12.2, deltalake 1.6.0 and PySpark 4.1.1. I compared the reference source tree with the workspace after the run. They matched.

| Check | Result |
|---|---|
| `mvn -o -B verify` | 12,876 tests reported. 12,858 passed, one failed, zero errors and 17 skipped. The build stopped in Surefire after 13 min 53 s. The release profile and publication were outside scope. |
| Failure | [SessionRecoveryTests.java, line 777](../src/test/java/com/libdbm/bigdata/sql/SessionRecoveryTests.java#L777) expected Ok while the recovery listing was blocked. The implementation returned TIMEOUT at about 208 ms for a 200 ms deadline. H2 explains the conflicting expectations. |
| Skips | 11 performance cases, four fuzz cases and two Avro interoperability cases. The new same-engine writer cases were included in seven passing SessionConcurrencyTests. |
| `mvn -o -B spotless:check` | Failed independently on import order in Commit and SQLEngine and line wrapping in SessionConcurrencyTests. No formatter was applied to the user's files. |
| Compiler output | 15 production and 16 test source warnings. Three production warnings concern non-exported types on ParquetScan. |
| Separate prototype | 258 Parquet tests passed, zero failures, errors or skips. Included random access, scans, reader, pruning, concurrency, Bloom, buffers, nested, tail and chunk-read tests. These results belong to the isolated optimization experiment. |

A restricted first run denied localhost binds for transport and Spark tests. A second environment skipped more interoperability checks and failed nine Arrow cases. With localhost available and the explicit Python environment above, all 27 cases in the affected Arrow IPC suite passed. These environment-dependent failures are excluded from the reference totals. I did not rerun the published engine comparison or check live advisory status.

### Reproducing the targeted observations

The four [standalone Java probes](probes/) use public library APIs. They print observations and are outside the Maven source roots. The transaction probe uses a simulated acknowledgment loss on MemoryStorage, and the allocation probe uses HotSpot's thread allocation counter. The probes do not require a live cloud account. To run them from the repository root with JDK 25 and the versions in this POM, use the following commands on macOS or Linux.

```sh
mvn -q compile
cp="target/classes:$HOME/.m2/repository/com/libdbm/libcompress/1.1.1/libcompress-1.1.1.jar"
cp="$cp:$HOME/.m2/repository/org/slf4j/slf4j-api/2.0.17/slf4j-api-2.0.17.jar"
for probe in DecisionProbe ReviewProbe SparseProbe HistoryProbe
do
    java -Xmx768m -cp "$cp" "review/probes/$probe.java"
done
```

The classpath above uses the default Maven local repository and no SLF4J provider. A no-provider warning is expected. Loss of zero or one reply left both rows and the output file present. Loss of two left only the original row and the output file present after recovery. Keep the first two as controls. Convert the observed regressions into assertions in the existing JUnit suites as part of each fix.
