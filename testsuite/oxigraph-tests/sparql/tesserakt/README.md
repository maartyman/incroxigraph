# Tesserakt SPARQL tests

These fixtures port the 143 uncommented query declarations and 19 datasets in
[Tesserakt's `Tests.kt` at release/0.5.0](https://github.com/TomWindels/tesserakt/blob/a9578870f615f99c9950d910275b04ecf6e6efde/sparql/validator/src/commonMain/kotlin/sparql/tests/Tests.kt).
The upstream MIT license is retained in [LICENSE](LICENSE). Each bundled query and
manifest entry links to its original declaration. Names combine the upstream dataset name
with the query's one-based position among that dataset's uncommented declarations.
Upstream commented-out tests are omitted. Repeating-path declarations are retained
even though upstream's `DefaultTestFiltering` skips them.

The directory contains 22 files: one Turtle bundle per dataset (19), the manifest,
this README, and the license. Each bundle contains readable `rdf:value` literals:

- `#data.nq`: quads from the original Kotlin builders, in the
  original store iteration order, including original blank-node labels and literal
  datatypes. Relative IRIs are resolved against `http://example.org/` as a shared,
  one-to-one mapping required by the RDF parser.
- Query (`.rq`) and expected-result (`.srj` or `.ttl`) resources.

For example, `small.ttl#small_03.rq` selects a query within the bundle; no files are
extracted at runtime. The fragment suffix retains the usual format selection.
FOAF interpolations in queries are expanded to their IRIs.

Static expected results were generated with Apache Jena 6.1.0, matching the pinned
Tesserakt JVM validator's dependency. All 143 queries were evaluated against their
bundled datasets, including the disabled cases, and checked with both optimized
and unoptimized ordinary Oxigraph evaluation. Jena's results agree for 140 cases;
`small_01`, `small_05`, and `small_08` use freshly generated Oxigraph results as
requested (details below).

Jena and the one-off oracle-generation tools were used only in a temporary setup.
They are not repository dependencies and are not needed to run the tests.

Ordered results use the RDF result-set vocabulary with `rs:index`, so the existing
harness checks ordering. Other results use SPARQL Results JSON. Duplicate rows,
unbound variables, and empty solution mappings are retained.

The parent SPARQL manifest includes `manifest.ttl`, which runs 97 ordinary query
cases. The following 46 entries are commented out in its `mf:entries` list, with
their definitions and bundled fixtures retained for reference (ranges inclusive):

- `EXISTS` / `NOT EXISTS` (28): `numbers_01`–`numbers_09`, `filtered_01`,
  `filtered_04`–`filtered_21`.
- Ordering/slicing (18): `counts_17`–`counts_23`, `timestamps_03`–`timestamps_08`,
  `numbers_12`–`numbers_16`.

Additional manifest types run 47 supported queries through the incremental
evaluator without optimizations, and eight of those with optimizations. This
explicit selection does not skip errors at runtime. It avoids `EXISTS`, sorting,
slicing and remaining property paths, which incremental evaluation rejects. With
`spareval/sep-0006`, the optimizer also introduces unsupported LATERAL plans for
many joins; the unoptimized variants still exercise these joins incrementally.

For every incremental variant, the harness checks both snapshots and accumulated
signed deltas as multisets against fresh ordinary results, including projected
variables and exact duplicate counts. Each workload creates fresh subscriptions.
The original [workload implementations](https://github.com/TomWindels/tesserakt/tree/a9578870f615f99c9950d910275b04ecf6e6efde/sparql/validator/src/commonMain/kotlin/sparql/types)
are covered as follows:

| Upstream workload | Ported workload |
| --- | --- |
| `IncrementalUpdateTest` | Start empty; insert each quad, then delete each quad in the same order, checking after every operation. |
| `IncrementalDeferredUpdateTest` | A separate fresh subscription replaying the same ordered insert/delete sequence and read points. |
| `IncrementalDeferredDeletionTest` | Subscribe to preloaded data, then delete one quad at a time, checking every intermediate state. |
| `DeferredClearTest` | Subscribe to preloaded data, call `Store::clear()`, and read only after it completes. |
| `RandomUpdateTest` | Start empty; generate `store.size * 200` additions/deletions using Rust's `StdRng` with seed 1; check after every operation. |

The workload code is implemented directly in Rust in
[`incremental_evaluator.rs`](../../../src/incremental_evaluator.rs). Random updates
use `StdRng::seed_from_u64(1)`. Insertions become less likely as the store fills,
and deletions become less likely as it empties. Additions select absent source
quads; deletions select present quads. Removing and reinserting a quad moves it to
the end of the current dataset's insertion order.

The 47 supported queries, plus eight optimized variants, exercise 156,000 generated
random updates. The fixed seed makes runs reproducible with the pinned Rust RNG
version; the concrete random sequences differ from Kotlin's.

Additional checks cover atomic batch insertion/deletion/reinsertion, multiple
commits accumulated before a read, and repeated reads without changes.

For workloads `small_01`, `small_05`, and `small_08` Oxigraph and Jena's answers differ:
| Query | Jena rows | Oxigraph rows |
| --- | --- | --- |
| `small_01` | 4 | 3 |
| `small_05` | 6 | 3 |
| `small_08` | 6 | 3 |

Run the included cases with the repository's full suite:

```sh
cargo test -p oxigraph-testsuite --features spareval/sep-0006
```
