# Oxigraph store benchmarks

Run commands from the workspace root with Rust 1.88 or newer and the `rocksdb` feature. The `store` and `incremental-store` targets cover BSBM as well as **different** WatDiv workloads:

| Bench target | Workload | Inputs |
| --- | --- | --- |
| `store` | Conventional, static WatDiv | One N-Triples dataset and the static stress SPARQL query set |
| `store` | BSBM Explore and Business Intelligence | Published datasets and query/update logs; ordinary and initial incremental evaluation |
| `incremental-store` | Stream WatDiv | Static N-Triples data, ordered stream events, and generated SPARQL queries |
| `incremental-store` | BSBM Explore and Business Intelligence | Paper-based Explore product updates; separate BI entity updates |

These targets are run separately, not in CI. To run incremental BSBM Explore at 1,000 products
using the fixed [BSBM inputs published by Oxigraph](https://zenodo.org/records/12663333),
set `BSBM_INCREMENTAL_PUBLISHED_INPUTS=1` and `BSBM_INCREMENTAL_SCALES=1000`.
The published base dataset omits products supplied by `exploreAndUpdate-1000.csv.bz2`.
Published-input mode combines the base dataset with all `INSERT DATA` records from
that log to construct a complete snapshot before generating the four update scenarios.
Both archives are downloaded automatically and cached in `lib/oxigraph/benches/data`
regardless of the benchmark process's working directory. Published-input mode defaults
to 1,000 products. Full paper-scale runs use the local generator inputs described below.

## Static WatDiv (`store.rs`)

The default is scale `100` (10M triples). If missing, the benchmark downloads the [official WatDiv dataset and stress workload](https://dsg.uwaterloo.ca/watdiv/) into `target/watdiv/`. 
Scale `1000` (100M triples) is also downloadable with `WATDIV_STORE_SCALE=1000`.
Smaller scales, including `1` and `10`, must be supplied locally because the official site does not publish pre-generated datasets or stress queries for them.
The stress suite uses `test.1`–`test.5`; each file has 100 SELECT queries. The benchmark reports batches of 10 queries separately, so results appear progressively and a slow portion is easier to identify.
Both ordinary SPARQL evaluation and initial evaluation with the incremental engine run on the same queries. The dataset is streamed into an in-memory store once per benchmark run, outside the timed query evaluations. The incremental benchmark reads directly from that store without making a second dataset copy. Loading the default 10M-triple dataset may require substantial RAM and startup time.
No stream events or named-graph union are involved, so the incremental-engine case measures initial result computation, not update maintenance.

```sh
cargo bench -p incroxigraph --features rocksdb --bench store -- WatDiv
```

For files elsewhere, set `WATDIV_STORE_DATA` to the static `.nt` file and `WATDIV_STORE_WORKLOAD_DIR` to the directory containing `watdiv-stress-<scale>/`. 
Set `WATDIV_STORE_SCALE` to the actual dataset scale. 
These are the **standard static WatDiv files**, not files from the Stream WatDiv ZIPs. 
The `WatDiv` name filter skips the BSBM benchmark groups before they download or initialize their data. With no `WatDiv` or `BSBM` filter, all groups run as usual.

## Stream WatDiv (`incremental-store.rs`)

The benchmark downloads and caches the [published Stream WatDiv workloads](https://zenodo.org/records/23016810) automatically. 
The default is scale `10` for both static and stream data (`static-10-stream-10-seed-42-q50-m6-c1`); set `WATDIV_INCREMENTAL_SCALE=1` for the smaller `static-1-stream-1-seed-42-q10-m6-c1` workload. 
No dataset paths or generator settings are needed.

```sh
cargo bench -p incroxigraph --features rocksdb --bench incremental-store -- WatDiv

WATDIV_INCREMENTAL_SCALE=1 \
cargo bench -p incroxigraph --features rocksdb --bench incremental-store -- WatDiv
```

The default initial stream fraction is `0.90`; override it with `WATDIV_INCREMENTAL_INITIAL_STREAM_FRACTIONS`. 
Initial and final stores are bulk-loaded; later insertions or deletions are applied in bounded transaction batches. The timed incremental case consumes result deltas after those updates, while the reevaluation case runs the query on the final store. Neither timing includes loading the store or applying the updates. 
The ZIP is cached under `target/watdiv-incremental/downloads/`, extracted to `target/watdiv-incremental/<workload>/`, and `results.tsv` is written there. 
Validation still constructs stores for each case and can be slow at scale 10. In `incremental-store`, a `WatDiv` filter now skips BSBM setup.

## BSBM

The `store` target benchmarks BSBM parsing, loading, queries, and query/update workloads on in-memory and on-disk 
stores. Business Intelligence query cases run at both scales 1000 and 5000. The complete sampled BI workload runs with 
ordinary evaluation; an incremental-support check also selects the same supported subset for an 
ordinary-versus-incremental initial-evaluation comparison. Setup reports the number of supported query instances, and 
no empty incremental benchmark is registered.

The `incremental-store` Explore workload follows section 5.2.2 of 
[Staquet et al., *Incremental View Maintenance for SPARQL Queries: Adapting the Counting Algorithm*](https://doi.org/10.1145/3796549). 
It uses the paper's four Explore query patterns: FILTER, OPTIONAL, MINUS (the explicit rewrite of query 3), and UNION. 
These query variants have no DISTINCT, ORDER BY, OFFSET or LIMIT; they are parsed directly without stripping operators. 
Query 2 projects the producer IRI as in the paper. UNION duplicates are preserved. The default product counts are 
**1,000, 10,000 and 15,000**, matching the paper. For each query, setup chooses parameters with a non-empty answer 
involving at most three products, then constructs four scenarios:

- Delete all triples involving all returned products.
- Restore those triples, starting with those products absent.
- Delete all triples involving one irrelevant product.
- Restore that irrelevant product, starting with it absent.

“Involving” includes both subject and object occurrences. For query 2, the relevant product is its fixed product 
parameter. Before timing, the benchmark checks the complete result multiset against ordinary reevaluation before and 
after each update, and verifies that irrelevant updates produce no result deltas. Both engines run without optimizer 
rewrites. Each scenario compares incremental evaluation with recomputation, with and without transaction/index update 
time. Loading, initial subscription setup, validation and store destruction are outside the timed work. Criterion uses 
10 samples; this is our timing harness, not a reproduction of the paper's Python/SQL timings or memory measurements. 
Prepare N-Triples datasets with the [BSBM generator](https://sourceforge.net/projects/bsbmtools/), using an absolute 
output directory. To generate just **1,000 products**, run this from the generator's directory, where `generate`,
`lib/` and its dictionaries reside:

```sh
BSBM_DATA_DIR=/absolute/path/to/incroxigraph/target/bsbm-incremental
size=1000
mkdir -p "$BSBM_DATA_DIR"
./generate -pc "$size" -s nt \
    -fn "$BSBM_DATA_DIR/dataset-$size" -dir "$BSBM_DATA_DIR/td-$size"
```

Then, from the workspace root, benchmark only that size:

```sh
BSBM_INCREMENTAL_SCALES=1000 \
cargo bench -p incroxigraph --features rocksdb --bench incremental-store -- "BSBM explore"
```

For another size, change both `size` and `BSBM_INCREMENTAL_SCALES` to the desired product count.
To optionally generate all three paper sizes, use this loop in the generator's directory with the same `BSBM_DATA_DIR`:

```sh
for size in 1000 10000 15000; do
    ./generate -pc "$size" -s nt \
        -fn "$BSBM_DATA_DIR/dataset-$size" -dir "$BSBM_DATA_DIR/td-$size"
done
```

The benchmark reads `target/bsbm-incremental/dataset-<size>.nt` by default. Override the directory with 
`BSBM_INCREMENTAL_DATA_DIR`, or select a smaller run with `BSBM_INCREMENTAL_SCALES=1000` 
(comma-separated values also work). Missing files produce an error with setup instructions; another dataset scale is 
never silently substituted.

The paper's [public implementation](https://anonymous.4open.science/r/counting_sparql-C856/README.md) includes 
modifier-free query files, but its checked-in setup adds synthetic features/types and its script runs a sequence of 
mixed updates. We follow the four scenarios described in the paper with locally generated standard BSBM data and 
parameters, rather than claiming byte-identical artifact inputs. The separate synthetic and path-shaped experiments 
in sections 5.2.1 and 5.2.3 are not part of this four-query workload.

The `store` target and the separate BI workload continue to cache the 
[published BSBM inputs](https://zenodo.org/records/12663333) after the first download. BI is an extension here: the 
paper does not benchmark Business Intelligence or aggregation.

```sh
cargo bench -p incroxigraph --features rocksdb --bench store -- BSBM
cargo bench -p incroxigraph --features rocksdb --bench incremental-store -- BSBM
```

To run Business Intelligence independently of Explore:

```sh
cargo bench -p incroxigraph --features rocksdb --bench store -- "BSBM business intelligence"
cargo bench -p incroxigraph --features rocksdb --bench incremental-store -- "BSBM business intelligence"
```

Both BI targets use the last 300 query instances from `businessIntelligence-1000.csv.bz2`, covering query families 1–8. 
The original BI queries are not rewritten to remove unsupported operators. On the current evaluator, query 6 is 
supported incrementally; the other families still require unsupported operators such as ORDER BY, projection 
expressions or EXISTS. They remain part of the ordinary BI benchmark, and incremental setup reports their exclusions.

The live BI cases use scale 5000. For each supported family, setup selects a query instance with a non-empty result 
and an entity deletion that changes its answer. It benchmarks relevant and irrelevant insertions and deletions. 
Validation compares complete result multisets, including aggregate values and datatypes, against reevaluation before 
and after each update; irrelevant updates must emit no deltas. Store loading, initial subscription setup and 
validation are outside the timed maintenance work.

In `incremental-store`, a `BSBM` filter skips WatDiv setup (and vice versa). An Explore filter skips BI setup, and a 
Business Intelligence filter skips Explore setup. The general helper for stripping unsupported modifiers still 
preserves ORDER BY; the paper's Explore query variants do not contain it.
al BI queries are not rewritten to remove unsupported operators. On the current evaluator, query 6 is 
supported incrementally; the other families still require unsupported operators such as ORDER BY, projection 
expressions or EXISTS. They remain part of the ordinary BI benchmark, and incremental setup reports their exclusions.

The live BI cases use scale 5000. For each supported family, setup selects a query instance with a non-empty result 
and an entity deletion that changes its answer. It benchmarks relevant and irrelevant insertions and deletions. 
Validation compares complete result multisets, including aggregate values and datatypes, against reevaluation before 
and after each update; irrelevant updates must emit no deltas. Store loading, initial subscription setup and 
validation are outside the timed maintenance work.

In `incremental-store`, a `BSBM` filter skips WatDiv setup (and vice versa). An Explore filter skips BI setup, and a 
Business Intelligence filter skips Explore setup. The general helper for stripping unsupported modifiers still 
preserves ORDER BY; the paper's Explore query variants do not contain it.
