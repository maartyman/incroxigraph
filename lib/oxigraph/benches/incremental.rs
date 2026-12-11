//! Small, self-contained benchmarks of incremental query evaluation.
//!
//! The data is generated in memory, so these benchmarks need no download and run quickly
//! under the CodSpeed CPU simulation. See `README.md` for the larger published workloads.

use codspeed_criterion_compat::{BatchSize, Criterion, criterion_group, criterion_main};
use incroxigraph::model::vocab::rdf;
use incroxigraph::model::{GraphName, Literal, NamedNode, Quad, Term};
use incroxigraph::sparql::{
    QueryResults, QueryResultsDelta, SparqlEvaluator, StoreIncrementalQueryDeltasState,
};
use incroxigraph::store::Store;
use std::hint::black_box;

/// Number of people in the base dataset.
const BASE_PEOPLE: usize = 1_000;
/// Number of people added or removed by one update transaction.
const UPDATE_PEOPLE: usize = 50;
const CITIES: usize = 20;

const PREFIX: &str = "PREFIX ex: <http://example.com/>\n";

/// One query per operator family supported by the incremental evaluator.
const QUERIES: &[(&str, &str)] = &[
    (
        "join",
        "SELECT ?a ?b ?name WHERE { ?a ex:knows ?b . ?b ex:name ?name }",
    ),
    (
        "filter",
        "SELECT ?p ?age WHERE { ?p ex:age ?age FILTER(?age >= 50) }",
    ),
    (
        "optional",
        "SELECT ?p ?name ?email WHERE { ?p ex:name ?name OPTIONAL { ?p ex:email ?email } }",
    ),
    (
        "minus",
        "SELECT ?p WHERE { ?p a ex:Person MINUS { ?p ex:email ?email } }",
    ),
    (
        "union",
        "SELECT ?p ?city WHERE { { ?p ex:livesIn ?city } UNION { ?p ex:worksIn ?city } }",
    ),
    (
        "group_by",
        "SELECT ?city (COUNT(?p) AS ?count) (AVG(?age) AS ?avg) (MAX(?age) AS ?max) WHERE { ?p ex:livesIn ?city ; ex:age ?age } GROUP BY ?city HAVING (COUNT(?p) > 1)",
    ),
    (
        "ask",
        // True only while the people of the update transaction (ids from BASE_PEOPLE) exist.
        "ASK { ?a ex:knows ?b . ?b ex:id ?id FILTER(?id >= 1000) }",
    ),
    (
        "construct",
        "CONSTRUCT { ?b ex:knownBy ?a } WHERE { ?a ex:knows ?b . ?a ex:livesIn ?city . ?b ex:livesIn ?city }",
    ),
];

fn ex(name: &str) -> NamedNode {
    NamedNode::new_unchecked(format!("http://example.com/{name}"))
}

fn person(i: usize) -> NamedNode {
    ex(&format!("person{i}"))
}

fn quad(s: NamedNode, p: NamedNode, o: impl Into<Term>) -> Quad {
    Quad::new(s, p, o, GraphName::DefaultGraph)
}

/// Deterministic triples describing person `i`, who knows people in `0..known_range`.
fn person_quads(i: usize, known_range: usize) -> Vec<Quad> {
    let p = person(i);
    let mut quads = vec![
        quad(p.clone(), rdf::TYPE, ex("Person")),
        quad(
            p.clone(),
            ex("id"),
            Literal::from(i64::try_from(i).unwrap()),
        ),
        quad(
            p.clone(),
            ex("name"),
            Literal::new_simple_literal(format!("Person {i}")),
        ),
        quad(
            p.clone(),
            ex("age"),
            Literal::from(i64::try_from(18 + (i * 7) % 60).unwrap()),
        ),
        quad(p.clone(), ex("livesIn"), ex(&format!("city{}", i % CITIES))),
        quad(p.clone(), ex("knows"), person((i * 31 + 1) % known_range)),
        quad(p.clone(), ex("knows"), person((i * 17 + 5) % known_range)),
    ];
    if i.is_multiple_of(3) {
        quads.push(quad(
            p.clone(),
            ex("email"),
            Literal::new_simple_literal(format!("person{i}@example.com")),
        ));
    }
    if i.is_multiple_of(4) {
        quads.push(quad(
            p,
            ex("worksIn"),
            ex(&format!("city{}", (i * 3) % CITIES)),
        ));
    }
    quads
}

fn base_quads() -> Vec<Quad> {
    (0..BASE_PEOPLE)
        .flat_map(|i| person_quads(i, BASE_PEOPLE))
        .collect()
}

/// New people linked to the base dataset in both directions, so every query sees changes.
fn update_quads() -> Vec<Quad> {
    let mut quads = Vec::new();
    for i in BASE_PEOPLE..BASE_PEOPLE + UPDATE_PEOPLE {
        quads.extend(person_quads(i, BASE_PEOPLE));
        quads.push(quad(person(i - BASE_PEOPLE), ex("knows"), person(i)));
    }
    quads
}

fn new_store(quads: &[Quad]) -> Store {
    let store = Store::new().unwrap();
    store.extend(quads.iter().cloned()).unwrap();
    store
}

fn subscribe(store: &Store, query: &str) -> StoreIncrementalQueryDeltasState {
    SparqlEvaluator::new()
        .parse_query(&format!("{PREFIX}{query}"))
        .unwrap()
        .on_store(store)
        .execute_incremental_deltas()
        .unwrap()
}

fn drain_deltas(deltas: QueryResultsDelta<'_>) -> usize {
    match deltas {
        QueryResultsDelta::Solutions(solutions) => solutions.map(Result::unwrap).count(),
        QueryResultsDelta::Boolean(values) => values.map(Result::unwrap).count(),
        QueryResultsDelta::Graph(triples) => triples.map(Result::unwrap).count(),
    }
}

fn drain_results(results: QueryResults<'_>) -> usize {
    match results {
        QueryResults::Solutions(solutions) => solutions.map(Result::unwrap).count(),
        QueryResults::Boolean(_) => 1,
        QueryResults::Graph(triples) => triples.map(Result::unwrap).count(),
    }
}

fn apply(store: &Store, insertions: &[Quad], deletions: &[Quad]) {
    let mut transaction = store.start_transaction().unwrap();
    for quad in deletions {
        transaction.remove(quad);
    }
    transaction.extend(insertions.iter().cloned());
    transaction.commit().unwrap();
}

fn incremental(c: &mut Criterion) {
    let base = base_quads();
    let update = update_quads();
    let full = [base.as_slice(), update.as_slice()].concat();
    let base_store = new_store(&base);
    let full_store = new_store(&full);

    let mut group = c.benchmark_group("incremental");
    for (name, query) in QUERIES {
        // Each update must change the answer, or its benchmarks would not measure maintenance.
        for (before, insertions, deletions) in [
            (&base, update.as_slice(), &[][..]),
            (&full, &[][..], update.as_slice()),
        ] {
            let store = new_store(before);
            let mut state = subscribe(&store, query);
            drain_deltas(state.deltas().unwrap());
            apply(&store, insertions, deletions);
            assert!(
                drain_deltas(state.deltas().unwrap()) > 0,
                "the update does not change the answer of the {name} query"
            );
        }

        // Builds the live query and computes its initial answer.
        group.bench_function(format!("{name}/initial"), |b| {
            b.iter(|| {
                let mut state = subscribe(&base_store, query);
                black_box(drain_deltas(state.deltas().unwrap()))
            })
        });

        // Commits a transaction and computes the resulting deltas of a live query.
        for (operation, before, insertions, deletions) in [
            ("insert", &base, update.as_slice(), &[][..]),
            ("delete", &full, &[][..], update.as_slice()),
        ] {
            group.bench_function(format!("{name}/{operation}"), |b| {
                b.iter_batched_ref(
                    || {
                        let store = new_store(before);
                        let mut state = subscribe(&store, query);
                        drain_deltas(state.deltas().unwrap());
                        (store, state)
                    },
                    |(store, state)| {
                        apply(store, insertions, deletions);
                        black_box(drain_deltas(state.deltas().unwrap()))
                    },
                    BatchSize::PerIteration,
                );
            });
        }

        // Baseline: the ordinary evaluator recomputes the answer after the insertion.
        group.bench_function(format!("{name}/reevaluate"), |b| {
            let prepared = SparqlEvaluator::new()
                .parse_query(&format!("{PREFIX}{query}"))
                .unwrap();
            b.iter(|| {
                black_box(drain_results(
                    prepared.clone().on_store(&full_store).execute().unwrap(),
                ))
            })
        });
    }
    group.finish();
}

criterion_group!(benches, incremental);
criterion_main!(benches);
