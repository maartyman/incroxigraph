#![cfg(test)]
#![expect(clippy::panic_in_result_fn)]

use incroxigraph::io::RdfFormat;
use incroxigraph::model::vocab::{rdf, xsd};
use incroxigraph::model::*;
use incroxigraph::sparql::{
    Delta, IncrementalQueryResults, QueryResults, QueryResultsDelta, SparqlEvaluator,
    StoreIncrementalQueryDeltasState, StoreIncrementalQueryResultsState,
};
use incroxigraph::store::Store;
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
use incroxigraph::store::StoreOptions;
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
use std::collections::BTreeSet;
use std::error::Error;
#[cfg(all(target_os = "linux", feature = "rocksdb"))]
use std::fs::remove_dir_all;
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
use std::fs::{File, create_dir_all, read_dir, remove_dir};
#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb"
))]
use std::fs::{read, write};
use std::future::Future;
#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb"
))]
use std::io;
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
use std::io::Write;
use std::iter::empty;
#[cfg(all(target_os = "linux", feature = "rocksdb"))]
use std::iter::once;
#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb"
))]
use std::path::PathBuf;
use std::task::{Context, Poll, Waker};
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
use tempfile::TempDir;

#[expect(clippy::non_ascii_literal)]
const DATA: &str = r#"
@prefix schema: <http://schema.org/> .
@prefix wd: <http://www.wikidata.org/entity/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

wd:Q90 a schema:City ;
    schema:name "Paris"@fr , "la ville lumière"@fr ;
    schema:country wd:Q142 ;
    schema:population 2000000 ;
    schema:startDate "-300"^^xsd:gYear ;
    schema:url "https://www.paris.fr/"^^xsd:anyURI ;
    schema:postalCode "75001" .
"#;

#[test]
fn incremental_query_deltas_support_all_result_kinds() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;

    let mut select: StoreIncrementalQueryDeltasState = SparqlEvaluator::new()
        .parse_query("SELECT * WHERE { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let QueryResultsDelta::Solutions(values) = select.deltas()? else {
        unreachable!("expected solution deltas")
    };
    assert_eq!(values.count(), 0);

    let mut ask = SparqlEvaluator::new()
        .parse_query("ASK { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let QueryResultsDelta::Boolean(values) = ask.deltas()? else {
        unreachable!("expected boolean deltas")
    };
    assert_eq!(values.collect::<Result<Vec<_>, _>>()?, [false]);

    let quad = Quad::new(
        NamedNode::new_unchecked("urn:s"),
        NamedNode::new_unchecked("urn:p"),
        NamedNode::new_unchecked("urn:o"),
        GraphName::DefaultGraph,
    );
    store.insert(quad.clone())?;

    let QueryResultsDelta::Boolean(values) = ask.deltas()? else {
        unreachable!("expected boolean deltas")
    };
    assert_eq!(values.collect::<Result<Vec<_>, _>>()?, [true]);

    let mut construct = SparqlEvaluator::new()
        .parse_query("CONSTRUCT { _:b <urn:q> ?o } WHERE { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let QueryResultsDelta::Graph(values) = construct.deltas()? else {
        unreachable!("expected graph deltas")
    };
    let initial = values.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(initial.len(), 1);
    let Delta::Addition(initial) = &initial[0] else {
        unreachable!("expected a triple addition")
    };
    assert!(initial.subject.is_blank_node());

    store.remove(&quad)?;
    let QueryResultsDelta::Graph(values) = construct.deltas()? else {
        unreachable!("expected graph deltas")
    };
    let removed = values.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(removed.len(), 1);
    let Delta::Deletion(removed) = &removed[0] else {
        unreachable!("expected a triple deletion")
    };
    assert_eq!(removed, initial);
    Ok(())
}

fn solution_deltas(
    state: &mut StoreIncrementalQueryDeltasState,
    variable: &str,
) -> Result<Vec<(bool, Option<Term>)>, Box<dyn Error>> {
    let QueryResultsDelta::Solutions(deltas) = state.deltas()? else {
        unreachable!("expected solution deltas")
    };
    Ok(deltas
        .map(|delta| {
            let delta = delta?;
            Ok((
                matches!(delta, Delta::Addition(_)),
                delta.value().get(variable).cloned(),
            ))
        })
        .collect::<Result<_, incroxigraph::sparql::QueryEvaluationError>>()?)
}

fn incremental_test_quad(predicate: &'static str, object: impl Into<Term>) -> Quad {
    Quad::new(
        NamedNode::new_unchecked("urn:s"),
        NamedNode::new_unchecked(predicate),
        object,
        GraphName::DefaultGraph,
    )
}

#[test]
fn incremental_group_emits_only_changed_counts() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let alice = incremental_test_quad("urn:team", Literal::from("red"));
    let bob = Quad {
        subject: NamedNode::new("urn:bob")?.into(),
        ..alice.clone()
    };
    store.insert(alice.clone())?;
    let mut state = SparqlEvaluator::new()
        .parse_query("SELECT ?team (COUNT(*) AS ?n) WHERE { ?s <urn:team> ?team } GROUP BY ?team")?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let one = Some(Literal::from(1).into());
    let two = Some(Literal::from(2).into());
    assert_eq!(solution_deltas(&mut state, "n")?, [(true, one.clone())]);

    let mut transaction = store.start_transaction()?;
    transaction.remove(&alice);
    transaction.insert(bob.clone());
    transaction.commit()?;
    assert!(solution_deltas(&mut state, "n")?.is_empty());

    store.insert(alice.clone())?;
    assert_eq!(
        solution_deltas(&mut state, "n")?,
        [(false, one), (true, two.clone())]
    );

    let mut transaction = store.start_transaction()?;
    transaction.remove(&alice);
    transaction.remove(&bob);
    transaction.commit()?;
    assert_eq!(solution_deltas(&mut state, "n")?, [(false, two)]);
    Ok(())
}

#[test]
fn incremental_count_expressions_track_duplicate_values() -> Result<(), Box<dyn Error>> {
    for (aggregate, counts_duplicates) in [
        ("COUNT(?value)", true),
        ("COUNT(DISTINCT ?value)", false),
        ("COUNT(DISTINCT STR(?value))", false),
        ("COUNT(DISTINCT *)", false),
    ] {
        let store = Store::new()?;
        let first = incremental_test_quad("urn:p", Literal::from(3));
        let second = incremental_test_quad("urn:q", Literal::from(3));
        let mut state = SparqlEvaluator::new()
            .parse_query(&format!(
                "SELECT ({aggregate} AS ?n) WHERE {{
                    {{ <urn:s> <urn:p> ?value }} UNION {{ <urn:s> <urn:q> ?value }}
                }}"
            ))?
            .on_store(&store)
            .execute_incremental_deltas()?;
        let zero = Some(Literal::from(0).into());
        let one = Some(Literal::from(1).into());
        let two = Some(Literal::from(2).into());
        assert_eq!(solution_deltas(&mut state, "n")?, [(true, zero.clone())]);

        store.insert(first.clone())?;
        assert_eq!(
            solution_deltas(&mut state, "n")?,
            [(false, zero.clone()), (true, one.clone())]
        );
        store.insert(second.clone())?;
        let additions = solution_deltas(&mut state, "n")?;
        store.remove(&first)?;
        let deletions = solution_deltas(&mut state, "n")?;
        if counts_duplicates {
            assert_eq!(additions, [(false, one.clone()), (true, two.clone())]);
            assert_eq!(deletions, [(false, two), (true, one.clone())]);
        } else {
            assert!(additions.is_empty());
            assert!(deletions.is_empty());
        }
        store.remove(&second)?;
        assert_eq!(
            solution_deltas(&mut state, "n")?,
            [(false, one), (true, zero)]
        );
    }
    Ok(())
}

#[test]
fn incremental_count_flushes_finite_input_and_skips_errors() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut state = SparqlEvaluator::new()
        .parse_query(
            "SELECT (COUNT(*) AS ?rows) (COUNT(STR(?value)) AS ?bound)
             WHERE { VALUES ?value { 3 UNDEF } }",
        )?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let QueryResultsDelta::Solutions(deltas) = state.deltas()? else {
        unreachable!("expected solution deltas");
    };
    let deltas = deltas.collect::<Result<Vec<_>, _>>()?;
    let [Delta::Addition(solution)] = deltas.as_slice() else {
        return Err("expected one added aggregate result".into());
    };
    assert_eq!(solution.get("rows"), Some(&Literal::from(2).into()));
    assert_eq!(solution.get("bound"), Some(&Literal::from(1).into()));
    assert!(solution_deltas(&mut state, "rows")?.is_empty());
    Ok(())
}

#[test]
fn incremental_having_tracks_count_thresholds() -> Result<(), Box<dyn Error>> {
    for optimized in [false, true] {
        let store = Store::new()?;
        let members = (0..4)
            .map(|index| {
                Quad::new(
                    NamedNode::new_unchecked(format!("urn:member{index}")),
                    NamedNode::new_unchecked("urn:team"),
                    Literal::from("red"),
                    GraphName::DefaultGraph,
                )
            })
            .collect::<Vec<_>>();
        store.insert(members[0].clone())?;
        let evaluator = if optimized {
            SparqlEvaluator::new()
        } else {
            SparqlEvaluator::new().without_optimizations()
        };
        let mut state = evaluator
            .parse_query(
                "SELECT ?team (COUNT(*) AS ?n) WHERE { ?s <urn:team> ?team }
                 GROUP BY ?team HAVING (COUNT(*) >= 2) (COUNT(*) <= 3)",
            )?
            .on_store(&store)
            .execute_incremental_deltas()?;
        let two = Some(Literal::from(2).into());
        let three = Some(Literal::from(3).into());
        assert!(solution_deltas(&mut state, "n")?.is_empty());

        // A commit that crosses the accepted range must not expose intermediate counts.
        let mut transaction = store.start_transaction()?;
        for member in &members[1..] {
            transaction.insert(member.clone());
        }
        transaction.commit()?;
        assert!(solution_deltas(&mut state, "n")?.is_empty());
        let mut transaction = store.start_transaction()?;
        for member in &members[1..] {
            transaction.remove(member);
        }
        transaction.commit()?;
        assert!(solution_deltas(&mut state, "n")?.is_empty());

        store.insert(members[1].clone())?;
        assert_eq!(solution_deltas(&mut state, "n")?, [(true, two.clone())]);
        store.insert(members[2].clone())?;
        assert_eq!(
            solution_deltas(&mut state, "n")?,
            [(false, two.clone()), (true, three.clone())]
        );
        store.insert(members[3].clone())?;
        assert_eq!(solution_deltas(&mut state, "n")?, [(false, three.clone())]);
        store.remove(&members[3])?;
        assert_eq!(solution_deltas(&mut state, "n")?, [(true, three.clone())]);
        store.remove(&members[2])?;
        assert_eq!(
            solution_deltas(&mut state, "n")?,
            [(false, three), (true, two.clone())]
        );
        store.remove(&members[1])?;
        assert_eq!(solution_deltas(&mut state, "n")?, [(false, two)]);
        store.remove(&members[0])?;
        assert!(solution_deltas(&mut state, "n")?.is_empty());
    }
    Ok(())
}

#[test]
fn incremental_having_tracks_unprojected_aggregates_and_errors() -> Result<(), Box<dyn Error>> {
    for optimized in [false, true] {
        let store = Store::new()?;
        let first = incremental_test_quad("urn:value", Literal::from(4));
        let second = incremental_test_quad("urn:value", Literal::from(8));
        let third = incremental_test_quad("urn:value", Literal::from(2));
        let invalid = incremental_test_quad("urn:value", Literal::from("invalid"));
        store.insert(incremental_test_quad("urn:team", Literal::from("red")))?;
        store.insert(first.clone())?;
        let evaluator = if optimized {
            SparqlEvaluator::new()
        } else {
            SparqlEvaluator::new().without_optimizations()
        };
        let mut state = evaluator
            .parse_query(
                "SELECT ?team WHERE { ?s <urn:team> ?team; <urn:value> ?value }
                 GROUP BY ?team HAVING (SUM(?value) > 10 && AVG(?value) >= 6)",
            )?
            .on_store(&store)
            .execute_incremental_deltas()?;
        let red = Some(Literal::from("red").into());
        assert!(solution_deltas(&mut state, "team")?.is_empty());
        store.insert(second.clone())?;
        assert_eq!(solution_deltas(&mut state, "team")?, [(true, red.clone())]);
        store.insert(third.clone())?;
        assert_eq!(solution_deltas(&mut state, "team")?, [(false, red.clone())]);
        store.remove(&third)?;
        assert_eq!(solution_deltas(&mut state, "team")?, [(true, red.clone())]);
        store.insert(invalid.clone())?;
        assert_eq!(solution_deltas(&mut state, "team")?, [(false, red.clone())]);
        store.remove(&invalid)?;
        assert_eq!(solution_deltas(&mut state, "team")?, [(true, red.clone())]);
        store.remove(&second)?;
        assert_eq!(solution_deltas(&mut state, "team")?, [(false, red)]);
        store.remove(&first)?;
        assert!(solution_deltas(&mut state, "team")?.is_empty());
    }
    Ok(())
}

#[test]
fn incremental_having_tracks_empty_global_group() -> Result<(), Box<dyn Error>> {
    for optimized in [false, true] {
        let store = Store::new()?;
        let evaluator = if optimized {
            SparqlEvaluator::new()
        } else {
            SparqlEvaluator::new().without_optimizations()
        };
        let mut state = evaluator
            .parse_query(
                "SELECT (COUNT(*) AS ?n) WHERE { ?s <urn:team> ?team } HAVING (COUNT(*) = 0)",
            )?
            .on_store(&store)
            .execute_incremental_deltas()?;
        let zero = Some(Literal::from(0).into());
        let member = incremental_test_quad("urn:team", Literal::from("red"));
        assert_eq!(solution_deltas(&mut state, "n")?, [(true, zero.clone())]);
        store.insert(member.clone())?;
        assert_eq!(solution_deltas(&mut state, "n")?, [(false, zero.clone())]);
        store.remove(&member)?;
        assert_eq!(solution_deltas(&mut state, "n")?, [(true, zero)]);
    }
    Ok(())
}

fn assert_numeric_aggregate_snapshot(
    store: &Store,
    state: &mut StoreIncrementalQueryResultsState,
    query: &str,
) -> Result<(), Box<dyn Error>> {
    assert_aggregate_snapshot(
        store,
        state,
        query,
        &["team", "sum", "avg", "sum_distinct", "avg_distinct"],
    )
}

fn assert_aggregate_snapshot(
    store: &Store,
    state: &mut StoreIncrementalQueryResultsState,
    query: &str,
    variables: &[&str],
) -> Result<(), Box<dyn Error>> {
    let IncrementalQueryResults::Solutions(rows) = state.results()? else {
        unreachable!("expected SELECT results");
    };
    let mut actual = rows
        .map(|row| {
            variables
                .iter()
                .map(|variable| row.get(*variable).cloned())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let QueryResults::Solutions(rows) = SparqlEvaluator::new()
        .parse_query(query)?
        .on_store(store)
        .execute()?
    else {
        unreachable!("expected SELECT results");
    };
    let mut expected = rows
        .map(|row| {
            let row = row?;
            Ok(variables
                .iter()
                .map(|variable| row.get(*variable).cloned())
                .collect::<Vec<_>>())
        })
        .collect::<Result<Vec<_>, incroxigraph::sparql::QueryEvaluationError>>()?;
    actual.sort_by_cached_key(|row| format!("{row:?}"));
    expected.sort_by_cached_key(|row| format!("{row:?}"));
    assert_eq!(actual, expected, "incremental aggregate mismatch: {query}");
    Ok(())
}

const NUMERIC_AGGREGATE_PROJECTION: &str = "(SUM(?value) AS ?sum) (AVG(?value) AS ?avg)
    (SUM(DISTINCT ?value) AS ?sum_distinct) (AVG(DISTINCT ?value) AS ?avg_distinct)";

#[test]
fn incremental_sum_avg_finite_inputs() -> Result<(), Box<dyn Error>> {
    for values in [
        "",
        "1 2 2",
        "1 2.5",
        "1 2.5 3.0e0",
        "1 \"2\"^^<http://www.w3.org/2001/XMLSchema#float>",
        "9007199254740993 1",
        "0.1 0.2",
        "9999999999999999.1 -9999999999999999.0",
        "1 \"2\"",
        "1 true",
        "1 <urn:not-a-number>",
        "\"not-a-number\"",
    ] {
        let store = Store::new()?;
        let query = format!(
            "SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ VALUES ?value {{ {values} }} }}"
        );
        let mut state = SparqlEvaluator::new()
            .parse_query(&query)?
            .on_store(&store)
            .execute_incremental_results()?;
        assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_recover_after_last_non_numeric_deletion() -> Result<(), Box<dyn Error>> {
    for invalid in [
        Term::from(Literal::from("not-a-number")),
        Term::from(Literal::from(true)),
        Term::from(NamedNode::new("urn:not-a-number")?),
    ] {
        let store = Store::new()?;
        store.insert(incremental_test_quad("urn:number", Literal::from(2)))?;
        let query = format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s ?p ?value }}");
        let mut state = SparqlEvaluator::new()
            .parse_query(&query)?
            .on_store(&store)
            .execute_incremental_results()?;
        assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        let first = incremental_test_quad("urn:invalid-first", invalid.clone());
        let duplicate = incremental_test_quad("urn:invalid-duplicate", invalid);
        for value in [&first, &duplicate] {
            store.insert(value.clone())?;
            assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        }
        // The aggregate remains unbound until the last copy of the invalid value is removed.
        for value in [&first, &duplicate] {
            store.remove(value)?;
            assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        }
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_use_native_floating_arithmetic() -> Result<(), Box<dyn Error>> {
    for datatype in [xsd::FLOAT, xsd::DOUBLE] {
        let store = Store::new()?;
        let values = format!("\"0.1\"^^{datatype} ").repeat(10);
        let query = format!(
            "SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ VALUES ?value {{ {values} }} }}"
        );
        let mut state = SparqlEvaluator::new()
            .parse_query(&query)?
            .on_store(&store)
            .execute_incremental_results()?;
        assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_track_additions_deletions_and_duplicates() -> Result<(), Box<dyn Error>> {
    for datatype in [xsd::INTEGER, xsd::DECIMAL, xsd::FLOAT, xsd::DOUBLE] {
        for grouped in [false, true] {
            let store = Store::new()?;
            let values = [2, 4, 2]
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    Quad::new(
                        NamedNode::new_unchecked(format!("urn:person:{index}")),
                        NamedNode::new_unchecked("urn:value"),
                        Literal::new_typed_unchecked(value.to_string(), datatype.clone()),
                        GraphName::DefaultGraph,
                    )
                })
                .collect::<Vec<_>>();
            for (index, value) in values.iter().enumerate() {
                store.insert(Quad {
                    predicate: NamedNode::new("urn:team")?,
                    object: Literal::from(if index % 2 == 0 { "red" } else { "blue" }).into(),
                    ..value.clone()
                })?;
            }
            let query = if grouped {
                format!(
                    "SELECT ?team {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s <urn:value> ?value; <urn:team> ?team }} GROUP BY ?team"
                )
            } else {
                format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s <urn:value> ?value }}")
            };
            let mut state = SparqlEvaluator::new()
                .parse_query(&query)?
                .on_store(&store)
                .execute_incremental_results()?;
            assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
            for value in &values {
                store.insert(value.clone())?;
                assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
            }
            // One of the duplicate values remains after the first deletion.
            for value in &values {
                store.remove(value)?;
                assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
            }
        }
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_promote_and_demote_result_types() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let query = format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s ?p ?value }}");
    let mut state = SparqlEvaluator::new()
        .parse_query(&query)?
        .on_store(&store)
        .execute_incremental_results()?;
    let values = [
        incremental_test_quad("urn:integer", Literal::from(2)),
        incremental_test_quad(
            "urn:decimal",
            Literal::new_typed_unchecked("2", xsd::DECIMAL),
        ),
        incremental_test_quad("urn:float", Literal::new_typed_unchecked("2", xsd::FLOAT)),
        incremental_test_quad("urn:double", Literal::new_typed_unchecked("2", xsd::DOUBLE)),
        incremental_test_quad(
            "urn:double-duplicate",
            Literal::new_typed_unchecked("2", xsd::DOUBLE),
        ),
    ];
    assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
    for value in &values {
        store.insert(value.clone())?;
        assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
    }
    for value in values.iter().rev() {
        store.remove(value)?;
        assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_preserve_exact_totals_after_float_deletion() -> Result<(), Box<dyn Error>> {
    for (datatype, numbers) in [
        (xsd::INTEGER, ["9007199254740993", "1", "1"]),
        (xsd::DECIMAL, ["9007199254740993.1", "0.2", "0.2"]),
    ] {
        let store = Store::new()?;
        let values = numbers
            .into_iter()
            .enumerate()
            .map(|(index, number)| {
                incremental_test_quad(
                    ["urn:first", "urn:second", "urn:duplicate"][index],
                    Literal::new_typed_unchecked(number, datatype.clone()),
                )
            })
            .collect::<Vec<_>>();
        let query = format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s ?p ?value }}");
        let mut state = SparqlEvaluator::new()
            .parse_query(&query)?
            .on_store(&store)
            .execute_incremental_results()?;
        for value in &values {
            store.insert(value.clone())?;
            assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        }
        let large = incremental_test_quad("urn:temporary-float", Literal::from(1e30));
        store.insert(large.clone())?;
        let IncrementalQueryResults::Solutions(rows) = state.results()? else {
            unreachable!("expected SELECT results");
        };
        assert_eq!(rows.count(), 1);
        store.remove(&large)?;
        assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        for value in &values {
            store.remove(value)?;
            assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        }
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_preserve_duplicates_after_large_float_deletions()
-> Result<(), Box<dyn Error>> {
    for (datatype, large) in [(xsd::FLOAT, "1e20"), (xsd::DOUBLE, "1e16")] {
        for optimized in [false, true] {
            let store = Store::new()?;
            let query = format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s ?p ?value }}");
            let evaluator = if optimized {
                SparqlEvaluator::new()
            } else {
                SparqlEvaluator::new().without_optimizations()
            };
            let mut state = evaluator
                .parse_query(&query)?
                .on_store(&store)
                .execute_incremental_results()?;
            let values = [
                large.to_owned(),
                "1".into(),
                format!("-{large}"),
                "1".into(),
            ]
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                incremental_test_quad(
                    ["urn:large", "urn:small", "urn:negative", "urn:duplicate"][index],
                    Literal::new_typed_unchecked(value, datatype.clone()),
                )
            })
            .collect::<Vec<_>>();
            for value in &values {
                store.insert(value.clone())?;
            }
            let IncrementalQueryResults::Solutions(rows) = state.results()? else {
                unreachable!("expected SELECT results");
            };
            assert_eq!(rows.count(), 1);
            // Rounded intermediate results must not discard the two stored copies of 1.
            store.remove(&values[0])?;
            store.remove(&values[2])?;
            assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
            for index in [1, 3] {
                store.remove(&values[index])?;
                assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
            }
        }
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_do_not_drift_after_repeated_float_updates() -> Result<(), Box<dyn Error>> {
    for datatype in [xsd::FLOAT, xsd::DOUBLE] {
        let store = Store::new()?;
        let query = format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s ?p ?value }}");
        store.insert(incremental_test_quad(
            "urn:small",
            Literal::new_typed_unchecked("0.1", datatype.clone()),
        ))?;
        let mut state = SparqlEvaluator::new()
            .parse_query(&query)?
            .on_store(&store)
            .execute_incremental_results()?;
        assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        for large in ["1e16", "1e20", "-1e20", "-1e16"] {
            let value = incremental_test_quad(
                "urn:large",
                Literal::new_typed_unchecked(large, datatype.clone()),
            );
            store.insert(value.clone())?;
            let IncrementalQueryResults::Solutions(rows) = state.results()? else {
                unreachable!("expected SELECT results");
            };
            assert_eq!(rows.count(), 1);
            store.remove(&value)?;
            assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
        }
    }
    Ok(())
}

#[test]
fn incremental_sum_avg_restore_integer_bits_after_double_deletion() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let query = format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s ?p ?value }}");
    store.insert(incremental_test_quad(
        "urn:integer",
        Literal::from((1_i64 << 53) + 1),
    ))?;
    let floating = incremental_test_quad("urn:double", Literal::from(-9_007_199_254_740_992.0));
    store.insert(floating.clone())?;
    let mut state = SparqlEvaluator::new()
        .parse_query(&query)?
        .on_store(&store)
        .execute_incremental_results()?;
    let IncrementalQueryResults::Solutions(rows) = state.results()? else {
        unreachable!("expected SELECT results");
    };
    assert_eq!(rows.count(), 1);
    store.remove(&floating)?;
    assert_numeric_aggregate_snapshot(&store, &mut state, &query)?;
    Ok(())
}

#[test]
fn incremental_sum_avg_batch_replacements_avoid_transient_results() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let values = [1, 2, 3]
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            incremental_test_quad(
                ["urn:first", "urn:second", "urn:third"][index],
                Literal::from(value),
            )
        })
        .collect::<Vec<_>>();
    for value in &values {
        store.insert(value.clone())?;
    }
    let query = format!("SELECT {NUMERIC_AGGREGATE_PROJECTION} WHERE {{ ?s ?p ?value }}");
    let mut state = SparqlEvaluator::new()
        .parse_query(&query)?
        .on_store(&store)
        .execute_incremental_deltas()?;
    assert_eq!(
        solution_deltas(&mut state, "sum")?,
        [(true, Some(Literal::from(6).into()))]
    );
    let mut transaction = store.start_transaction()?;
    transaction.remove(&values[0]);
    transaction.remove(&values[2]);
    transaction.insert(Quad {
        object: Literal::from(0).into(),
        ..values[0].clone()
    });
    transaction.insert(Quad {
        object: Literal::from(4).into(),
        ..values[2].clone()
    });
    transaction.commit()?;
    // Both sums remain 6 and both averages remain 2.
    assert!(solution_deltas(&mut state, "sum")?.is_empty());
    Ok(())
}

const MIN_MAX_PROJECTION: &str = "(MIN(?value) AS ?min) (MAX(?value) AS ?max)
    (MIN(DISTINCT ?value) AS ?min_distinct) (MAX(DISTINCT ?value) AS ?max_distinct)";
const MIN_MAX_VARIABLES: &[&str] = &["team", "min", "max", "min_distinct", "max_distinct"];

#[test]
fn incremental_min_max_finite_inputs() -> Result<(), Box<dyn Error>> {
    for values in [
        "",
        "5 1 9 1 9 4",
        "1 2.5 3.0e0",
        "\"pear\" \"apple\" \"orange\"",
        "<urn:b> <urn:a>",
    ] {
        let store = Store::new()?;
        let query = format!("SELECT {MIN_MAX_PROJECTION} WHERE {{ VALUES ?value {{ {values} }} }}");
        let mut state = SparqlEvaluator::new()
            .parse_query(&query)?
            .on_store(&store)
            .execute_incremental_results()?;
        assert_aggregate_snapshot(&store, &mut state, &query, MIN_MAX_VARIABLES)?;
    }
    Ok(())
}

#[test]
fn incremental_min_max_track_additions_deletions_and_duplicates() -> Result<(), Box<dyn Error>> {
    for grouped in [false, true] {
        for optimized in [false, true] {
            let store = Store::new()?;
            let values = [5, 1, 9, 1, 9, 4]
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    Quad::new(
                        NamedNode::new_unchecked(format!("urn:person:{index}")),
                        NamedNode::new_unchecked("urn:value"),
                        Literal::from(value),
                        GraphName::DefaultGraph,
                    )
                })
                .collect::<Vec<_>>();
            for (index, value) in values.iter().enumerate() {
                store.insert(Quad {
                    predicate: NamedNode::new("urn:team")?,
                    object: Literal::from(if index % 2 == 0 { "red" } else { "blue" }).into(),
                    ..value.clone()
                })?;
            }
            let query = if grouped {
                format!(
                    "SELECT ?team {MIN_MAX_PROJECTION} WHERE {{ ?s <urn:value> ?value; <urn:team> ?team }} GROUP BY ?team"
                )
            } else {
                format!("SELECT {MIN_MAX_PROJECTION} WHERE {{ ?s <urn:value> ?value }}")
            };
            let evaluator = if optimized {
                SparqlEvaluator::new()
            } else {
                SparqlEvaluator::new().without_optimizations()
            };
            let mut state = evaluator
                .parse_query(&query)?
                .on_store(&store)
                .execute_incremental_results()?;
            assert_aggregate_snapshot(&store, &mut state, &query, MIN_MAX_VARIABLES)?;
            for value in &values {
                store.insert(value.clone())?;
                assert_aggregate_snapshot(&store, &mut state, &query, MIN_MAX_VARIABLES)?;
            }
            // Duplicate extrema remain valid until their last occurrence disappears.
            for value in &values {
                store.remove(value)?;
                assert_aggregate_snapshot(&store, &mut state, &query, MIN_MAX_VARIABLES)?;
            }
        }
    }
    Ok(())
}

#[test]
fn incremental_min_max_keep_cached_extrema_until_flush() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let low = incremental_test_quad("urn:low", Literal::from(1));
    let middle = incremental_test_quad("urn:middle", Literal::from(5));
    let high = incremental_test_quad("urn:high", Literal::from(9));
    for value in [&low, &middle, &high] {
        store.insert(value.clone())?;
    }
    let query = format!("SELECT {MIN_MAX_PROJECTION} WHERE {{ ?s ?p ?value }}");
    let mut state = SparqlEvaluator::new()
        .parse_query(&query)?
        .on_store(&store)
        .execute_incremental_deltas()?;
    assert_eq!(
        solution_deltas(&mut state, "max")?,
        [(true, Some(Literal::from(9).into()))]
    );

    let mut transaction = store.start_transaction()?;
    transaction.remove(&middle);
    transaction.insert(Quad {
        object: Literal::from(6).into(),
        ..middle
    });
    transaction.commit()?;
    assert!(solution_deltas(&mut state, "max")?.is_empty());

    // Separate commits are drained together: the old extrema still exist at flush.
    store.remove(&low)?;
    store.remove(&high)?;
    store.insert(low.clone())?;
    store.insert(high.clone())?;
    assert!(solution_deltas(&mut state, "min")?.is_empty());

    // A cached extreme may be absent while a less extreme value is inserted.
    store.remove(&high)?;
    let replacement = incremental_test_quad("urn:replacement", Literal::from(7));
    store.insert(replacement)?;
    assert_eq!(
        solution_deltas(&mut state, "max")?,
        [
            (false, Some(Literal::from(9).into())),
            (true, Some(Literal::from(7).into()))
        ]
    );
    store.remove(&low)?;
    store.insert(Quad {
        object: Literal::from(4).into(),
        ..low
    })?;
    assert_eq!(
        solution_deltas(&mut state, "min")?,
        [
            (false, Some(Literal::from(1).into())),
            (true, Some(Literal::from(4).into()))
        ]
    );
    Ok(())
}

#[test]
fn incremental_sample_selects_a_bound_value_per_group() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut state = SparqlEvaluator::new()
        .parse_query(
            "SELECT ?team (SAMPLE(?value) AS ?sample) (SAMPLE(DISTINCT ?value) AS ?distinct_sample)
             WHERE { VALUES (?team ?value) {
                 (1 UNDEF) (1 <urn:a>) (1 \"a\"@en) (2 4) (2 4) (3 UNDEF)
             } } GROUP BY ?team",
        )?
        .on_store(&store)
        .execute_incremental_results()?;
    let IncrementalQueryResults::Solutions(rows) = state.results()? else {
        unreachable!("expected SELECT results");
    };
    let rows = rows.collect::<Vec<_>>();
    assert_eq!(rows.len(), 3);
    for row in rows {
        for variable in ["sample", "distinct_sample"] {
            if row.get("team") == Some(&Literal::from(1).into()) {
                assert!(
                    [
                        Term::from(NamedNode::new("urn:a")?),
                        Term::from(Literal::new_language_tagged("a", "en")?),
                    ]
                    .iter()
                    .any(|value| row.get(variable) == Some(value))
                );
            } else if row.get("team") == Some(&Literal::from(2).into()) {
                assert_eq!(row.get(variable), Some(&Literal::from(4).into()));
            } else {
                assert_eq!(row.get("team"), Some(&Literal::from(3).into()));
                assert_eq!(row.get(variable), None);
            }
        }
    }
    Ok(())
}

#[test]
fn incremental_sample_keeps_a_live_value_until_its_last_deletion() -> Result<(), Box<dyn Error>> {
    for distinct in ["", "DISTINCT "] {
        for optimized in [false, true] {
            let store = Store::new()?;
            let evaluator = if optimized {
                SparqlEvaluator::new()
            } else {
                SparqlEvaluator::new().without_optimizations()
            };
            let mut state = evaluator
                .parse_query(&format!(
                    "SELECT (SAMPLE({distinct}?value) AS ?sample) WHERE {{ ?s ?p ?value }}"
                ))?
                .on_store(&store)
                .execute_incremental_deltas()?;
            assert_eq!(solution_deltas(&mut state, "sample")?, [(true, None)]);
            let values = [1, 1, 2, 3]
                .into_iter()
                .enumerate()
                .map(|(index, value)| {
                    incremental_test_quad(
                        ["urn:first", "urn:duplicate", "urn:second", "urn:third"][index],
                        Literal::from(value),
                    )
                })
                .collect::<Vec<_>>();
            store.insert(values[0].clone())?;
            assert_eq!(
                solution_deltas(&mut state, "sample")?,
                [(false, None), (true, Some(Literal::from(1).into()))]
            );
            for value in &values[1..] {
                store.insert(value.clone())?;
                assert!(solution_deltas(&mut state, "sample")?.is_empty());
            }
            store.remove(&values[0])?;
            assert!(solution_deltas(&mut state, "sample")?.is_empty());
            store.remove(&values[1])?;
            let changes = solution_deltas(&mut state, "sample")?;
            assert_eq!(changes.len(), 2);
            assert_eq!(changes[0], (false, Some(Literal::from(1).into())));
            let (addition, Some(selected)) = &changes[1] else {
                return Err("expected a replacement sample".into());
            };
            assert!(*addition);
            assert!(values[2..].iter().any(|value| &value.object == selected));
            for value in &values[2..] {
                if &value.object != selected {
                    store.remove(value)?;
                }
            }
            assert!(solution_deltas(&mut state, "sample")?.is_empty());
            let selected_quad = values
                .iter()
                .find(|value| &value.object == selected)
                .unwrap();
            // The chosen value still exists when these separate commits are flushed together.
            store.remove(selected_quad)?;
            store.insert(selected_quad.clone())?;
            assert!(solution_deltas(&mut state, "sample")?.is_empty());
            store.remove(selected_quad)?;
            assert_eq!(
                solution_deltas(&mut state, "sample")?,
                [(false, Some(selected.clone())), (true, None)]
            );
        }
    }
    Ok(())
}

fn concat_parts(
    value: Option<&Term>,
    separator: &str,
) -> Result<Option<Vec<String>>, Box<dyn Error>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Term::Literal(value) = value else {
        return Err("GROUP_CONCAT must produce a string".into());
    };
    if value.datatype() != &xsd::STRING {
        return Err("GROUP_CONCAT must produce an xsd:string literal".into());
    }
    let mut parts = value
        .value()
        .split(separator)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    parts.sort();
    Ok(Some(parts))
}

fn assert_group_concat_snapshot(
    store: &Store,
    state: &mut StoreIncrementalQueryResultsState,
    query: &str,
    separator: &str,
) -> Result<(), Box<dyn Error>> {
    let normalize = |team: Option<&Term>,
                     concat: Option<&Term>,
                     distinct: Option<&Term>|
     -> Result<_, Box<dyn Error>> {
        Ok((
            team.cloned(),
            concat_parts(concat, separator)?,
            concat_parts(distinct, separator)?,
        ))
    };
    let IncrementalQueryResults::Solutions(rows) = state.results()? else {
        unreachable!("expected SELECT results");
    };
    let mut actual = rows
        .map(|row| {
            normalize(
                row.get("team"),
                row.get("concat"),
                row.get("distinct_concat"),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let QueryResults::Solutions(rows) = SparqlEvaluator::new()
        .parse_query(query)?
        .on_store(store)
        .execute()?
    else {
        unreachable!("expected SELECT results");
    };
    let mut expected = rows
        .map(|row| {
            let row = row?;
            normalize(
                row.get("team"),
                row.get("concat"),
                row.get("distinct_concat"),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    actual.sort_by_cached_key(|row| format!("{row:?}"));
    expected.sort_by_cached_key(|row| format!("{row:?}"));
    assert_eq!(
        actual, expected,
        "incremental GROUP_CONCAT mismatch: {query}"
    );
    Ok(())
}

const GROUP_CONCAT_PROJECTION: &str = "(GROUP_CONCAT(?value; SEPARATOR=\"|\") AS ?concat)
    (GROUP_CONCAT(DISTINCT ?value; SEPARATOR=\"|\") AS ?distinct_concat)";

#[test]
fn incremental_group_concat_finite_inputs_and_separators() -> Result<(), Box<dyn Error>> {
    for values in [
        "",
        "\"a\" \"b\" \"a\"",
        "\"\" \"a\" \"b\"",
        "\"a\"@en \"a\"@fr \"a\"",
        #[cfg(feature = "rdf-12")]
        "\"a\"@en--ltr \"a\"@en--rtl \"a\"@en",
        "UNDEF \"a\"",
        "1 \"a\"",
        "<urn:a> \"a\"",
    ] {
        for separator in ["|", " ", "::"] {
            let store = Store::new()?;
            let projection = if separator == " " {
                GROUP_CONCAT_PROJECTION.replace("; SEPARATOR=\"|\"", "")
            } else {
                GROUP_CONCAT_PROJECTION.replace('|', separator)
            };
            let query = format!("SELECT {projection} WHERE {{ VALUES ?value {{ {values} }} }}");
            let mut state = SparqlEvaluator::new()
                .parse_query(&query)?
                .on_store(&store)
                .execute_incremental_results()?;
            assert_group_concat_snapshot(&store, &mut state, &query, separator)?;
        }
    }
    let store = Store::new()?;
    // An empty separator concatenates directly; STR handles non-string inputs.
    let query = "SELECT (GROUP_CONCAT(STR(?value); SEPARATOR=\"\") AS ?concat)
        WHERE { VALUES ?value { 1 1 1 } }";
    let mut state = SparqlEvaluator::new()
        .parse_query(query)?
        .on_store(&store)
        .execute_incremental_results()?;
    assert_aggregate_snapshot(&store, &mut state, query, &["concat"])?;
    Ok(())
}

#[test]
fn incremental_group_concat_tracks_groups_duplicates_and_deletions() -> Result<(), Box<dyn Error>> {
    for grouped in [false, true] {
        for optimized in [false, true] {
            let store = Store::new()?;
            let values = [
                Literal::from("a"),
                Literal::from("b"),
                Literal::from("a"),
                Literal::new_language_tagged("a", "en")?,
                Literal::from(1),
            ]
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                Quad::new(
                    NamedNode::new_unchecked(format!("urn:concat:{index}")),
                    NamedNode::new_unchecked("urn:value"),
                    value,
                    GraphName::DefaultGraph,
                )
            })
            .collect::<Vec<_>>();
            for (index, value) in values.iter().enumerate() {
                store.insert(Quad {
                    predicate: NamedNode::new("urn:team")?,
                    object: Literal::from(if index % 2 == 0 { "red" } else { "blue" }).into(),
                    ..value.clone()
                })?;
            }
            let query = if grouped {
                format!(
                    "SELECT ?team {GROUP_CONCAT_PROJECTION} WHERE {{ ?s <urn:value> ?value; <urn:team> ?team }} GROUP BY ?team"
                )
            } else {
                format!("SELECT {GROUP_CONCAT_PROJECTION} WHERE {{ ?s <urn:value> ?value }}")
            };
            let evaluator = if optimized {
                SparqlEvaluator::new()
            } else {
                SparqlEvaluator::new().without_optimizations()
            };
            let mut state = evaluator
                .parse_query(&query)?
                .on_store(&store)
                .execute_incremental_results()?;
            assert_group_concat_snapshot(&store, &mut state, &query, "|")?;
            for value in &values {
                store.insert(value.clone())?;
                assert_group_concat_snapshot(&store, &mut state, &query, "|")?;
            }
            // Removing the invalid value first restores a string result for the remaining rows.
            for value in values.iter().rev() {
                store.remove(value)?;
                assert_group_concat_snapshot(&store, &mut state, &query, "|")?;
            }
        }
    }
    Ok(())
}

#[test]
fn incremental_group_concat_distinct_emits_only_membership_changes() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut state = SparqlEvaluator::new()
        .parse_query("SELECT (GROUP_CONCAT(DISTINCT ?value) AS ?concat) WHERE { ?s ?p ?value }")?
        .on_store(&store)
        .execute_incremental_deltas()?;
    assert_eq!(
        solution_deltas(&mut state, "concat")?,
        [(true, Some(Literal::from("").into()))]
    );
    let first = incremental_test_quad("urn:first", Literal::from("a"));
    let duplicate = incremental_test_quad("urn:duplicate", Literal::from("a"));
    store.insert(first.clone())?;
    assert_eq!(
        solution_deltas(&mut state, "concat")?,
        [
            (false, Some(Literal::from("").into())),
            (true, Some(Literal::from("a").into()))
        ]
    );
    store.insert(duplicate.clone())?;
    assert!(solution_deltas(&mut state, "concat")?.is_empty());
    store.remove(&first)?;
    assert!(solution_deltas(&mut state, "concat")?.is_empty());
    store.remove(&duplicate)?;
    store.insert(duplicate.clone())?;
    assert!(solution_deltas(&mut state, "concat")?.is_empty());
    store.remove(&duplicate)?;
    assert_eq!(
        solution_deltas(&mut state, "concat")?,
        [
            (false, Some(Literal::from("a").into())),
            (true, Some(Literal::from("").into()))
        ]
    );
    Ok(())
}

#[test]
fn incremental_union_preserves_duplicates_and_polls_live_branches() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut state = SparqlEvaluator::new()
        .parse_query(
            "SELECT ?v WHERE {
                { <urn:s> <urn:p> ?v } UNION { VALUES ?v { 1 } } UNION { <urn:s> <urn:q> ?v }
            }",
        )?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let value = Literal::from(1);
    let p = incremental_test_quad("urn:p", value.clone());
    let q = incremental_test_quad("urn:q", value.clone());
    let value = Some(value.into());
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, value.clone())]);
    store.insert(q.clone())?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, value.clone())]);
    store.insert(p.clone())?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, value.clone())]);
    store.remove(&q)?;
    store.remove(&p)?;
    assert_eq!(solution_deltas(&mut state, "v")?, vec![(false, value); 2]);
    Ok(())
}

#[test]
fn incremental_minus_restores_left_duplicates_after_last_match() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let left = incremental_test_quad("urn:left", Literal::from(1));
    let blocker = incremental_test_quad("urn:blocker", Literal::from(1));
    let second_blocker = incremental_test_quad("urn:second-blocker", Literal::from(1));
    store.insert(left.clone())?;
    store.insert(blocker.clone())?;
    let mut state = SparqlEvaluator::new()
        .parse_query(
            "SELECT ?v WHERE {
                { { ?s <urn:left> ?v } UNION { ?s <urn:left> ?v } }
                MINUS {
                    { ?s <urn:blocker> ?v } UNION { ?s <urn:second-blocker> ?v }
                    UNION { ?other <urn:noise> ?unused }
                }
            }",
        )?
        .on_store(&store)
        .execute_incremental_deltas()?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    store.insert(second_blocker.clone())?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    store.remove(&blocker)?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    store.remove(&second_blocker)?;
    let value = Some(Literal::from(1).into());
    let additions = vec![(true, value.clone()); 2];
    let deletions = vec![(false, value); 2];
    assert_eq!(solution_deltas(&mut state, "v")?, additions);
    store.insert(incremental_test_quad("urn:blocker", Literal::from(2)))?;
    store.insert(incremental_test_quad("urn:noise", Literal::from(1)))?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    store.insert(blocker.clone())?;
    assert_eq!(solution_deltas(&mut state, "v")?, deletions);
    store.remove(&left)?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    store.remove(&blocker)?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    Ok(())
}

#[test]
fn incremental_minus_requires_shared_bindings_in_the_active_graph() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let graph = NamedNode::new_unchecked("urn:g");
    let left = Quad {
        graph_name: graph.clone().into(),
        ..incremental_test_quad("urn:left", Literal::from(1))
    };
    let disjoint = Quad {
        graph_name: graph.clone().into(),
        ..incremental_test_quad("urn:disjoint", Literal::from(1))
    };
    let blocker = Quad {
        graph_name: graph.into(),
        ..incremental_test_quad("urn:blocker", Literal::from(1))
    };
    store.insert(left)?;
    store.insert(disjoint.clone())?;
    let mut state = SparqlEvaluator::new()
        .parse_query(
            "SELECT ?v WHERE {
                GRAPH <urn:g> {
                    ?s <urn:left> ?v MINUS {
                        { ?s <urn:blocker> ?other } UNION { ?unrelated <urn:disjoint> ?other }
                    }
                }
            }",
        )?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let value = Some(Literal::from(1).into());
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, value.clone())]);
    store.insert(Quad {
        graph_name: NamedNode::new_unchecked("urn:another-graph").into(),
        ..blocker.clone()
    })?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    store.insert(blocker.clone())?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(false, value.clone())]);
    store.remove(&blocker)?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, value)]);
    store.remove(&disjoint)?;
    assert!(solution_deltas(&mut state, "v")?.is_empty());
    Ok(())
}

#[test]
fn incremental_optional_switches_between_unmatched_and_joined_rows() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let left = incremental_test_quad("urn:left", Literal::from(1));
    let matched = incremental_test_quad("urn:right", Literal::from(2));
    let duplicate = incremental_test_quad("urn:other", Literal::from(2));
    store.insert(left.clone())?;
    store.insert(incremental_test_quad("urn:right", Literal::from(0)))?;
    store.insert(incremental_test_quad("urn:right", Literal::from("error")))?;
    let mut state = SparqlEvaluator::new()
        .parse_query(
            "SELECT ?v WHERE {
                ?s <urn:left> ?limit
                OPTIONAL {
                    { SELECT ?s ?v WHERE { { ?s <urn:right> ?v } UNION { ?s <urn:other> ?v } } }
                    FILTER(?v > ?limit)
                }
            }",
        )?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let value = Some(Literal::from(2).into());
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, None)]);
    store.insert(matched.clone())?;
    assert_eq!(
        solution_deltas(&mut state, "v")?,
        [(false, None), (true, value.clone())]
    );
    store.insert(duplicate.clone())?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, value.clone())]);
    store.remove(&left)?;
    assert_eq!(
        solution_deltas(&mut state, "v")?,
        vec![(false, value.clone()); 2]
    );
    store.insert(left)?;
    assert_eq!(
        solution_deltas(&mut state, "v")?,
        vec![(true, value.clone()); 2]
    );
    store.remove(&matched)?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(false, value.clone())]);
    store.remove(&duplicate)?;
    assert_eq!(
        solution_deltas(&mut state, "v")?,
        [(false, value), (true, None)]
    );
    Ok(())
}

#[test]
fn incremental_optional_rejects_volatile_conditions() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    for (condition, function) in [
        ("RAND() < ?v", "http://www.w3.org/ns/sparql#rand"),
        ("IF(?v > 0, <urn:custom>(?v), false)", "urn:custom"),
    ] {
        for optimize in [true, false] {
            let mut evaluator = SparqlEvaluator::new()
                .with_custom_function(NamedNode::new_unchecked("urn:custom"), |_| {
                    Some(Literal::from(true).into())
                });
            if !optimize {
                evaluator = evaluator.without_optimizations();
            }
            let result = evaluator
                .parse_query(&format!(
                    "SELECT ?v WHERE {{
                        ?s <urn:left> ?limit
                        OPTIONAL {{ ?s <urn:right> ?v FILTER({condition}) }}
                    }}"
                ))?
                .on_store(&store)
                .execute_incremental_deltas();
            let Err(error) = result else {
                return Err("accepted a volatile OPTIONAL condition".into());
            };
            assert_eq!(
                error.to_string(),
                format!(
                    "Incremental OPTIONAL requires a deterministic condition. The function <{function}> may return a different result when reevaluated."
                )
            );
        }
    }
    Ok(())
}

#[test]
fn incremental_optional_keeps_a_row_when_first_match_adds_no_bindings() -> Result<(), Box<dyn Error>>
{
    let store = Store::new()?;
    store.insert(incremental_test_quad("urn:left", Literal::from(1)))?;
    let mut state = SparqlEvaluator::new()
        .without_optimizations()
        .parse_query("SELECT ?s WHERE { ?s <urn:left> 1 OPTIONAL { ?s <urn:right> 2 } }")?
        .on_store(&store)
        .execute_incremental_deltas()?;
    assert_eq!(
        solution_deltas(&mut state, "s")?,
        [(true, Some(NamedNode::new_unchecked("urn:s").into()))]
    );
    let right = incremental_test_quad("urn:right", Literal::from(2));
    store.insert(right.clone())?;
    assert!(solution_deltas(&mut state, "s")?.is_empty());
    store.remove(&right)?;
    assert!(solution_deltas(&mut state, "s")?.is_empty());
    Ok(())
}

#[test]
fn incremental_filter_evaluates_additions_and_deletions() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut state = SparqlEvaluator::new()
        .parse_query("SELECT ?v WHERE { ?s <urn:p> ?v FILTER(?v > 1) }")?
        .on_store(&store)
        .execute_incremental_deltas()?;
    let quad = incremental_test_quad("urn:p", Literal::from(2));
    let value = Some(Literal::from(2).into());
    store.insert(quad.clone())?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(true, value.clone())]);
    store.remove(&quad)?;
    assert_eq!(solution_deltas(&mut state, "v")?, [(false, value)]);
    for value in [Literal::from(0), Literal::from("error")] {
        let rejected = incremental_test_quad("urn:p", value);
        store.insert(rejected.clone())?;
        assert!(solution_deltas(&mut state, "v")?.is_empty());
        store.remove(&rejected)?;
        assert!(solution_deltas(&mut state, "v")?.is_empty());
    }
    Ok(())
}

#[test]
fn incremental_rejects_existence_filters() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    for query in [
        "SELECT * WHERE { ?s <urn:p> ?v FILTER EXISTS { ?s <urn:q> ?w } }",
        "SELECT * WHERE { ?s <urn:p> ?v FILTER(IF(?v > 1, NOT EXISTS { ?s <urn:q> ?w }, true)) }",
        "SELECT * WHERE {
            ?s <urn:p> ?v OPTIONAL { ?s <urn:q> ?w FILTER EXISTS { ?s <urn:r> ?v } }
        }",
    ] {
        let result = SparqlEvaluator::new()
            .parse_query(query)?
            .on_store(&store)
            .execute_incremental_deltas();
        assert!(result.is_err(), "accepted existence filter in {query}");
    }
    Ok(())
}

#[test]
fn incremental_query_results_support_all_result_kinds() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut select: StoreIncrementalQueryResultsState = SparqlEvaluator::new()
        .parse_query("SELECT * WHERE { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_results()?;
    let mut ask = SparqlEvaluator::new()
        .parse_query("ASK { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_results()?;
    let mut construct = SparqlEvaluator::new()
        .parse_query("CONSTRUCT { _:b <urn:q> ?o } WHERE { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_results()?;

    assert_eq!(select.variables().map(<[_]>::len), Some(2));
    let IncrementalQueryResults::Solutions(solutions) = select.results()? else {
        unreachable!("expected SELECT results")
    };
    assert_eq!(solutions.count(), 0);
    assert!(matches!(
        ask.results()?,
        IncrementalQueryResults::Boolean(false)
    ));
    let IncrementalQueryResults::Graph(triples) = construct.results()? else {
        unreachable!("expected CONSTRUCT results")
    };
    assert_eq!(triples.count(), 0);

    let quad = Quad::new(
        NamedNode::new_unchecked("urn:s"),
        NamedNode::new_unchecked("urn:p"),
        NamedNode::new_unchecked("urn:o"),
        GraphName::DefaultGraph,
    );
    store.insert(quad.clone())?;
    let IncrementalQueryResults::Solutions(solutions) = select.results()? else {
        unreachable!("expected SELECT results")
    };
    assert_eq!(solutions.count(), 1);
    assert!(matches!(
        ask.results()?,
        IncrementalQueryResults::Boolean(true)
    ));
    let IncrementalQueryResults::Graph(triples) = construct.results()? else {
        unreachable!("expected CONSTRUCT results")
    };
    let initial: Vec<_> = triples.cloned().collect();
    assert_eq!(initial.len(), 1);
    assert!(initial[0].subject.is_blank_node());

    store.remove(&quad)?;
    let IncrementalQueryResults::Solutions(solutions) = select.results()? else {
        unreachable!("expected SELECT results")
    };
    assert_eq!(solutions.count(), 0);
    assert!(matches!(
        ask.results()?,
        IncrementalQueryResults::Boolean(false)
    ));
    let IncrementalQueryResults::Graph(triples) = construct.results()? else {
        unreachable!("expected CONSTRUCT results")
    };
    assert_eq!(triples.count(), 0);
    Ok(())
}

#[test]
fn incremental_query_results_keep_boolean_and_graph_set_semantics() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut ask = SparqlEvaluator::new()
        .parse_query("ASK { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_results()?;
    let mut construct = SparqlEvaluator::new()
        .parse_query("CONSTRUCT { <urn:result> <urn:q> <urn:value> } WHERE { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_results()?;
    let first = Quad::new(
        NamedNode::new_unchecked("urn:s1"),
        NamedNode::new_unchecked("urn:p"),
        NamedNode::new_unchecked("urn:o1"),
        GraphName::DefaultGraph,
    );
    let second = Quad::new(
        NamedNode::new_unchecked("urn:s2"),
        NamedNode::new_unchecked("urn:p"),
        NamedNode::new_unchecked("urn:o2"),
        GraphName::DefaultGraph,
    );

    store.insert(first.clone())?;
    store.insert(second.clone())?;
    assert!(matches!(
        ask.results()?,
        IncrementalQueryResults::Boolean(true)
    ));
    assert_eq!(graph_result_count(construct.results()?), 1);

    store.remove(&first)?;
    assert!(matches!(
        ask.results()?,
        IncrementalQueryResults::Boolean(true)
    ));
    assert_eq!(graph_result_count(construct.results()?), 1);

    store.remove(&second)?;
    assert!(matches!(
        ask.results()?,
        IncrementalQueryResults::Boolean(false)
    ));
    assert_eq!(graph_result_count(construct.results()?), 0);
    Ok(())
}

fn graph_result_count(results: IncrementalQueryResults<'_>) -> usize {
    let IncrementalQueryResults::Graph(triples) = results else {
        unreachable!("expected CONSTRUCT results")
    };
    triples.count()
}

#[test]
fn incremental_query_results_iterator_emits_initial_and_changed_snapshots()
-> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut ask = SparqlEvaluator::new()
        .parse_query("ASK { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_results()?;
    let mut snapshots = ask.iter_results();
    assert!(matches!(
        poll_ready(snapshots.next()),
        Some(Ok(IncrementalQueryResults::Boolean(false)))
    ));

    let quad = Quad::new(
        NamedNode::new_unchecked("urn:s"),
        NamedNode::new_unchecked("urn:p"),
        NamedNode::new_unchecked("urn:o"),
        GraphName::DefaultGraph,
    );
    store.insert(quad.clone())?;
    assert!(matches!(
        poll_ready(snapshots.next()),
        Some(Ok(IncrementalQueryResults::Boolean(true)))
    ));
    store.remove(&quad)?;
    assert!(matches!(
        poll_ready(snapshots.next()),
        Some(Ok(IncrementalQueryResults::Boolean(false)))
    ));
    Ok(())
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(value) => value,
        Poll::Pending => unreachable!("the dataset change should already be ready"),
    }
}

#[test]
fn incremental_construct_deltas_have_graph_set_semantics() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut state = SparqlEvaluator::new()
        .parse_query("CONSTRUCT { <urn:result> <urn:q> <urn:value> } WHERE { ?s <urn:p> ?o }")?
        .on_store(&store)
        .execute_incremental_deltas()?;

    let first = Quad::new(
        NamedNode::new_unchecked("urn:s1"),
        NamedNode::new_unchecked("urn:p"),
        NamedNode::new_unchecked("urn:o1"),
        GraphName::DefaultGraph,
    );
    let second = Quad::new(
        NamedNode::new_unchecked("urn:s2"),
        NamedNode::new_unchecked("urn:p"),
        NamedNode::new_unchecked("urn:o2"),
        GraphName::DefaultGraph,
    );

    store.insert(first.clone())?;
    assert_eq!(graph_delta_count(state.deltas()?), 1);
    store.insert(second.clone())?;
    assert_eq!(graph_delta_count(state.deltas()?), 0);
    store.remove(&first)?;
    assert_eq!(graph_delta_count(state.deltas()?), 0);
    store.remove(&second)?;
    assert_eq!(graph_delta_count(state.deltas()?), 1);
    Ok(())
}

fn graph_delta_count(deltas: QueryResultsDelta<'_>) -> usize {
    let QueryResultsDelta::Graph(values) = deltas else {
        unreachable!("expected graph deltas")
    };
    values.count()
}

#[expect(clippy::non_ascii_literal)]
const GRAPH_DATA: &str = r#"
@prefix schema: <http://schema.org/> .
@prefix wd: <http://www.wikidata.org/entity/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

GRAPH <http://www.wikidata.org/wiki/Special:EntityData/Q90> {
    wd:Q90 a schema:City ;
        schema:name "Paris"@fr , "la ville lumière"@fr ;
        schema:country wd:Q142 ;
        schema:population 2000000 ;
        schema:startDate "-300"^^xsd:gYear ;
        schema:url "https://www.paris.fr/"^^xsd:anyURI ;
        schema:postalCode "75001" .
}
"#;
const NUMBER_OF_TRIPLES: usize = 8;

fn quads(graph_name: impl Into<GraphName>) -> Vec<Quad> {
    let graph_name = graph_name.into();
    let paris = NamedNode::new_unchecked("http://www.wikidata.org/entity/Q90");
    let france = NamedNode::new_unchecked("http://www.wikidata.org/entity/Q142");
    let city = NamedNode::new_unchecked("http://schema.org/City");
    let name = NamedNode::new_unchecked("http://schema.org/name");
    let country = NamedNode::new_unchecked("http://schema.org/country");
    let population = NamedNode::new_unchecked("http://schema.org/population");
    let start_date = NamedNode::new_unchecked("http://schema.org/startDate");
    let url = NamedNode::new_unchecked("http://schema.org/url");
    let postal_code = NamedNode::new_unchecked("http://schema.org/postalCode");
    vec![
        Quad::new(paris.clone(), rdf::TYPE, city, graph_name.clone()),
        Quad::new(
            paris.clone(),
            name.clone(),
            Literal::new_language_tagged_unchecked("Paris", "fr"),
            graph_name.clone(),
        ),
        Quad::new(
            paris.clone(),
            name,
            Literal::new_language_tagged_unchecked("la ville lumi\u{E8}re", "fr"),
            graph_name.clone(),
        ),
        Quad::new(paris.clone(), country, france, graph_name.clone()),
        Quad::new(
            paris.clone(),
            population,
            Literal::new_typed_unchecked("2000000", xsd::INTEGER),
            graph_name.clone(),
        ),
        Quad::new(
            paris.clone(),
            start_date,
            Literal::new_typed_unchecked("-300", xsd::G_YEAR),
            graph_name.clone(),
        ),
        Quad::new(
            paris.clone(),
            url,
            Literal::new_typed_unchecked("https://www.paris.fr/", xsd::ANY_URI),
            graph_name.clone(),
        ),
        Quad::new(
            paris.clone(),
            postal_code,
            Literal::from("75001"),
            graph_name,
        ),
    ]
}

#[test]
fn test_load_graph() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    store.load_from_reader(RdfFormat::Turtle, DATA.as_bytes())?;
    for q in quads(GraphName::DefaultGraph) {
        assert!(store.contains(&q)?);
    }
    store.validate()?;
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_load_graph_on_disk() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    store.load_from_reader(RdfFormat::Turtle, DATA.as_bytes())?;
    for q in quads(GraphName::DefaultGraph) {
        assert!(store.contains(&q)?);
    }
    store.validate()?;
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_merged_default_graph_on_disk() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    let s1 = NamedNode::new_unchecked("urn:s1");
    let s2 = NamedNode::new_unchecked("urn:s2");
    let s3 = NamedNode::new_unchecked("urn:s3");
    let p1 = NamedNode::new_unchecked("urn:p1");
    let p2 = NamedNode::new_unchecked("urn:p2");
    let o1 = NamedNode::new_unchecked("urn:o1");
    let o2 = NamedNode::new_unchecked("urn:o2");
    let g1 = NamedNode::new_unchecked("urn:g1");
    let g2 = NamedNode::new_unchecked("urn:g2");
    for quad in [
        Quad::new(s1.clone(), p1.clone(), o1.clone(), g1.clone()),
        Quad::new(s2.clone(), p1.clone(), o1.clone(), g1.clone()),
        Quad::new(s1.clone(), p2.clone(), o2.clone(), g1.clone()),
        Quad::new(s1.clone(), p1.clone(), o1.clone(), g2.clone()),
        Quad::new(s1.clone(), p2.clone(), o2.clone(), g2.clone()),
        Quad::new(s3, p1, o1, g2),
    ] {
        store.insert(quad)?;
    }

    for (pattern, expected_count) in [
        ("?s ?p ?o", 4),
        ("<urn:s1> ?p ?o", 2),
        ("?s <urn:p1> ?o", 3),
        ("?s ?p <urn:o1>", 3),
        ("<urn:s1> ?p <urn:o1>", 1),
        ("<urn:s1> <urn:p1> ?o", 1),
        ("?s <urn:p1> <urn:o1>", 3),
        ("<urn:s1> <urn:p1> <urn:o1>", 1),
    ] {
        let query = format!("SELECT * FROM <urn:g1> FROM <urn:g2> WHERE {{ {pattern} }}");
        let QueryResults::Solutions(solutions) = SparqlEvaluator::new()
            .parse_query(&query)?
            .on_store(&store)
            .execute()?
        else {
            unreachable!()
        };
        assert_eq!(
            solutions.collect::<Result<Vec<_>, _>>()?.len(),
            expected_count,
            "pattern: {pattern}"
        );
    }

    let mut query = SparqlEvaluator::new().parse_query("SELECT * WHERE { ?s ?p ?o }")?;
    query.dataset_mut().set_default_graph_as_union();
    let QueryResults::Solutions(solutions) = query.on_store(&store).execute()? else {
        unreachable!()
    };
    assert_eq!(solutions.collect::<Result<Vec<_>, _>>()?.len(), 4);
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_load_graph_on_disk_with_options() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Store::open_with_options(
        &dir,
        StoreOptions::default()
            .with_max_open_files(128)
            .with_fd_reserve(64),
    )?;
    store.load_from_reader(RdfFormat::Turtle, DATA.as_bytes())?;
    for q in quads(GraphName::DefaultGraph) {
        assert!(store.contains(&q)?);
    }
    store.validate()?;
    Ok(())
}

#[test]
fn test_bulk_load_graph() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut loader = store.bulk_loader();
    loader.load_from_slice(RdfFormat::Turtle, DATA.as_bytes())?;
    loader.commit()?;
    for q in quads(GraphName::DefaultGraph) {
        assert!(store.contains(&q)?);
    }
    store.validate()?;
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_bulk_load_graph_on_disk() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    let mut loader = store.bulk_loader();
    loader.load_from_slice(RdfFormat::Turtle, DATA.as_bytes())?;
    loader.commit()?;
    for q in quads(GraphName::DefaultGraph) {
        assert!(store.contains(&q)?);
    }
    store.validate()?;
    Ok(())
}

#[test]
fn test_bulk_load_graph_lenient() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut loader = store.bulk_loader().on_parse_error(|_| Ok(()));
    loader.load_from_slice(
        RdfFormat::NTriples,
        b"<http://example.com> <http://example.com> <http://example.com##> .\n<http://example.com> <http://example.com> <http://example.com> .".as_slice(),
    )?;
    loader.commit()?;
    assert_eq!(store.len()?, 1);
    assert!(store.contains(&Quad::new(
        NamedNode::new_unchecked("http://example.com"),
        NamedNode::new_unchecked("http://example.com"),
        NamedNode::new_unchecked("http://example.com"),
        GraphName::DefaultGraph
    ))?);
    store.validate()?;
    Ok(())
}

#[test]
fn test_bulk_load_empty() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut loader = store.bulk_loader();
    loader.load_quads(empty::<Quad>())?;
    loader.commit()?;
    assert!(store.is_empty()?);
    store.validate()?;
    Ok(())
}

#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
#[test]
fn test_bulk_load_rollback() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    let before_files = read_dir(&dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let mut loader = store.bulk_loader();
    loader.load_from_slice(RdfFormat::Turtle, DATA.as_bytes())?;
    drop(loader);
    assert!(store.is_empty()?);
    store.validate()?;
    let after_files = read_dir(&dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<BTreeSet<_>, _>>()?;
    assert_eq!(
        before_files, after_files,
        "Files created even if bulk loader got rolled back"
    );
    Ok(())
}

#[test]
fn test_load_dataset() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    store.load_from_reader(RdfFormat::TriG, GRAPH_DATA.as_bytes())?;
    for q in quads(NamedNode::new_unchecked(
        "http://www.wikidata.org/wiki/Special:EntityData/Q90",
    )) {
        assert!(store.contains(&q)?);
    }
    store.validate()?;
    Ok(())
}

#[test]
fn test_bulk_load_dataset() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    let mut loader = store.bulk_loader();
    loader.load_from_slice(RdfFormat::TriG, GRAPH_DATA.as_bytes())?;
    loader.commit()?;
    let graph_name =
        NamedNode::new_unchecked("http://www.wikidata.org/wiki/Special:EntityData/Q90");
    for q in quads(graph_name.clone()) {
        assert!(store.contains(&q)?);
    }
    assert!(store.contains_named_graph(&graph_name.into())?);
    store.validate()?;
    Ok(())
}

#[test]
fn test_load_graph_generates_new_blank_nodes() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    for _ in 0..2 {
        store.load_from_reader(
            RdfFormat::NTriples,
            "_:a <http://example.com/p> <http://example.com/p> .".as_bytes(),
        )?;
    }
    assert_eq!(store.len()?, 2);
    Ok(())
}

#[test]
fn test_dump_graph() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    for q in quads(GraphName::DefaultGraph) {
        store.insert(q)?;
    }

    let mut buffer = Vec::new();
    store.dump_graph_to_writer(&GraphName::DefaultGraph, RdfFormat::NTriples, &mut buffer)?;
    assert_eq!(
        buffer.into_iter().filter(|c| *c == b'\n').count(),
        NUMBER_OF_TRIPLES
    );
    Ok(())
}

#[test]
fn test_dump_dataset() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    for q in quads(GraphName::DefaultGraph) {
        store.insert(q)?;
    }

    let buffer = store.dump_to_writer(RdfFormat::NQuads, Vec::new())?;
    assert_eq!(
        buffer.into_iter().filter(|c| *c == b'\n').count(),
        NUMBER_OF_TRIPLES
    );
    Ok(())
}

#[test]
fn test_snapshot_isolation_iterator() -> Result<(), Box<dyn Error>> {
    let quad = Quad::new(
        NamedNode::new("http://example.com/s")?,
        NamedNode::new("http://example.com/p")?,
        NamedNode::new("http://example.com/o")?,
        NamedNode::new("http://www.wikidata.org/wiki/Special:EntityData/Q90")?,
    );
    let store = Store::new()?;
    store.insert(quad.clone())?;
    let iter = store.iter();
    store.remove(&quad)?;
    assert_eq!(iter.collect::<Result<Vec<_>, _>>()?, vec![quad]);
    store.validate()?;
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_snapshot_isolation_iterator_on_disk() -> Result<(), Box<dyn Error>> {
    let quad = Quad::new(
        NamedNode::new("http://example.com/s")?,
        NamedNode::new("http://example.com/p")?,
        NamedNode::new("http://example.com/o")?,
        NamedNode::new("http://www.wikidata.org/wiki/Special:EntityData/Q90")?,
    );
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    store.insert(quad.clone())?;
    let iter = store.iter();
    store.remove(&quad)?;
    assert_eq!(iter.collect::<Result<Vec<_>, _>>()?, vec![quad]);
    store.validate()?;
    Ok(())
}

#[test]
fn test_bulk_load_on_existing_delete_overrides_the_delete() -> Result<(), Box<dyn Error>> {
    let quad = Quad::new(
        NamedNode::new_unchecked("http://example.com/s"),
        NamedNode::new_unchecked("http://example.com/p"),
        NamedNode::new_unchecked("http://example.com/o"),
        NamedNode::new_unchecked("http://www.wikidata.org/wiki/Special:EntityData/Q90"),
    );
    let store = Store::new()?;
    store.remove(&quad)?;
    let mut loader = store.bulk_loader();
    loader.load_quads([quad])?;
    loader.commit()?;
    assert_eq!(store.len()?, 1);
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_bulk_load_on_existing_delete_overrides_the_delete_on_disk() -> Result<(), Box<dyn Error>> {
    let quad = Quad::new(
        NamedNode::new_unchecked("http://example.com/s"),
        NamedNode::new_unchecked("http://example.com/p"),
        NamedNode::new_unchecked("http://example.com/o"),
        NamedNode::new_unchecked("http://www.wikidata.org/wiki/Special:EntityData/Q90"),
    );
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    store.remove(&quad)?;
    let mut loader = store.bulk_loader();
    loader.load_quads([quad])?;
    loader.commit()?;
    assert_eq!(store.len()?, 1);
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_open_bad_dir() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    create_dir_all(&dir)?;
    {
        File::create(dir.as_ref().join("CURRENT"))?.write_all(b"foo")?;
    }
    assert!(Store::open(&dir).is_err());
    Ok(())
}

#[test]
#[cfg(all(target_os = "linux", feature = "rocksdb"))]
fn test_bad_stt_open() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    remove_dir_all(&dir)?;
    let mut loader = store.bulk_loader();
    loader.load_quads(once(Quad::new(
        NamedNode::new_unchecked("http://example.com/s"),
        NamedNode::new_unchecked("http://example.com/p"),
        NamedNode::new_unchecked("http://example.com/o"),
        GraphName::DefaultGraph,
    )))?;
    loader.commit().unwrap_err();
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_backup() -> Result<(), Box<dyn Error>> {
    let quad = Quad::new(
        NamedNode::new_unchecked("http://example.com/s"),
        NamedNode::new_unchecked("http://example.com/p"),
        NamedNode::new_unchecked("http://example.com/o"),
        GraphName::DefaultGraph,
    );
    let store_dir = TempDir::new()?;
    let backup_from_rw_dir = TempDir::new()?;
    remove_dir(&backup_from_rw_dir)?;
    let backup_from_ro_dir = TempDir::new()?;
    remove_dir(&backup_from_ro_dir)?;

    let store = Store::open(&store_dir)?;
    store.insert(quad.clone())?;
    store.backup(&backup_from_rw_dir)?;
    store.remove(&quad)?;
    assert!(!store.contains(&quad)?);

    let backup_from_rw = Store::open_read_only(&backup_from_rw_dir)?;
    backup_from_rw.validate()?;
    assert!(backup_from_rw.contains(&quad)?);
    backup_from_rw.backup(&backup_from_ro_dir)?;

    let backup_from_ro = Store::open_read_only(&backup_from_ro_dir)?;
    backup_from_ro.validate()?;
    assert!(backup_from_ro.contains(&quad)?);

    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_bad_backup() -> Result<(), Box<dyn Error>> {
    let store_dir = TempDir::new()?;
    let backup_dir = TempDir::new()?;

    create_dir_all(&backup_dir)?;
    Store::open(&store_dir)?.backup(&backup_dir).unwrap_err();
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_backup_on_in_memory() -> Result<(), Box<dyn Error>> {
    let backup_dir = TempDir::new()?;
    Store::new()?.backup(&backup_dir).unwrap_err();
    Ok(())
}

#[test]
#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb"
))]
fn test_backward_compatibility() -> Result<(), Box<dyn Error>> {
    // We run twice to check if data is properly saved and closed
    let _reset = DirSaver::new("tests/rocksdb_bc_data")?;
    for _ in 0..2 {
        let store = Store::open("tests/rocksdb_bc_data")?;
        for q in quads(GraphName::DefaultGraph) {
            assert!(store.contains(&q)?);
        }
        let graph_name =
            NamedNode::new_unchecked("http://www.wikidata.org/wiki/Special:EntityData/Q90");
        for q in quads(graph_name.clone()) {
            assert!(store.contains(&q)?);
        }
        assert!(store.contains_named_graph(&graph_name.clone().into())?);
        assert_eq!(
            vec![NamedOrBlankNode::from(graph_name)],
            store.named_graphs().collect::<Result<Vec<_>, _>>()?
        );
    }
    Ok(())
}

#[test]
#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb",
    feature = "rdf-12"
))]
fn test_rdf_star_backward_compatibility() -> Result<(), Box<dyn Error>> {
    // We run twice to check if data is properly saved and closed
    let _reset = DirSaver::new("tests/rocksdb_bc_rdf_star_data")?;
    let s = NamedNode::new_unchecked("http://example.com/s");
    let p = NamedNode::new_unchecked("http://example.com/p");
    let o = NamedNode::new_unchecked("http://example.com/o");
    let g = NamedNode::new_unchecked("http://example.com/g");
    let bnode = BlankNode::new_unchecked("f2fef82410957224105241225fd0a648");
    for _ in 0..2 {
        let store = Store::open("tests/rocksdb_bc_rdf_star_data")?;
        assert!(store.contains(&Quad::new(s.clone(), p.clone(), o.clone(), g.clone()))?);
        assert!(store.contains(&Quad::new(
            s.clone(),
            p.clone(),
            o.clone(),
            GraphName::DefaultGraph
        ))?);
        assert!(store.contains(&Quad::new(bnode.clone(), p.clone(), o.clone(), g.clone()))?);
        assert!(store.contains(&Quad::new(
            bnode.clone(),
            p.clone(),
            o.clone(),
            GraphName::DefaultGraph
        ))?);
        assert!(store.contains(&Quad::new(s.clone(), p.clone(), bnode.clone(), g.clone()))?);
        assert!(store.contains(&Quad::new(
            s.clone(),
            p.clone(),
            bnode.clone(),
            GraphName::DefaultGraph
        ))?);
        assert!(store.contains(&Quad::new(
            bnode.clone(),
            rdf::REIFIES,
            Triple::new(s.clone(), p.clone(), o.clone()),
            g.clone()
        ))?);
        assert!(store.contains(&Quad::new(
            bnode.clone(),
            rdf::REIFIES,
            Triple::new(s.clone(), p.clone(), o.clone()),
            GraphName::DefaultGraph
        ))?);
    }
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_read_only() -> Result<(), Box<dyn Error>> {
    let s = NamedNode::new_unchecked("http://example.com/s");
    let p = NamedNode::new_unchecked("http://example.com/p");
    let first_quad = Quad::new(
        s.clone(),
        p.clone(),
        NamedNode::new_unchecked("http://example.com/o"),
        GraphName::DefaultGraph,
    );
    let second_quad = Quad::new(
        s,
        p,
        NamedNode::new_unchecked("http://example.com/o2"),
        GraphName::DefaultGraph,
    );
    let store_dir = TempDir::new()?;

    // We write to the store and close it
    {
        let read_write = Store::open(&store_dir)?;
        read_write.insert(first_quad.clone())?;
        read_write.flush()?;
    }

    // We open as read-only
    let read_only = Store::open_read_only(&store_dir)?;
    assert!(read_only.contains(&first_quad)?);
    assert_eq!(
        read_only.iter().collect::<Result<Vec<_>, _>>()?,
        vec![first_quad]
    );
    read_only.validate()?;

    // We open as read-write again
    let read_write = Store::open(&store_dir)?;
    read_write.insert(second_quad.clone())?;
    read_write.flush()?;
    read_write.optimize()?; // Makes sure it's well flushed

    // The new quad is in the read-write instance but not the read-only instance
    assert!(read_write.contains(&second_quad)?);
    assert!(!read_only.contains(&second_quad)?);
    read_only.validate()?;

    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_open_read_only_bad_dir() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    create_dir_all(&dir)?;
    {
        File::create(dir.as_ref().join("CURRENT"))?.write_all(b"foo")?;
    }
    assert!(Store::open_read_only(&dir).is_err());
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_read_your_own_write_transaction() -> Result<(), Box<dyn Error>> {
    let store_dir = TempDir::new()?;

    let quad = Quad::new(
        NamedNode::new_unchecked("http://example.com/s"),
        NamedNode::new_unchecked("http://example.com/p"),
        NamedNode::new_unchecked("http://example.com/o"),
        GraphName::DefaultGraph,
    );

    let store = Store::open(&store_dir)?;
    let mut transaction = store.start_transaction()?;
    transaction.insert(quad.clone());
    assert_eq!(transaction.iter().collect::<Result<Vec<_>, _>>()?, [quad]);

    Ok(())
}

#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb"
))]
struct DirSaver {
    path: PathBuf,
    elements: Vec<(PathBuf, Vec<u8>)>,
}

#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb"
))]
impl DirSaver {
    fn new(path: &str) -> io::Result<Self> {
        Ok(Self {
            path: path.into(),
            elements: read_dir(path)?
                .map(|item| {
                    let path = item?.path();
                    let content = read(&path)?;
                    Ok((path, content))
                })
                .collect::<io::Result<Vec<_>>>()?,
        })
    }
}

#[cfg(all(
    target_os = "linux",
    target_pointer_width = "64",
    target_endian = "little",
    feature = "rocksdb"
))]
impl Drop for DirSaver {
    fn drop(&mut self) {
        remove_dir_all(&self.path).unwrap();
        create_dir_all(&self.path).unwrap();
        for (path, content) in &self.elements {
            write(path, content).unwrap();
        }
    }
}

#[test]
fn test_snapshot_is_pinned_to_one_state() -> Result<(), Box<dyn Error>> {
    let ex = NamedNode::new("http://example.com")?;
    let q1 = Quad::new(ex.clone(), ex.clone(), ex.clone(), GraphName::DefaultGraph);
    let q2 = Quad::new(ex.clone(), ex.clone(), ex.clone(), ex.clone());
    let store = Store::new()?;
    store.insert(q1.clone())?;

    let snapshot = store.snapshot();
    assert_eq!(snapshot.len()?, 1);
    assert!(!snapshot.is_empty()?);
    assert!(snapshot.contains(&q1)?);

    // Committed after the snapshot was taken, so the snapshot must not see it
    // while the store must.
    store.insert(q2.clone())?;
    assert_eq!(snapshot.len()?, 1);
    assert_eq!(store.len()?, 2);
    assert!(!snapshot.contains(&q2)?);
    assert!(store.contains(&q2)?);

    // The same state through every accessor, not just len.
    assert_eq!(snapshot.iter().count(), 1);
    assert_eq!(
        snapshot
            .quads_for_pattern(None, Some(&ex), None, None)
            .count(),
        1
    );
    Ok(())
}

fn insert_count_quads_for_pattern_data(store: &Store) -> Result<(), Box<dyn Error>> {
    let s = NamedNode::new("http://example.com/s")?;
    let s2 = NamedNode::new("http://example.com/s2")?;
    let p = NamedNode::new("http://example.com/p")?;
    let o = NamedNode::new("http://example.com/o")?;
    let g = NamedNode::new("http://example.com/g")?;
    // The same triple in the default graph and in a named graph.
    store.insert(Quad::new(
        s.clone(),
        p.clone(),
        o.clone(),
        GraphName::DefaultGraph,
    ))?;
    store.insert(Quad::new(s.clone(), p.clone(), o.clone(), g.clone()))?;
    store.insert(Quad::new(s2, p.clone(), o, g.clone()))?;
    store.insert(Quad::new(s, p, Literal::from("o2"), g))?;
    Ok(())
}

/// `count_quads_for_pattern` must return exactly what `quads_for_pattern` yields,
/// for every combination of bound, unbound and unmatched components.
fn assert_count_quads_for_pattern_matches_iteration(store: &Store) -> Result<(), Box<dyn Error>> {
    let missing = NamedNode::new("http://example.com/missing")?;
    let subjects = [
        None,
        Some(NamedOrBlankNode::from(NamedNode::new(
            "http://example.com/s",
        )?)),
        Some(NamedOrBlankNode::from(NamedNode::new(
            "http://example.com/s2",
        )?)),
        Some(NamedOrBlankNode::from(missing.clone())),
    ];
    let predicates = [
        None,
        Some(NamedNode::new("http://example.com/p")?),
        Some(missing.clone()),
    ];
    let objects = [
        None,
        Some(Term::from(NamedNode::new("http://example.com/o")?)),
        Some(Term::from(Literal::from("o2"))),
        Some(Term::from(missing.clone())),
    ];
    let graph_names = [
        None,
        Some(GraphName::DefaultGraph),
        Some(GraphName::from(NamedNode::new("http://example.com/g")?)),
        Some(GraphName::from(missing)),
    ];

    for subject in &subjects {
        for predicate in &predicates {
            for object in &objects {
                for graph_name in &graph_names {
                    let subject = subject.as_ref();
                    let predicate = predicate.as_ref();
                    let object = object.as_ref();
                    let graph_name = graph_name.as_ref();
                    assert_eq!(
                        store.count_quads_for_pattern(subject, predicate, object, graph_name)?,
                        store
                            .quads_for_pattern(subject, predicate, object, graph_name)
                            .collect::<Result<Vec<_>, _>>()?
                            .len(),
                        "pattern ({subject:?}, {predicate:?}, {object:?}, {graph_name:?})"
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn test_count_quads_for_pattern() -> Result<(), Box<dyn Error>> {
    let store = Store::new()?;
    insert_count_quads_for_pattern_data(&store)?;
    assert_eq!(store.count_quads_for_pattern(None, None, None, None)?, 4);
    assert_count_quads_for_pattern_matches_iteration(&store)?;
    Ok(())
}

#[test]
#[cfg(all(not(target_family = "wasm"), feature = "rocksdb"))]
fn test_count_quads_for_pattern_on_disk() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Store::open(&dir)?;
    insert_count_quads_for_pattern_data(&store)?;
    assert_eq!(store.count_quads_for_pattern(None, None, None, None)?, 4);
    assert_count_quads_for_pattern_matches_iteration(&store)?;
    Ok(())
}
