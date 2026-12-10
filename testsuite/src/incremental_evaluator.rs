use crate::evaluator::TestEvaluator;
use crate::files::{guess_rdf_format, read_file, read_file_to_string};
use crate::manifest::Test;
use anyhow::{Context, Result, bail, ensure};
use oxigraph::io::RdfParser;
use oxigraph::model::{Term, Variable};
use oxigraph::sparql::{
    Delta, IncrementalQueryResults, PreparedSparqlQuery, QueryResults, QueryResultsDelta,
    SparqlEvaluator, StoreIncrementalQueryDeltasState, StoreIncrementalQueryResultsState,
};
use oxigraph::store::Store;
use rand::prelude::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashMap;

type SolutionBag = HashMap<Vec<Option<Term>>, i64>;

#[derive(Clone, Copy, Debug)]
enum Workload {
    Updates,
    DeferredUpdates,
    PreloadedDeletion,
    Clear,
    RandomUpdates,
    BatchedUpdates,
}

#[derive(Clone, Copy, Debug)]
struct Mutation {
    index: usize,
    addition: bool,
}

pub fn register_incremental_tests(evaluator: &mut TestEvaluator) {
    evaluator.register(
        "https://github.com/oxigraph/oxigraph/tests#IncrementalQueryEvaluationTest",
        |test| evaluate_incremental_test(test, false),
    );
    evaluator.register(
        "https://github.com/oxigraph/oxigraph/tests#OptimizedIncrementalQueryEvaluationTest",
        |test| evaluate_incremental_test(test, true),
    );
}

fn random_mutations(quad_count: usize) -> impl Iterator<Item = Mutation> {
    let mut random = StdRng::seed_from_u64(1);
    let mut present = vec![false; quad_count];
    let mut current = Vec::new();
    std::iter::repeat_with(move || {
        let addition = random.random_range(0..quad_count) >= current.len();
        let index = if addition {
            let available = (0..quad_count)
                .filter(|&index| !present[index])
                .collect::<Vec<_>>();
            let index = available[random.random_range(0..available.len())];
            current.push(index);
            index
        } else {
            let selected = random.random_range(0..current.len());
            current.remove(selected)
        };
        present[index] = addition;
        Mutation { index, addition }
    })
    .take(quad_count * 200)
}

fn evaluate_incremental_test(test: &Test, optimized: bool) -> Result<()> {
    ensure!(test.graph_data.is_empty() && test.service_data.is_empty());
    let data = test.data.as_deref().context("No data found")?;
    // The N-Quads retain the original Kotlin store's iteration order.
    // Parsing through Dataset or sorting would change the upstream workload.
    let quads = RdfParser::from_format(guess_rdf_format(data)?)
        .for_reader(read_file(data)?)
        .collect::<Result<Vec<_>, _>>()?;
    let query = read_file_to_string(test.query.as_deref().context("No query found")?)?;
    let reference = SparqlEvaluator::new().parse_query(&query)?;
    let mut evaluator = SparqlEvaluator::new();
    if !optimized {
        evaluator = evaluator.without_optimizations();
    }
    let prepared = evaluator.parse_query(&query)?;

    for workload in [
        Workload::Updates,
        Workload::DeferredUpdates,
        Workload::PreloadedDeletion,
        Workload::Clear,
        Workload::RandomUpdates,
        Workload::BatchedUpdates,
    ] {
        let store = Store::new()?;
        if matches!(workload, Workload::PreloadedDeletion | Workload::Clear) {
            store.extend(quads.iter().cloned())?;
        }
        let mut snapshots = prepared
            .clone()
            .on_store(&store)
            .execute_incremental_results()?;
        let mut deltas = prepared
            .clone()
            .on_store(&store)
            .execute_incremental_deltas()?;
        let mut accumulated = SolutionBag::new();
        let mut check = |step: &str| {
            check_results(
                &store,
                &reference,
                &mut snapshots,
                &mut deltas,
                &mut accumulated,
            )
            .with_context(|| {
                format!(
                    "{} (optimized={optimized}, workload={workload:?}, {step})",
                    test.id
                )
            })
        };
        check("initial state")?;
        match workload {
            Workload::Updates | Workload::DeferredUpdates => {
                for (i, quad) in quads.iter().enumerate() {
                    store.insert(quad.clone())?;
                    check(&format!("insertion {i}: {quad}"))?;
                }
                for (i, quad) in quads.iter().enumerate() {
                    store.remove(quad)?;
                    check(&format!("deletion {i}: {quad}"))?;
                }
            }
            Workload::PreloadedDeletion => {
                for (i, quad) in quads.iter().enumerate() {
                    store.remove(quad)?;
                    check(&format!("deletion {i}: {quad}"))?;
                }
            }
            Workload::Clear => {
                // As in DeferredClearTest, observe only after clear completes.
                store.clear()?;
                check("clear")?;
            }
            Workload::RandomUpdates => {
                let mut present = vec![false; quads.len()];
                for (step, Mutation { index, addition }) in
                    random_mutations(quads.len()).enumerate()
                {
                    ensure!(
                        present[index] != addition,
                        "Invalid upstream mutation at step {step}: {index}"
                    );
                    let quad = &quads[index];
                    if addition {
                        store.insert(quad.clone())?;
                    } else {
                        store.remove(quad)?;
                    }
                    present[index] = addition;
                    check(&format!(
                        "random update {step} (addition={addition}): {quad}"
                    ))?;
                }
            }
            Workload::BatchedUpdates => {
                store.extend(quads.iter().cloned())?;
                check("batch insertion")?;
                let mut transaction = store.start_transaction()?;
                for quad in &quads {
                    transaction.remove(quad);
                }
                transaction.commit()?;
                check("batch deletion")?;
                store.extend(quads.iter().rev().cloned())?;
                check("batch reinsertion")?;
                // Distinct commits are also allowed to accumulate before a read.
                store.clear()?;
                store.extend(quads.iter().cloned())?;
                check("clear and reinsert before reading")?;
            }
        }
        check("unchanged state")?;
    }
    Ok(())
}

fn check_results(
    store: &Store,
    reference: &PreparedSparqlQuery,
    snapshots: &mut StoreIncrementalQueryResultsState,
    deltas: &mut StoreIncrementalQueryDeltasState,
    accumulated: &mut SolutionBag,
) -> Result<()> {
    let QueryResults::Solutions(reference) = reference.clone().on_store(store).execute()? else {
        bail!("Incremental evaluation tests require SELECT queries");
    };
    let mut variables = reference.variables().to_vec();
    variables.sort_unstable();
    let mut snapshot_variables = snapshots
        .variables()
        .context("Not a SELECT snapshot")?
        .to_vec();
    snapshot_variables.sort_unstable();
    ensure!(snapshot_variables == variables, "Snapshot variables differ");
    let mut expected = SolutionBag::new();
    for row in reference {
        let row = row?;
        let key = variables
            .iter()
            .map(|var| row.get(var.as_str()).cloned())
            .collect();
        *expected.entry(key).or_default() += 1;
    }
    let IncrementalQueryResults::Solutions(rows) = snapshots.results()? else {
        bail!("Not a SELECT snapshot");
    };
    let mut actual = SolutionBag::new();
    for row in rows {
        let key = variables
            .iter()
            .map(|var| row.get(var.as_str()).cloned())
            .collect();
        *actual.entry(key).or_default() += 1;
    }
    ensure!(
        actual == expected,
        "Snapshot differs: {actual:?}; expected {expected:?}"
    );

    let QueryResultsDelta::Solutions(changes) = deltas.deltas()? else {
        bail!("Not a SELECT delta");
    };
    let mut delta_variables: Vec<Variable> = changes.variables().to_vec();
    delta_variables.sort_unstable();
    ensure!(delta_variables == variables, "Delta variables differ");
    for change in changes {
        let change = change?;
        let key = variables
            .iter()
            .map(|var| change.value().get(var.as_str()).cloned())
            .collect();
        if let Delta::Addition(_) = change {
            *accumulated.entry(key).or_default() += 1;
        } else {
            *accumulated.entry(key).or_default() -= 1;
        }
    }
    accumulated.retain(|_, count| *count != 0);
    ensure!(
        *accumulated == expected,
        "Deltas differ: {accumulated:?}; expected {expected:?}"
    );
    Ok(())
}
