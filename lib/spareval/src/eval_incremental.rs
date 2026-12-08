use super::{
    EvalDataset, EvalNodeWithStats, InternalBooleanExpressionEvaluator, InternalTuple,
    SimpleEvaluator, Timer, TupleSelector, are_compatible_and_not_disjointed, cmp_terms,
    encode_initial_bindings, encode_projection, encode_variable, eval_node_label,
    project_input_tuple, project_output_tuple, put_pattern_value,
};
use crate::dataset::ExpressionTerm;
use crate::expression::{ExpressionEvaluator, find_volatile_function};
use crate::{
    CancellationToken, Delta, DeltaKind, IncrementalQueryableDataset, InternalQuad,
    QueryEvaluationError, QuerySolution,
};
use hashbrown::{Equivalent, HashMap};
use oxrdf::{Term, Variable};
use oxsdatatypes::{DayTimeDuration, Decimal, Double, Float, Integer};
use oxstr::OxString;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use spargebra::term::{GroundTerm, NamedNodePattern, TermPattern};
use spargebra::vocab::sparql;
use sparopt::algebra::{
    AggregateExpression, Expression, JoinAlgorithm, LeftJoinAlgorithm, MinusAlgorithm,
    QueryExpression,
};
use sparopt::does_contain_exists;
use std::cell::Cell;
use std::cmp::Ordering as CmpOrdering;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::iter::{empty, once};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

/// Item returned by a streaming incremental iterator.
///
/// `Pending` means the iterator is live but has no item available right now.
/// `None` from the standard `Iterator::next` means the iterator is permanently
/// exhausted.
pub enum StreamingItem<T> {
    Item(T),
    Pending,
}

type InternalTupleDeltaEvaluator<'a, T> =
    Rc<dyn Fn(InternalTuple<T>) -> InternalTupleDeltasIterator<'a, T> + 'a>;

type InternalTupleDeltasIterator<'a, T> = DeltaIterator<'a, InternalTuple<T>>;
type DeltaIterator<'a, T> =
    Box<dyn Iterator<Item = Result<StreamingItem<Delta<T>>, QueryEvaluationError>> + 'a>;

pub type QuerySolutionChange = Delta<QuerySolution>;

pub enum IncrementalDriverState<T> {
    Item(T),
    Pending,
    Done,
}

/// Query-local notification state shared weakly with its live dataset subscriptions.
pub struct IncrementalQueryNotifier {
    generation: AtomicU64,
    waker: Mutex<Option<Waker>>,
}

impl IncrementalQueryNotifier {
    fn new() -> Self {
        Self {
            generation: AtomicU64::new(0),
            waker: Mutex::new(None),
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn register_waker(&self, waker: &Waker) {
        let mut stored = self.waker.lock().unwrap();
        if stored.as_ref().is_none_or(|old| !old.will_wake(waker)) {
            *stored = Some(waker.clone());
        }
    }

    pub fn clear_waker(&self) {
        *self.waker.lock().unwrap() = None;
    }

    pub fn notify(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        let waker = self.waker.lock().unwrap().take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) fn changed_since<'n, 'c>(
        &'n self,
        baseline: u64,
        cancellation_token: &'c CancellationToken,
    ) -> NotifierChangeFuture<'n, 'c> {
        NotifierChangeFuture {
            notifier: self,
            baseline,
            cancellation_token,
            cancellation_waker: None,
        }
    }
}

/// Future that resolves when a query notifier observes a change after `baseline`.
pub(crate) struct NotifierChangeFuture<'n, 'c> {
    notifier: &'n IncrementalQueryNotifier,
    baseline: u64,
    cancellation_token: &'c CancellationToken,
    cancellation_waker: Option<Waker>,
}

impl Future for NotifierChangeFuture<'_, '_> {
    type Output = Result<(), QueryEvaluationError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), QueryEvaluationError>> {
        let this = self.get_mut();
        this.cancellation_token.ensure_alive()?;
        if this.notifier.generation() != this.baseline {
            return Poll::Ready(Ok(()));
        }
        this.notifier.register_waker(cx.waker());
        if let Some(old_waker) = &this.cancellation_waker
            && !old_waker.will_wake(cx.waker())
        {
            this.cancellation_token.unregister_waker(old_waker);
        }
        this.cancellation_token.register_waker(cx.waker());
        this.cancellation_waker = Some(cx.waker().clone());
        this.cancellation_token.ensure_alive()?;
        if this.notifier.generation() != this.baseline {
            return Poll::Ready(Ok(()));
        }
        Poll::Pending
    }
}

impl Drop for NotifierChangeFuture<'_, '_> {
    fn drop(&mut self) {
        self.notifier.clear_waker();
        if let Some(waker) = &self.cancellation_waker {
            self.cancellation_token.unregister_waker(waker);
        }
    }
}

impl<'a, D: IncrementalQueryableDataset<'a>> EvalDataset<'a, D> {
    fn underlying_internal_quad_deltas_for_pattern(
        &self,
        subject: Option<&D::InternalTerm>,
        predicate: Option<&D::InternalTerm>,
        object: Option<&D::InternalTerm>,
        graph_name: Option<Option<&D::InternalTerm>>,
        notifier: Weak<IncrementalQueryNotifier>,
    ) -> impl Iterator<
        Item = Result<StreamingItem<Delta<InternalQuad<D::InternalTerm>>>, QueryEvaluationError>,
    > + use<'a, D> {
        let cancellation_token = self.cancellation_token.clone();
        self.dataset
            .internal_quad_deltas_for_pattern(subject, predicate, object, graph_name, notifier)
            .map(move |r| {
                cancellation_token.ensure_alive()?;
                r.map_err(|e| QueryEvaluationError::Dataset(Box::new(e)))
            })
    }

    fn internal_quad_deltas_for_pattern(
        &self,
        subject: Option<&D::InternalTerm>,
        predicate: Option<&D::InternalTerm>,
        object: Option<&D::InternalTerm>,
        graph_name: Option<Option<&D::InternalTerm>>,
        notifier: Weak<IncrementalQueryNotifier>,
    ) -> Box<
        dyn Iterator<
                Item = Result<
                    StreamingItem<Delta<InternalQuad<D::InternalTerm>>>,
                    QueryEvaluationError,
                >,
            > + 'a,
    > {
        if let Some(graph_name) = graph_name {
            if let Some(graph_name) = graph_name {
                if self
                    .specification
                    .named
                    .as_ref()
                    .is_none_or(|d| d.contains(graph_name))
                {
                    Box::new(self.underlying_internal_quad_deltas_for_pattern(
                        subject,
                        predicate,
                        object,
                        Some(Some(graph_name)),
                        notifier,
                    ))
                } else {
                    Box::new(empty())
                }
            } else if let Some(default_graph_graphs) = &self.specification.default {
                if default_graph_graphs.len() == 1 {
                    Box::new(
                        self.underlying_internal_quad_deltas_for_pattern(
                            subject,
                            predicate,
                            object,
                            Some(default_graph_graphs[0].as_ref()),
                            notifier,
                        )
                        .map(|quad| {
                            let quad = quad?;
                            Ok(match quad {
                                StreamingItem::Item(mut quad) => {
                                    quad.value_mut().graph_name = None;
                                    StreamingItem::Item(quad)
                                }
                                StreamingItem::Pending => StreamingItem::Pending,
                            })
                        }),
                    )
                } else {
                    let iters = default_graph_graphs
                        .iter()
                        .map(
                            |graph_name| -> InternalQuadDeltaIterator<'a, D::InternalTerm> {
                                Box::new(self.underlying_internal_quad_deltas_for_pattern(
                                    subject,
                                    predicate,
                                    object,
                                    Some(graph_name.as_ref()),
                                    Weak::clone(&notifier),
                                ))
                            },
                        )
                        .collect::<Vec<_>>();
                    Box::new(DeduplicatingDefaultGraphIterator::new(
                        RoundRobinStreamingIterator::new(iters).map(|quad| {
                            let quad = quad?;
                            Ok(match quad {
                                StreamingItem::Item(mut quad) => {
                                    quad.value_mut().graph_name = None;
                                    StreamingItem::Item(quad)
                                }
                                StreamingItem::Pending => StreamingItem::Pending,
                            })
                        }),
                    ))
                }
            } else {
                Box::new(DeduplicatingDefaultGraphIterator::new(
                    self.underlying_internal_quad_deltas_for_pattern(
                        subject, predicate, object, None, notifier,
                    )
                    .map(|quad| {
                        let quad = quad?;
                        Ok(match quad {
                            StreamingItem::Item(mut quad) => {
                                quad.value_mut().graph_name = None;
                                StreamingItem::Item(quad)
                            }
                            StreamingItem::Pending => StreamingItem::Pending,
                        })
                    }),
                ))
            }
        } else if let Some(named_graphs) = &self.specification.named {
            let iters = named_graphs
                .iter()
                .map(
                    |graph_name| -> InternalQuadDeltaIterator<'a, D::InternalTerm> {
                        Box::new(self.underlying_internal_quad_deltas_for_pattern(
                            subject,
                            predicate,
                            object,
                            Some(Some(graph_name)),
                            Weak::clone(&notifier),
                        ))
                    },
                )
                .collect::<Vec<_>>();
            Box::new(RoundRobinStreamingIterator::new(iters))
        } else {
            Box::new(
                self.underlying_internal_quad_deltas_for_pattern(
                    subject, predicate, object, None, notifier,
                )
                .filter(|q| {
                    !q.as_ref().is_ok_and(|q| {
                        matches!(
                            q,
                            StreamingItem::Item(quad_delta)
                                if quad_delta.value().graph_name.is_none()
                        )
                    })
                }),
            )
        }
    }
}

type InternalQuadDeltaIterator<'a, T> = DeltaIterator<'a, InternalQuad<T>>;

/// Polls each live source once per round, so a pending source cannot starve the others.
struct RoundRobinStreamingIterator<'a, T> {
    iterators: Vec<Option<DeltaIterator<'a, T>>>,
    next: usize,
}

impl<'a, T> RoundRobinStreamingIterator<'a, T> {
    fn new(iterators: Vec<DeltaIterator<'a, T>>) -> Self {
        Self {
            iterators: iterators.into_iter().map(Some).collect(),
            next: 0,
        }
    }
}

impl<T> Iterator for RoundRobinStreamingIterator<'_, T> {
    type Item = Result<StreamingItem<Delta<T>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.iterators.is_empty() {
            return None;
        }
        let mut live = false;
        for _ in 0..self.iterators.len() {
            let index = self.next;
            self.next = (self.next + 1) % self.iterators.len();
            let Some(iterator) = &mut self.iterators[index] else {
                continue;
            };
            match iterator.next() {
                Some(Ok(StreamingItem::Pending)) => live = true,
                Some(item) => return Some(item),
                None => self.iterators[index] = None,
            }
        }
        live.then_some(Ok(StreamingItem::Pending))
    }
}

/// Turns a union of RDF graphs into an RDF graph by retaining one copy of each triple.
struct DeduplicatingDefaultGraphIterator<I, T> {
    inner: I,
    counts: FxHashMap<InternalQuad<T>, usize>,
}

impl<I, T> DeduplicatingDefaultGraphIterator<I, T> {
    fn new(inner: I) -> Self {
        Self {
            inner,
            counts: FxHashMap::default(),
        }
    }
}

impl<I, T> Iterator for DeduplicatingDefaultGraphIterator<I, T>
where
    I: Iterator<Item = Result<StreamingItem<Delta<InternalQuad<T>>>, QueryEvaluationError>>,
    T: Clone + Eq + Hash,
{
    type Item = Result<StreamingItem<Delta<InternalQuad<T>>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let item = self.inner.next()?;
            let delta = match item {
                Ok(StreamingItem::Pending) => return Some(Ok(StreamingItem::Pending)),
                Err(error) => return Some(Err(error)),
                Ok(StreamingItem::Item(delta)) => delta,
            };
            match delta {
                Delta::Addition(quad) => {
                    let count = self.counts.entry(quad.clone()).or_default();
                    *count += 1;
                    if *count == 1 {
                        return Some(Ok(StreamingItem::Item(Delta::Addition(quad))));
                    }
                }
                Delta::Deletion(quad) => match self.counts.get_mut(&quad) {
                    Some(count) if *count > 1 => *count -= 1,
                    Some(_) => {
                        self.counts.remove(&quad);
                        return Some(Ok(StreamingItem::Item(Delta::Deletion(quad))));
                    }
                    None => return Some(Err(non_existing_tuple_deleted())),
                },
            }
        }
    }
}

struct IncrementalDriverCore<'a, D: IncrementalQueryableDataset<'a>> {
    dataset: EvalDataset<'a, D>,
    notifier: Arc<IncrementalQueryNotifier>,
}

impl<'a, D: IncrementalQueryableDataset<'a>> IncrementalDriverCore<'a, D> {
    fn change_generation(&self) -> u64 {
        self.notifier.generation()
    }

    fn register_waker(&self, waker: &Waker) {
        self.notifier.register_waker(waker);
    }
}

/// Low-level driver for incremental SELECT changes.
///
/// After any polling error, stop using and drop the driver. Polling again has no
/// recovery guarantee, including after cancellation.
pub struct IncrementalSelectDriver<'a, D: IncrementalQueryableDataset<'a>> {
    core: IncrementalDriverCore<'a, D>,
    variables: Arc<[Variable]>,
    iter: InternalTupleDeltasIterator<'a, D::InternalTerm>,
}

pub struct SimpleIncrementalEvaluator<'a, D: IncrementalQueryableDataset<'a>> {
    evaluator: SimpleEvaluator<'a, D>,
    notifier: Arc<IncrementalQueryNotifier>,
}

impl<'a, D: IncrementalQueryableDataset<'a>> SimpleIncrementalEvaluator<'a, D> {
    pub fn new(evaluator: SimpleEvaluator<'a, D>) -> Self {
        Self {
            evaluator,
            notifier: Arc::new(IncrementalQueryNotifier::new()),
        }
    }

    pub fn evaluate_select_driver(
        self,
        query_expression: &QueryExpression,
        substitutions: impl IntoIterator<Item = (Variable, Term)>,
    ) -> (
        Result<IncrementalSelectDriver<'a, D>, QueryEvaluationError>,
        Rc<EvalNodeWithStats>,
    ) {
        let mut variables = Vec::new();
        let (eval, stats) = self.query_expression_evaluator(query_expression, &mut variables);
        let eval = match eval {
            Ok(e) => e,
            Err(e) => return (Err(e), stats),
        };
        let from = match encode_initial_bindings(&self.evaluator.dataset, &variables, substitutions)
        {
            Ok(from) => from,
            Err(e) => return (Err(e), stats),
        };
        (
            Ok(IncrementalSelectDriver {
                core: IncrementalDriverCore {
                    dataset: self.evaluator.dataset,
                    notifier: self.notifier,
                },
                variables: Arc::from(variables),
                iter: eval(from),
            }),
            stats,
        )
    }

    fn query_expression_evaluator(
        &self,
        query_expression: &QueryExpression,
        encoded_variables: &mut Vec<Variable>,
    ) -> (
        Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError>,
        Rc<EvalNodeWithStats>,
    ) {
        let mut stat_children = Vec::new();
        let evaluator = self.build_query_expression_evaluator(
            query_expression,
            encoded_variables,
            &mut stat_children,
        );
        let stats = Rc::new(EvalNodeWithStats {
            label: eval_node_label(query_expression),
            children: stat_children,
            exec_count: Cell::new(0),
            exec_duration: Cell::new(self.evaluator.run_stats.then(DayTimeDuration::default)),
        });
        let mut evaluator = match evaluator {
            Ok(e) => e,
            Err(e) => return (Err(e), stats),
        };
        if self.evaluator.run_stats {
            let stats = Rc::clone(&stats);
            evaluator = Rc::new(move |tuple| {
                let start = Timer::now();
                let inner = evaluator(tuple);
                let duration = start.elapsed();
                stats.exec_duration.set(
                    stats
                        .exec_duration
                        .get()
                        .and_then(|d| d.checked_add(duration?)),
                );
                Box::new(StatsDeltaIterator {
                    inner,
                    stats: Rc::clone(&stats),
                })
            })
        }
        (Ok(evaluator), stats)
    }

    fn build_query_expression_evaluator(
        &self,
        query_expression: &QueryExpression,
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        match query_expression {
            QueryExpression::Values {
                variables,
                bindings,
            } => self.values_evaluator(variables, bindings, encoded_variables),
            QueryExpression::QuadPattern {
                subject,
                predicate,
                object,
                graph_name,
            } => self.quad_pattern_evaluator(
                subject,
                predicate,
                object,
                graph_name.as_ref(),
                encoded_variables,
            ),
            QueryExpression::Join {
                left,
                right,
                algorithm,
            } => self.join_evaluator(left, right, algorithm, encoded_variables, stat_children),
            #[cfg(feature = "sep-0006")]
            QueryExpression::Lateral { .. } => {
                Err(unsupported_incremental_pattern(query_expression))
            }
            QueryExpression::Minus {
                left,
                right,
                algorithm,
            } => self.minus_evaluator(left, right, algorithm, encoded_variables, stat_children),
            QueryExpression::Filter { expression, .. }
            | QueryExpression::LeftJoin { expression, .. }
                if does_contain_exists(expression) =>
            {
                Err(unsupported_incremental_pattern(query_expression))
            }
            QueryExpression::LeftJoin {
                left,
                right,
                expression,
                algorithm,
            } => self.left_join_evaluator(
                left,
                right,
                expression,
                algorithm,
                encoded_variables,
                stat_children,
            ),
            QueryExpression::Filter { inner, expression } => {
                self.filter_evaluator(inner, expression, encoded_variables, stat_children)
            }
            QueryExpression::Union { inner } => {
                self.union_evaluator(inner, encoded_variables, stat_children)
            }
            QueryExpression::Project { inner, variables } => {
                self.project_evaluator(inner, variables, encoded_variables, stat_children)
            }
            QueryExpression::Group {
                inner,
                aggregates,
                variables,
            } => self.group_evaluator(
                inner,
                aggregates,
                variables,
                encoded_variables,
                stat_children,
            ),
            QueryExpression::Path { .. }
            | QueryExpression::Graph { .. }
            | QueryExpression::Extend { .. }
            | QueryExpression::OrderBy { .. }
            | QueryExpression::Distinct { .. }
            | QueryExpression::Reduced { .. }
            | QueryExpression::Slice { .. }
            | QueryExpression::Service { .. } => {
                Err(unsupported_incremental_pattern(query_expression))
            }
        }
    }

    fn values_evaluator(
        &self,
        variables: &[Variable],
        bindings: &[Vec<Option<GroundTerm>>],
        encoded_variables: &mut Vec<Variable>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let evaluator = self
            .evaluator
            .values_evaluator(variables, bindings, encoded_variables)?;
        Ok(Rc::new(move |from| {
            Box::new(
                evaluator(from)
                    .map(|tuple| tuple.map(|tuple| StreamingItem::Item(Delta::addition(tuple)))),
            )
        }))
    }

    fn quad_pattern_evaluator(
        &self,
        subject: &TermPattern,
        predicate: &NamedNodePattern,
        object: &TermPattern,
        graph_name: Option<&NamedNodePattern>,
        encoded_variables: &mut Vec<Variable>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let dataset = &self.evaluator.dataset;
        let subject_selector =
            TupleSelector::from_term_pattern(subject, encoded_variables, dataset)?;
        let predicate_selector =
            TupleSelector::from_named_node_pattern(predicate, encoded_variables, dataset)?;
        let object_selector = TupleSelector::from_term_pattern(object, encoded_variables, dataset)?;
        let graph_name_selector = if let Some(graph_name) = graph_name {
            Some(TupleSelector::from_named_node_pattern(
                graph_name,
                encoded_variables,
                dataset,
            )?)
        } else {
            None
        };
        let dataset = dataset.clone();
        let notifier = Arc::downgrade(&self.notifier);
        Ok(Rc::new(move |from| {
            let input_subject = match subject_selector.get_pattern_value(
                &from,
                #[cfg(feature = "sparql-12")]
                &dataset,
            ) {
                Ok(value) => value,
                Err(e) => return Box::new(once(Err(e))),
            };
            let input_predicate = match predicate_selector.get_pattern_value(
                &from,
                #[cfg(feature = "sparql-12")]
                &dataset,
            ) {
                Ok(value) => value,
                Err(e) => return Box::new(once(Err(e))),
            };
            let input_object = match object_selector.get_pattern_value(
                &from,
                #[cfg(feature = "sparql-12")]
                &dataset,
            ) {
                Ok(value) => value,
                Err(e) => return Box::new(once(Err(e))),
            };
            let input_graph_name = if let Some(graph_name_selector) = &graph_name_selector {
                match graph_name_selector.get_pattern_value(
                    &from,
                    #[cfg(feature = "sparql-12")]
                    &dataset,
                ) {
                    Ok(value) => value,
                    Err(e) => return Box::new(once(Err(e))),
                }
                .map(Some)
            } else {
                Some(from.graph_name.clone()) // default graph
            };
            let iter = dataset.internal_quad_deltas_for_pattern(
                input_subject.as_ref(),
                input_predicate.as_ref(),
                input_object.as_ref(),
                input_graph_name.as_ref().map(|g| g.as_ref()),
                Weak::clone(&notifier),
            );
            let subject_selector = subject_selector.clone();
            let predicate_selector = predicate_selector.clone();
            let object_selector = object_selector.clone();
            let graph_name_selector = graph_name_selector.clone();
            #[cfg(feature = "sparql-12")]
            let dataset = dataset.clone();
            Box::new(
                iter.map(move |quad| match quad? {
                    StreamingItem::Pending => Ok(Some(StreamingItem::Pending)),
                    StreamingItem::Item(quad) => {
                        let (kind, quad) = quad.into_parts();
                        let mut new_tuple = from.clone();
                        if !put_pattern_value::<D>(
                            &subject_selector,
                            quad.subject,
                            &mut new_tuple,
                            #[cfg(feature = "sparql-12")]
                            &dataset,
                        )? {
                            return Ok(None);
                        }
                        if !put_pattern_value::<D>(
                            &predicate_selector,
                            quad.predicate,
                            &mut new_tuple,
                            #[cfg(feature = "sparql-12")]
                            &dataset,
                        )? {
                            return Ok(None);
                        }
                        if !put_pattern_value::<D>(
                            &object_selector,
                            quad.object,
                            &mut new_tuple,
                            #[cfg(feature = "sparql-12")]
                            &dataset,
                        )? {
                            return Ok(None);
                        }
                        if let Some(graph_name_selector) = &graph_name_selector {
                            let Some(quad_graph_name) = quad.graph_name else {
                                return Err(QueryEvaluationError::UnexpectedDefaultGraph);
                            };
                            if !put_pattern_value::<D>(
                                graph_name_selector,
                                quad_graph_name,
                                &mut new_tuple,
                                #[cfg(feature = "sparql-12")]
                                &dataset,
                            )? {
                                return Ok(None);
                            }
                        }
                        Ok(Some(StreamingItem::Item(Delta::with_kind(kind, new_tuple))))
                    }
                })
                .filter_map(Result::transpose),
            )
        }))
    }

    fn join_evaluator(
        &self,
        left: &QueryExpression,
        right: &QueryExpression,
        algorithm: &JoinAlgorithm,
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let (left, left_stats) = self.query_expression_evaluator(left, encoded_variables);
        stat_children.push(left_stats);
        let (right, right_stats) = self.query_expression_evaluator(right, encoded_variables);
        stat_children.push(right_stats);
        let left = left?;
        let right = right?;
        match algorithm {
            JoinAlgorithm::HashBuildLeftProbeRight { keys } => {
                if keys.is_empty() {
                    Ok(Rc::new(move |from| {
                        Box::new(SymmetricNestedLoopJoinIterator {
                            inputs: JoinInputs::new(left(from.clone()), right(from)),
                            left_values: Vec::new(),
                            right_values: Vec::new(),
                            buffered_results: Vec::new(),
                        })
                    }))
                } else {
                    let keys = keys
                        .iter()
                        .map(|v| encode_variable(encoded_variables, v))
                        .collect::<Vec<_>>();
                    Ok(Rc::new(move |from| {
                        let left_iter = left(from.clone());
                        let right_iter = right(from);
                        let mut left_values = InternalTupleSet::new(keys.clone());
                        let mut right_values = InternalTupleSet::new(keys.clone());
                        left_values.reserve(left_iter.size_hint().0);
                        right_values.reserve(right_iter.size_hint().0);
                        Box::new(SymmetricHashJoinIterator {
                            inputs: JoinInputs::new(left_iter, right_iter),
                            left_values,
                            right_values,
                            buffered_results: Vec::new(),
                        })
                    }))
                }
            }
        }
    }

    fn minus_evaluator(
        &self,
        left: &QueryExpression,
        right: &QueryExpression,
        algorithm: &MinusAlgorithm,
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let (left, left_stats) = self.query_expression_evaluator(left, encoded_variables);
        stat_children.push(left_stats);
        let (right, right_stats) = self.query_expression_evaluator(right, encoded_variables);
        stat_children.push(right_stats);
        let left = left?;
        let right = right?;

        match algorithm {
            MinusAlgorithm::HashBuildRightProbeLeft { keys } => {
                let keys = keys
                    .iter()
                    .map(|v| encode_variable(encoded_variables, v))
                    .collect::<Vec<_>>();
                Ok(Rc::new(move |from| {
                    Box::new(MinusIterator {
                        inputs: JoinInputs::new(left(from.clone()), right(from)),
                        left_values: InternalTupleSet::new(keys.clone()),
                        right_values: InternalTupleSet::new(keys.clone()),
                        buffered_results: Vec::new(),
                    })
                }))
            }
        }
    }

    fn left_join_evaluator(
        &self,
        left: &QueryExpression,
        right: &QueryExpression,
        expression: &Expression,
        algorithm: &LeftJoinAlgorithm,
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let (left, left_stats) = self.query_expression_evaluator(left, encoded_variables);
        stat_children.push(left_stats);
        let (right, right_stats) = self.query_expression_evaluator(right, encoded_variables);
        stat_children.push(right_stats);
        let left = left?;
        let right = right?;
        let expression = self
            .evaluator
            .effective_boolean_value_expression_evaluator(
                expression,
                encoded_variables,
                stat_children,
            )?;

        match algorithm {
            LeftJoinAlgorithm::HashBuildRightProbeLeft { keys } => {
                let keys = keys
                    .iter()
                    .map(|v| encode_variable(encoded_variables, v))
                    .collect::<Vec<_>>();
                Ok(Rc::new(move |from| {
                    Box::new(SymmetricHashLeftJoinIterator {
                        inputs: JoinInputs::new(left(from.clone()), right(from)),
                        expression: Rc::clone(&expression),
                        left_values: InternalTupleSet::new(keys.clone()),
                        right_values: InternalTupleSet::new(keys.clone()),
                        buffered_results: VecDeque::new(),
                    })
                }))
            }
        }
    }

    fn filter_evaluator(
        &self,
        inner: &QueryExpression,
        expression: &Expression,
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let (child, child_stats) = self.query_expression_evaluator(inner, encoded_variables);
        stat_children.push(child_stats);
        let child = child?;
        let expression = self
            .evaluator
            .effective_boolean_value_expression_evaluator(
                expression,
                encoded_variables,
                stat_children,
            )?;
        Ok(Rc::new(move |from| {
            let expression = Rc::clone(&expression);
            Box::new(child(from).filter_map(move |item| match item {
                Ok(StreamingItem::Item(delta)) => match expression(delta.value()) {
                    Ok(Some(true)) => Some(Ok(StreamingItem::Item(delta))),
                    Ok(Some(false) | None) => None,
                    Err(error) => Some(Err(error)),
                },
                other => Some(other),
            }))
        }))
    }

    fn union_evaluator(
        &self,
        inner: &[QueryExpression],
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let children = inner
            .iter()
            .map(|child| {
                let (child, child_stats) =
                    self.query_expression_evaluator(child, encoded_variables);
                stat_children.push(child_stats);
                child
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Rc::new(move |from| {
            Box::new(RoundRobinStreamingIterator::new(
                children.iter().map(|child| child(from.clone())).collect(),
            ))
        }))
    }

    fn project_evaluator(
        &self,
        inner: &QueryExpression,
        variables: &[Variable],
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let mut inner_encoded_variables = variables.to_vec();
        let (child, child_stats) =
            self.query_expression_evaluator(inner, &mut inner_encoded_variables);
        stat_children.push(child_stats);
        let child = child?;
        let mapping = encode_projection(variables, encoded_variables);
        Ok(Rc::new(move |from| {
            let mapping = Rc::clone(&mapping);
            let input_tuple = project_input_tuple(&from, &mapping);
            Box::new(child(input_tuple).filter_map(move |item| match item {
                Ok(StreamingItem::Item(delta)) => {
                    let (kind, tuple) = delta.into_parts();
                    let tuple = project_output_tuple(&from, &tuple, &mapping)?;
                    Some(Ok(StreamingItem::Item(Delta::with_kind(kind, tuple))))
                }
                other => Some(other),
            }))
        }))
    }

    fn accumulator_builder(
        &self,
        aggregate: &AggregateExpression,
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<AccumulatorBuilder<'a, D::InternalTerm>, QueryEvaluationError> {
        Ok(match aggregate {
            AggregateExpression::CountSolutions { distinct } => {
                if *distinct {
                    Box::new(|| AccumulatorWrapper::CountDistinctTuple {
                        counts: FxHashMap::default(),
                    })
                } else {
                    Box::new(|| AccumulatorWrapper::CountTuple { count: 0 })
                }
            }
            AggregateExpression::FunctionCall {
                name,
                distinct,
                expr,
                scalarvals,
            } => {
                // A deletion reevaluates the expression on the same input row.
                if does_contain_exists(expr)
                    || find_volatile_function(expr, &self.evaluator.custom_functions).is_some()
                {
                    return Err(QueryEvaluationError::Unexpected(Box::new(
                        std::io::Error::new(
                            std::io::ErrorKind::Unsupported,
                            format!("incremental GROUP does not support {aggregate:?}"),
                        ),
                    )));
                }
                if *name == sparql::AGG_COUNT {
                    if let Some(evaluator) = self.evaluator.internal_expression_evaluator(
                        expr,
                        encoded_variables,
                        stat_children,
                    )? {
                        return Ok(if *distinct {
                            Box::new(move || AccumulatorWrapper::CountDistinctInternal {
                                evaluator: Rc::clone(&evaluator),
                                counts: FxHashMap::default(),
                            })
                        } else {
                            Box::new(move || AccumulatorWrapper::CountInternal {
                                evaluator: Rc::clone(&evaluator),
                                count: 0,
                            })
                        });
                    }
                    let evaluator = self.evaluator.expression_evaluator(
                        expr,
                        encoded_variables,
                        stat_children,
                    )?;
                    if *distinct {
                        Box::new(move || AccumulatorWrapper::CountDistinctExpression {
                            evaluator: Rc::clone(&evaluator),
                            counts: FxHashMap::default(),
                        })
                    } else {
                        Box::new(move || AccumulatorWrapper::CountExpression {
                            evaluator: Rc::clone(&evaluator),
                            count: 0,
                        })
                    }
                } else if *name == sparql::AGG_SUM || *name == sparql::AGG_AVG {
                    let evaluator = self.evaluator.expression_evaluator(
                        expr,
                        encoded_variables,
                        stat_children,
                    )?;
                    let is_distinct = *distinct;
                    let average = *name == sparql::AGG_AVG;
                    Box::new(move || AccumulatorWrapper::NumericExpression {
                        evaluator: Rc::clone(&evaluator),
                        accumulator: Box::new(NumericAccumulator::new(is_distinct)),
                        average,
                    })
                } else if *name == sparql::AGG_MIN || *name == sparql::AGG_MAX {
                    let evaluator = self.evaluator.expression_evaluator(
                        expr,
                        encoded_variables,
                        stat_children,
                    )?;
                    let ordering = if *name == sparql::AGG_MIN {
                        CmpOrdering::Less
                    } else {
                        CmpOrdering::Greater
                    };
                    Box::new(move || AccumulatorWrapper::MinMaxExpression {
                        evaluator: Rc::clone(&evaluator),
                        accumulator: Box::new(MinMaxAccumulator::new(ordering)),
                    })
                } else if *name == sparql::AGG_SAMPLE {
                    let evaluator = self.evaluator.expression_evaluator(
                        expr,
                        encoded_variables,
                        stat_children,
                    )?;
                    Box::new(move || AccumulatorWrapper::SampleExpression {
                        evaluator: Rc::clone(&evaluator),
                        accumulator: Box::default(),
                    })
                } else if *name == sparql::AGG_GROUP_CONCAT {
                    let evaluator = self.evaluator.expression_evaluator(
                        expr,
                        encoded_variables,
                        stat_children,
                    )?;
                    let separator: Rc<str> =
                        Rc::from(scalarvals.get("separator").map_or(" ", OxString::as_str));
                    let is_distinct = *distinct;
                    Box::new(move || AccumulatorWrapper::GroupConcatExpression {
                        evaluator: Rc::clone(&evaluator),
                        accumulator: Box::new(GroupConcatAccumulator {
                            counts: FxHashMap::default(),
                            separator: Rc::clone(&separator),
                            distinct: is_distinct,
                        }),
                    })
                } else {
                    return Err(QueryEvaluationError::Unexpected(Box::new(
                        std::io::Error::new(
                            std::io::ErrorKind::Unsupported,
                            format!("incremental GROUP does not support {aggregate:?}"),
                        ),
                    )));
                }
            }
        })
    }

    fn group_evaluator(
        &self,
        inner: &QueryExpression,
        aggregates: &[(Variable, AggregateExpression)],
        variables: &[Variable],
        encoded_variables: &mut Vec<Variable>,
        stat_children: &mut Vec<Rc<EvalNodeWithStats>>,
    ) -> Result<InternalTupleDeltaEvaluator<'a, D::InternalTerm>, QueryEvaluationError> {
        let (child, child_stats) = self.query_expression_evaluator(inner, encoded_variables);
        stat_children.push(child_stats);
        let child = child?;
        let key_variables = variables
            .iter()
            .map(|variable| encode_variable(encoded_variables, variable))
            .collect::<Rc<[_]>>();
        let accumulator_builders: Rc<[_]> = aggregates
            .iter()
            .map(|(_, aggregate)| {
                self.accumulator_builder(aggregate, encoded_variables, stat_children)
            })
            .collect::<Result<_, _>>()?;
        let accumulator_variables = aggregates
            .iter()
            .map(|(variable, _)| encode_variable(encoded_variables, variable))
            .collect::<Rc<[_]>>();
        let dataset = self.evaluator.dataset.clone();
        Ok(Rc::new(move |from| {
            let mut groups = HashMap::default();
            let mut dirty_groups = FxHashSet::default();
            if key_variables.is_empty() {
                // The implicit group exists even when its input is empty.
                let key = Rc::from([]);
                groups.insert(Rc::clone(&key), Group::new(&accumulator_builders));
                dirty_groups.insert(key);
            }
            Box::new(GroupIterator {
                tuple_size: from.capacity(),
                inner: child(from),
                dataset: dataset.clone(),
                key_variables: Rc::clone(&key_variables),
                accumulator_builders: Rc::clone(&accumulator_builders),
                accumulator_variables: Rc::clone(&accumulator_variables),
                groups,
                dirty_groups,
                buffered_results: VecDeque::new(),
                done: false,
            })
        }))
    }
}

impl<'a, D: IncrementalQueryableDataset<'a>> IncrementalSelectDriver<'a, D> {
    /// The variables produced by the underlying SELECT query, in projection order.
    pub fn variables(&self) -> Arc<[Variable]> {
        Arc::clone(&self.variables)
    }

    /// A monotonically increasing counter of changes observed by this query.
    pub fn change_generation(&self) -> u64 {
        self.core.change_generation()
    }

    /// Registers `waker` to be notified when this query observes a dataset change.
    pub fn register_waker(&self, waker: &Waker) {
        self.core.register_waker(waker);
    }

    pub(crate) fn wait_for_change(&self, baseline: u64) -> NotifierChangeFuture<'_, '_> {
        self.core
            .notifier
            .changed_since(baseline, &self.core.dataset.cancellation_token)
    }

    /// Polls for the next change. Drop the driver if this returns an error.
    pub fn poll_next(
        &mut self,
    ) -> Result<IncrementalDriverState<QuerySolutionChange>, QueryEvaluationError> {
        match self.iter.next() {
            Some(Ok(StreamingItem::Item(delta))) => {
                let (kind, tuple) = delta.into_parts();
                let mut result = vec![None; self.variables.len()];
                for (index, value) in tuple.iter().enumerate() {
                    if let Some(term) = value {
                        result[index] = Some(self.core.dataset.externalize_term(term)?);
                    }
                }
                Ok(IncrementalDriverState::Item(Delta::with_kind(
                    kind,
                    (Arc::clone(&self.variables), result).into(),
                )))
            }
            Some(Ok(StreamingItem::Pending)) => Ok(IncrementalDriverState::Pending),
            Some(Err(error)) => Err(error),
            None => Ok(IncrementalDriverState::Done),
        }
    }

    pub fn drain_ready(
        &mut self,
        limit: Option<usize>,
    ) -> Result<IncrementalDriverState<Vec<QuerySolutionChange>>, QueryEvaluationError> {
        let mut results = Vec::new();
        loop {
            if limit.is_some_and(|limit| results.len() >= limit) {
                return Ok(IncrementalDriverState::Item(results));
            }
            match self.poll_next()? {
                IncrementalDriverState::Item(item) => results.push(item),
                IncrementalDriverState::Pending if results.is_empty() => {
                    return Ok(IncrementalDriverState::Pending);
                }
                IncrementalDriverState::Done if results.is_empty() => {
                    return Ok(IncrementalDriverState::Done);
                }
                IncrementalDriverState::Pending | IncrementalDriverState::Done => {
                    return Ok(IncrementalDriverState::Item(results));
                }
            }
        }
    }
}

type AccumulatorBuilder<'a, T> = Box<dyn Fn() -> AccumulatorWrapper<'a, T> + 'a>;

enum AccumulatorWrapper<'a, T> {
    CountTuple {
        count: u64,
    },
    CountDistinctTuple {
        counts: FxHashMap<InternalTuple<T>, u64>,
    },
    CountInternal {
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, T, QueryEvaluationError>,
        count: u64,
    },
    CountDistinctInternal {
        counts: FxHashMap<T, u64>,
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, T, QueryEvaluationError>,
    },
    CountExpression {
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, ExpressionTerm, QueryEvaluationError>,
        count: u64,
    },
    CountDistinctExpression {
        counts: FxHashMap<ExpressionTerm, u64>,
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, ExpressionTerm, QueryEvaluationError>,
    },
    NumericExpression {
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, ExpressionTerm, QueryEvaluationError>,
        accumulator: Box<NumericAccumulator>,
        average: bool,
    },
    MinMaxExpression {
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, ExpressionTerm, QueryEvaluationError>,
        accumulator: Box<MinMaxAccumulator>,
    },
    SampleExpression {
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, ExpressionTerm, QueryEvaluationError>,
        accumulator: Box<SampleAccumulator>,
    },
    GroupConcatExpression {
        evaluator: ExpressionEvaluator<'a, InternalTuple<T>, ExpressionTerm, QueryEvaluationError>,
        accumulator: Box<GroupConcatAccumulator>,
    },
}

impl<T: Clone + Eq + Hash> AccumulatorWrapper<'_, T> {
    fn accumulate(
        &mut self,
        tuple: &InternalTuple<T>,
        kind: DeltaKind,
    ) -> Result<(), QueryEvaluationError> {
        match self {
            Self::CountTuple { count } => update_count(count, kind)?,
            Self::CountDistinctTuple { counts } => {
                update_distinct_count(counts, tuple.clone(), kind)?;
            }
            Self::CountInternal { evaluator, count } => {
                if evaluator(tuple)?.is_some() {
                    update_count(count, kind)?;
                }
            }
            Self::CountDistinctInternal { counts, evaluator } => {
                if let Some(value) = evaluator(tuple)? {
                    update_distinct_count(counts, value, kind)?;
                }
            }
            Self::CountExpression { evaluator, count } => {
                if evaluator(tuple)?.is_some() {
                    update_count(count, kind)?;
                }
            }
            Self::CountDistinctExpression { counts, evaluator } => {
                if let Some(value) = evaluator(tuple)? {
                    update_distinct_count(counts, value, kind)?;
                }
            }
            Self::NumericExpression {
                evaluator,
                accumulator,
                ..
            } => {
                if let Some(value) = evaluator(tuple)? {
                    accumulator.accumulate(value, kind)?;
                }
            }
            Self::MinMaxExpression {
                evaluator,
                accumulator,
            } => {
                if let Some(value) = evaluator(tuple)? {
                    accumulator.accumulate(value, kind)?;
                }
            }
            Self::SampleExpression {
                evaluator,
                accumulator,
            } => {
                if let Some(value) = evaluator(tuple)? {
                    update_distinct_count(&mut accumulator.counts, value, kind)?;
                }
            }
            Self::GroupConcatExpression {
                evaluator,
                accumulator,
            } => {
                update_distinct_count(&mut accumulator.counts, evaluator(tuple)?, kind)?;
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> Option<ExpressionTerm> {
        let count = match self {
            Self::CountTuple { count }
            | Self::CountInternal { count, .. }
            | Self::CountExpression { count, .. } => i64::try_from(*count),
            Self::CountDistinctTuple { counts } => i64::try_from(counts.len()),
            Self::CountDistinctInternal { counts, .. } => i64::try_from(counts.len()),
            Self::CountDistinctExpression { counts, .. } => i64::try_from(counts.len()),
            Self::NumericExpression {
                accumulator,
                average,
                ..
            } => {
                return accumulator.finish(*average);
            }
            Self::MinMaxExpression { accumulator, .. } => return accumulator.finish(),
            Self::SampleExpression { accumulator, .. } => return accumulator.finish(),
            Self::GroupConcatExpression { accumulator, .. } => return accumulator.finish(),
        };
        Some(ExpressionTerm::IntegerLiteral(count.ok()?.into()))
    }
}

fn update_count(count: &mut u64, kind: DeltaKind) -> Result<(), QueryEvaluationError> {
    match kind {
        DeltaKind::Addition => *count += 1,
        DeltaKind::Deletion => {
            *count = count
                .checked_sub(1)
                .ok_or_else(non_existing_tuple_deleted)?
        }
    }
    Ok(())
}

fn update_distinct_count<T: Eq + Hash>(
    counts: &mut FxHashMap<T, u64>,
    value: T,
    kind: DeltaKind,
) -> Result<bool, QueryEvaluationError> {
    match kind {
        DeltaKind::Addition => {
            let count = counts.entry(value).or_default();
            *count += 1;
            Ok(*count == 1)
        }
        DeltaKind::Deletion => {
            let Entry::Occupied(mut entry) = counts.entry(value) else {
                return Err(non_existing_tuple_deleted());
            };
            *entry.get_mut() -= 1;
            if *entry.get() == 0 {
                entry.remove();
                Ok(true)
            } else {
                Ok(false)
            }
        }
    }
}

#[derive(Default)]
struct NumericAccumulator {
    sum: Double,
    // Promotion order: integer, decimal, float, double. Their sum is AVG's denominator.
    datatype_counts: [u64; 4],
    distinct: Option<FxHashMap<ExpressionTerm, u64>>,
}

impl NumericAccumulator {
    fn new(distinct: bool) -> Self {
        Self {
            distinct: distinct.then(FxHashMap::default),
            ..Self::default()
        }
    }

    fn accumulate(
        &mut self,
        value: ExpressionTerm,
        kind: DeltaKind,
    ) -> Result<(), QueryEvaluationError> {
        let (number, datatype) = match &value {
            ExpressionTerm::IntegerLiteral(value) => (Double::from(*value), 0),
            ExpressionTerm::DecimalLiteral(value) => (Double::from(*value), 1),
            ExpressionTerm::FloatLiteral(value) => (Double::from(*value), 2),
            ExpressionTerm::DoubleLiteral(value) => (*value, 3),
            _ => return Ok(()),
        };
        if let Some(counts) = &mut self.distinct
            && !update_distinct_count(counts, value, kind)?
        {
            return Ok(());
        }
        // DISTINCT reaches this only for first additions and last deletions.
        update_count(&mut self.datatype_counts[datatype], kind)?;
        self.sum = match kind {
            DeltaKind::Addition => self.sum + number,
            DeltaKind::Deletion => self.sum - number,
        };
        if self.datatype_counts.iter().all(|&count| count == 0) {
            self.sum = Double::default();
        }
        Ok(())
    }

    fn finish(&self, average: bool) -> Option<ExpressionTerm> {
        let count = self.datatype_counts.iter().sum::<u64>();
        if count == 0 {
            return Some(ExpressionTerm::IntegerLiteral(0.into()));
        }
        let divisor = Integer::from(i64::try_from(if average { count } else { 1 }).ok()?);
        Some(
            match self.datatype_counts.iter().rposition(|&count| count != 0)? {
                0 if !average => ExpressionTerm::IntegerLiteral(Integer::try_from(self.sum).ok()?),
                0 | 1 => ExpressionTerm::DecimalLiteral(
                    Decimal::try_from(self.sum).ok()?.checked_div(divisor)?,
                ),
                2 => ExpressionTerm::FloatLiteral(Float::from(self.sum) / Float::from(divisor)),
                3 => ExpressionTerm::DoubleLiteral(self.sum / Double::from(divisor)),
                _ => return None,
            },
        )
    }
}

struct MinMaxAccumulator {
    counts: FxHashMap<ExpressionTerm, u64>,
    current: Option<ExpressionTerm>,
    ordering: CmpOrdering,
}

impl MinMaxAccumulator {
    fn new(ordering: CmpOrdering) -> Self {
        Self {
            counts: FxHashMap::default(),
            current: None,
            ordering,
        }
    }

    fn accumulate(
        &mut self,
        value: ExpressionTerm,
        kind: DeltaKind,
    ) -> Result<(), QueryEvaluationError> {
        if matches!(kind, DeltaKind::Addition)
            && self
                .current
                .as_ref()
                .is_none_or(|current| cmp_terms(Some(&value), Some(current)) == self.ordering)
        {
            self.current = Some(value.clone());
        }
        // Keep the cached value through deletions: it may be reinserted before flush.
        update_distinct_count(&mut self.counts, value, kind)?;
        Ok(())
    }

    fn finish(&mut self) -> Option<ExpressionTerm> {
        if let Some(current) = &self.current
            && self.counts.contains_key(current)
        {
            return Some(current.clone());
        }
        // Only scan for a replacement when the cached extreme is no longer present.
        self.current = self
            .counts
            .keys()
            .reduce(|current, value| {
                if cmp_terms(Some(value), Some(current)) == self.ordering {
                    value
                } else {
                    current
                }
            })
            .cloned();
        self.current.clone()
    }
}

#[derive(Default)]
struct SampleAccumulator {
    counts: FxHashMap<ExpressionTerm, u64>,
    current: Option<ExpressionTerm>,
}

impl SampleAccumulator {
    fn finish(&mut self) -> Option<ExpressionTerm> {
        // Keep the sample while any copy remains, including reinsertion before flush.
        if self
            .current
            .as_ref()
            .is_none_or(|value| !self.counts.contains_key(value))
        {
            self.current = self.counts.keys().next().cloned();
        }
        self.current.clone()
    }
}

struct GroupConcatAccumulator {
    counts: FxHashMap<Option<ExpressionTerm>, u64>,
    separator: Rc<str>,
    distinct: bool,
}

impl GroupConcatAccumulator {
    fn finish(&self) -> Option<ExpressionTerm> {
        let mut result = String::new();
        let mut first = true;
        for (value, &count) in &self.counts {
            let value = match value.as_ref()? {
                ExpressionTerm::StringLiteral(value)
                | ExpressionTerm::LangStringLiteral { value, .. } => value,
                #[cfg(feature = "sparql-12")]
                ExpressionTerm::DirLangStringLiteral { value, .. } => value,
                _ => return None,
            };
            for _ in 0..if self.distinct { 1 } else { count } {
                if first {
                    first = false;
                } else {
                    result.push_str(&self.separator);
                }
                result.push_str(value);
            }
        }
        Some(ExpressionTerm::StringLiteral(result.into()))
    }
}

struct Group<'a, T> {
    row_count: u64,
    accumulators: Vec<AccumulatorWrapper<'a, T>>,
    last_result: Option<InternalTuple<T>>,
}

impl<'a, T> Group<'a, T> {
    fn new(accumulator_builders: &[AccumulatorBuilder<'a, T>]) -> Self {
        Self {
            row_count: 0,
            accumulators: accumulator_builders.iter().map(|build| build()).collect(),
            last_result: None,
        }
    }
}

type GroupKey<T> = Rc<[Option<T>]>;

struct GroupKeyRef<'a, T> {
    tuple: &'a InternalTuple<T>,
    variables: &'a [usize],
}

impl<T: Hash> Hash for GroupKeyRef<'_, T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Match the hash of the owned slice, including unbound values and its length.
        self.variables.len().hash(state);
        for &index in self.variables {
            self.tuple.get(index).hash(state);
        }
    }
}

impl<T: Eq> Equivalent<GroupKey<T>> for GroupKeyRef<'_, T> {
    fn equivalent(&self, key: &GroupKey<T>) -> bool {
        key.iter()
            .map(Option::as_ref)
            .eq(self.variables.iter().map(|&index| self.tuple.get(index)))
    }
}

struct GroupIterator<'a, D: IncrementalQueryableDataset<'a>> {
    inner: InternalTupleDeltasIterator<'a, D::InternalTerm>,
    dataset: EvalDataset<'a, D>,
    tuple_size: usize,
    key_variables: Rc<[usize]>,
    accumulator_builders: Rc<[AccumulatorBuilder<'a, D::InternalTerm>]>,
    accumulator_variables: Rc<[usize]>,
    groups: HashMap<GroupKey<D::InternalTerm>, Group<'a, D::InternalTerm>, FxBuildHasher>,
    dirty_groups: FxHashSet<GroupKey<D::InternalTerm>>,
    buffered_results: VecDeque<StreamingItem<Delta<InternalTuple<D::InternalTerm>>>>,
    done: bool,
}

impl<'a, D: IncrementalQueryableDataset<'a>> GroupIterator<'a, D> {
    fn process_delta(
        &mut self,
        delta: Delta<InternalTuple<D::InternalTerm>>,
    ) -> Result<(), QueryEvaluationError> {
        let (kind, tuple) = delta.into_parts();
        let key = GroupKeyRef {
            tuple: &tuple,
            variables: &self.key_variables,
        };
        let (key, group) = self
            .groups
            .raw_entry_mut()
            .from_key(&key)
            .or_insert_with(|| {
                let key: GroupKey<_> = self
                    .key_variables
                    .iter()
                    .map(|&index| tuple.get(index).cloned())
                    .collect();
                (key, Group::new(&self.accumulator_builders))
            });
        // Keep track of how many rows there are for each group in case of deletions. A deletion of
        // a group should delete the final result but should not add a result of 0 (for example).
        update_count(&mut group.row_count, kind)?;
        for accumulator in &mut group.accumulators {
            accumulator.accumulate(&tuple, kind)?;
        }
        self.dirty_groups.insert(Rc::clone(key));
        Ok(())
    }

    fn flush(&mut self) -> Result<(), QueryEvaluationError> {
        for key in self.dirty_groups.drain() {
            let Some(group) = self.groups.get_mut(&key) else {
                return Err(QueryEvaluationError::Unexpected(Box::new(
                    std::io::Error::other("A dirty group is missing from incremental GROUP state"),
                )));
            };
            let result = if group.row_count > 0 || self.key_variables.is_empty() {
                let mut tuple = InternalTuple::with_capacity(self.tuple_size);
                for (variable, value) in self.key_variables.iter().zip(key.iter()) {
                    if let Some(value) = value {
                        tuple.set(*variable, value.clone());
                    }
                }
                for (accumulator, variable) in group
                    .accumulators
                    .iter_mut()
                    .zip(self.accumulator_variables.iter())
                {
                    if let Some(value) = accumulator.finish() {
                        tuple.set(*variable, self.dataset.internalize_expression_term(value)?);
                    }
                }
                Some(tuple)
            } else {
                None
            };
            if group.last_result != result {
                if let Some(previous) = group.last_result.take() {
                    self.buffered_results
                        .push_back(StreamingItem::Item(Delta::deletion(previous)));
                }
                if let Some(current) = &result {
                    self.buffered_results
                        .push_back(StreamingItem::Item(Delta::addition(current.clone())));
                }
                group.last_result = result;
            }
            if group.last_result.is_none() {
                self.groups.remove(&key);
            }
        }
        Ok(())
    }
}

impl<'a, D: IncrementalQueryableDataset<'a>> Iterator for GroupIterator<'a, D> {
    type Item = Result<StreamingItem<Delta<InternalTuple<D::InternalTerm>>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(result) = self.buffered_results.pop_front() {
                return Some(Ok(result));
            }
            if self.done {
                return None;
            }
            match self.inner.next() {
                Some(Ok(StreamingItem::Item(delta))) => {
                    if let Err(error) = self.process_delta(delta) {
                        return Some(Err(error));
                    }
                }
                Some(Err(error)) => return Some(Err(error)),
                // None or StreamingItem::Pending
                boundary => {
                    self.done = boundary.is_none();
                    if let Err(error) = self.flush() {
                        return Some(Err(error));
                    }
                    if !self.done {
                        self.buffered_results.push_back(StreamingItem::Pending);
                    }
                }
            }
        }
    }
}

type JoinInputItem<T> =
    Result<StreamingItem<(JoinSide, Delta<InternalTuple<T>>)>, QueryEvaluationError>;

struct JoinInputs<'a, T> {
    left: InternalTupleDeltasIterator<'a, T>,
    right: InternalTupleDeltasIterator<'a, T>,
    left_done: bool,
    right_done: bool,
    next_side: JoinSide,
    staged: Option<(JoinSide, Delta<InternalTuple<T>>)>,
    right_initialized: bool,
}

impl<'a, T> JoinInputs<'a, T> {
    fn new(
        left: InternalTupleDeltasIterator<'a, T>,
        right: InternalTupleDeltasIterator<'a, T>,
    ) -> Self {
        Self {
            left,
            right,
            left_done: false,
            right_done: false,
            next_side: JoinSide::Left,
            staged: None,
            right_initialized: false,
        }
    }

    fn poll_side(&mut self, side: JoinSide) -> Option<JoinInputItem<T>> {
        let (iter, done) = match side {
            JoinSide::Left => (&mut self.left, &mut self.left_done),
            JoinSide::Right => (&mut self.right, &mut self.right_done),
        };
        if *done {
            return None;
        }
        match iter.next() {
            Some(Ok(StreamingItem::Item(delta))) => Some(Ok(StreamingItem::Item((side, delta)))),
            Some(Ok(StreamingItem::Pending)) => Some(Ok(StreamingItem::Pending)),
            Some(Err(error)) => Some(Err(error)),
            None => {
                *done = true;
                None
            }
        }
    }

    fn next(&mut self, left_empty: bool, right_empty: bool) -> Option<JoinInputItem<T>> {
        if (self.left_done && left_empty)
            || (self.right_done && right_empty)
            || (self.left_done && self.right_done)
        {
            return None;
        }

        if let Some(side) = self.staged.as_ref().map(|(side, _)| *side) {
            // A tuple from the formerly empty side must see all earlier
            // changes on the deferred side before it can produce matches.
            match self.poll_side(side.other()) {
                Some(Ok(StreamingItem::Item(item))) => {
                    return Some(Ok(StreamingItem::Item(item)));
                }
                Some(Err(error)) => return Some(Err(error)),
                Some(Ok(StreamingItem::Pending)) | None => {
                    return Some(Ok(StreamingItem::Item(self.staged.take()?)));
                }
            }
        }

        if left_empty || right_empty {
            let side = if left_empty {
                JoinSide::Left
            } else {
                JoinSide::Right
            };
            match self.poll_side(side) {
                Some(Ok(StreamingItem::Item(item))) => {
                    self.staged = Some(item);
                    return self.next(left_empty, right_empty);
                }
                Some(other) => return Some(other),
                None => return None,
            }
        }

        self.next_ready()
    }

    fn next_left_preserving(&mut self) -> Option<JoinInputItem<T>> {
        // Read the right side up to its first Pending or end before polling the left side.
        // This avoids emitting unmatched left rows that the initial right rows would retract.
        if !self.right_initialized {
            match self.poll_side(JoinSide::Right) {
                Some(Ok(StreamingItem::Pending)) | None => self.right_initialized = true,
                item => return item,
            }
        }
        self.next_ready()
    }

    fn next_ready(&mut self) -> Option<JoinInputItem<T>> {
        let side = self.next_side;
        self.next_side = side.other();
        match self.poll_side(side) {
            Some(Ok(StreamingItem::Item(item))) => return Some(Ok(StreamingItem::Item(item))),
            Some(Err(error)) => return Some(Err(error)),
            Some(Ok(StreamingItem::Pending)) | None => {}
        }
        match self.poll_side(side.other()) {
            Some(Ok(StreamingItem::Item(item))) => Some(Ok(StreamingItem::Item(item))),
            Some(Err(error)) => Some(Err(error)),
            Some(Ok(StreamingItem::Pending)) | None if self.left_done && self.right_done => None,
            Some(Ok(StreamingItem::Pending)) | None => Some(Ok(StreamingItem::Pending)),
        }
    }
}

struct SymmetricHashJoinIterator<'a, T> {
    inputs: JoinInputs<'a, T>,
    left_values: InternalTupleSet<InternalTuple<T>>,
    right_values: InternalTupleSet<InternalTuple<T>>,
    buffered_results: Vec<Result<StreamingItem<Delta<InternalTuple<T>>>, QueryEvaluationError>>,
}

impl<T: Clone + Eq + Hash> Iterator for SymmetricHashJoinIterator<'_, T> {
    type Item = Result<StreamingItem<Delta<InternalTuple<T>>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(result) = self.buffered_results.pop() {
                return Some(result);
            }
            match self
                .inputs
                .next(self.left_values.len == 0, self.right_values.len == 0)?
            {
                Ok(StreamingItem::Item((side, delta))) => {
                    if let Err(error) = self.process_delta(side, delta) {
                        return Some(Err(error));
                    }
                }
                Ok(StreamingItem::Pending) => return Some(Ok(StreamingItem::Pending)),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

impl<T: Clone + Eq + Hash> SymmetricHashJoinIterator<'_, T> {
    fn process_delta(
        &mut self,
        side: JoinSide,
        delta: Delta<InternalTuple<T>>,
    ) -> Result<(), QueryEvaluationError> {
        let (values, other_values) = match side {
            JoinSide::Left => (&mut self.left_values, &self.right_values),
            JoinSide::Right => (&mut self.right_values, &self.left_values),
        };
        let key = values.tuple_key(delta.value());
        let kind = delta.kind();
        self.buffered_results.extend(
            other_values
                .get(key)
                .iter()
                .filter_map(|other| delta.value().combine_with(other))
                .map(move |joined| Ok(StreamingItem::Item(Delta::with_kind(kind, joined)))),
        );
        match delta {
            Delta::Addition(tuple) => values.insert(key, tuple),
            Delta::Deletion(tuple) if values.remove_one(key, |value| value == &tuple).is_none() => {
                return Err(non_existing_tuple_deleted());
            }
            Delta::Deletion(_) => {}
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum JoinSide {
    Left,
    Right,
}

impl JoinSide {
    fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

struct SymmetricNestedLoopJoinIterator<'a, T> {
    inputs: JoinInputs<'a, T>,
    left_values: Vec<InternalTuple<T>>,
    right_values: Vec<InternalTuple<T>>,
    buffered_results: Vec<Result<StreamingItem<Delta<InternalTuple<T>>>, QueryEvaluationError>>,
}

impl<T: Clone + Eq> SymmetricNestedLoopJoinIterator<'_, T> {
    fn process_delta(&mut self, side: JoinSide, delta: Delta<InternalTuple<T>>) {
        let (values, other_values) = match side {
            JoinSide::Left => (&mut self.left_values, &self.right_values),
            JoinSide::Right => (&mut self.right_values, &self.left_values),
        };
        let (kind, tuple) = delta.into_parts();
        let joined = |other: &InternalTuple<T>| match side {
            JoinSide::Left => tuple.combine_with(other),
            JoinSide::Right => other.combine_with(&tuple),
        };
        match kind {
            DeltaKind::Addition => {
                self.buffered_results.extend(
                    other_values
                        .iter()
                        .filter_map(joined)
                        .map(move |joined| Ok(StreamingItem::Item(Delta::with_kind(kind, joined)))),
                );
                values.push(tuple);
            }
            DeltaKind::Deletion => {
                if let Some(position) = values.iter().position(|value| value == &tuple) {
                    values.swap_remove(position);
                    self.buffered_results
                        .extend(other_values.iter().filter_map(joined).map(move |joined| {
                            Ok(StreamingItem::Item(Delta::with_kind(kind, joined)))
                        }));
                }
            }
        }
    }
}

impl<T: Clone + Eq> Iterator for SymmetricNestedLoopJoinIterator<'_, T> {
    type Item = Result<StreamingItem<Delta<InternalTuple<T>>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(result) = self.buffered_results.pop() {
                return Some(result);
            }
            match self
                .inputs
                .next(self.left_values.is_empty(), self.right_values.is_empty())?
            {
                Ok(StreamingItem::Item((side, delta))) => self.process_delta(side, delta),
                Ok(StreamingItem::Pending) => return Some(Ok(StreamingItem::Pending)),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

struct MinusIterator<'a, T> {
    inputs: JoinInputs<'a, T>,
    left_values: InternalTupleSet<(InternalTuple<T>, usize)>,
    right_values: InternalTupleSet<InternalTuple<T>>,
    // Each input delta produces only additions or only deletions, so pop order is immaterial.
    buffered_results: Vec<Delta<InternalTuple<T>>>,
}

impl<T: Clone + Eq + Hash> Iterator for MinusIterator<'_, T> {
    type Item = Result<StreamingItem<Delta<InternalTuple<T>>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(delta) = self.buffered_results.pop() {
                return Some(Ok(StreamingItem::Item(delta)));
            }
            match self.inputs.next_left_preserving()? {
                Ok(StreamingItem::Item((side, delta))) => {
                    if let Err(error) = self.process_delta(side, delta) {
                        return Some(Err(error));
                    }
                }
                Ok(StreamingItem::Pending) => return Some(Ok(StreamingItem::Pending)),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

impl<T: Clone + Eq + Hash> MinusIterator<'_, T> {
    fn process_delta(
        &mut self,
        side: JoinSide,
        delta: Delta<InternalTuple<T>>,
    ) -> Result<(), QueryEvaluationError> {
        let key = self.left_values.tuple_key(delta.value());
        match (side, delta) {
            (JoinSide::Left, Delta::Addition(left)) => {
                let matches = self
                    .right_values
                    .get(key)
                    .iter()
                    .filter(|right| are_compatible_and_not_disjointed(&left, right))
                    .count();
                if matches == 0 {
                    self.buffered_results.push(Delta::addition(left.clone()));
                }
                self.left_values.insert(key, (left, matches));
            }
            (JoinSide::Left, Delta::Deletion(left)) => {
                let (_, matches) = self
                    .left_values
                    .remove_one(key, |(tuple, _)| tuple == &left)
                    .ok_or_else(non_existing_tuple_deleted)?;
                if matches == 0 {
                    self.buffered_results.push(Delta::deletion(left));
                }
            }
            (JoinSide::Right, Delta::Addition(right)) => {
                for (left, matches) in self.left_values.get_mut(key) {
                    if are_compatible_and_not_disjointed(left, &right) {
                        if *matches == 0 {
                            self.buffered_results.push(Delta::deletion(left.clone()));
                        }
                        *matches += 1;
                    }
                }
                self.right_values.insert(key, right);
            }
            (JoinSide::Right, Delta::Deletion(right)) => {
                self.right_values
                    .remove_one(key, |tuple| tuple == &right)
                    .ok_or_else(non_existing_tuple_deleted)?;
                for (left, matches) in self.left_values.get_mut(key) {
                    if are_compatible_and_not_disjointed(left, &right) {
                        *matches -= 1;
                        if *matches == 0 {
                            self.buffered_results.push(Delta::addition(left.clone()));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

struct SymmetricHashLeftJoinIterator<'a, T> {
    inputs: JoinInputs<'a, T>,
    expression: InternalBooleanExpressionEvaluator<'a, T>,
    left_values: InternalTupleSet<(InternalTuple<T>, usize)>,
    right_values: InternalTupleSet<InternalTuple<T>>,
    buffered_results: VecDeque<Delta<InternalTuple<T>>>,
}

impl<T: Clone + Eq + Hash> Iterator for SymmetricHashLeftJoinIterator<'_, T> {
    type Item = Result<StreamingItem<Delta<InternalTuple<T>>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(delta) = self.buffered_results.pop_front() {
                return Some(Ok(StreamingItem::Item(delta)));
            }
            match self.inputs.next_left_preserving()? {
                Ok(StreamingItem::Item((side, delta))) => {
                    if let Err(error) = self.process_delta(side, delta) {
                        return Some(Err(error));
                    }
                }
                Ok(StreamingItem::Pending) => return Some(Ok(StreamingItem::Pending)),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

impl<T: Clone + Eq + Hash> SymmetricHashLeftJoinIterator<'_, T> {
    fn process_delta(
        &mut self,
        side: JoinSide,
        delta: Delta<InternalTuple<T>>,
    ) -> Result<(), QueryEvaluationError> {
        let key = self.left_values.tuple_key(delta.value());
        match (side, delta) {
            (JoinSide::Left, Delta::Addition(left)) => {
                let matches = self.emit_matches_for_left(key, &left, DeltaKind::Addition)?;
                if matches == 0 {
                    self.buffered_results
                        .push_back(Delta::addition(left.clone()));
                }
                self.left_values.insert(key, (left, matches));
            }
            (JoinSide::Left, Delta::Deletion(left)) => {
                let (_, matches) = self
                    .left_values
                    .remove_one(key, |(tuple, _)| tuple == &left)
                    .ok_or_else(non_existing_tuple_deleted)?;
                if matches == 0 {
                    self.buffered_results.push_back(Delta::deletion(left));
                } else {
                    self.emit_matches_for_left(key, &left, DeltaKind::Deletion)?;
                }
            }
            (JoinSide::Right, Delta::Addition(right)) => {
                for (left, matches) in self.left_values.get_mut(key) {
                    if let Some(joined) = Self::join_if_matches(&self.expression, left, &right)? {
                        let first_match = *matches == 0;
                        *matches += 1;
                        if first_match {
                            // The first match can produce exactly the existing unmatched row.
                            if joined == *left {
                                continue;
                            }
                            self.buffered_results
                                .push_back(Delta::deletion(left.clone()));
                        }
                        self.buffered_results.push_back(Delta::addition(joined));
                    }
                }
                self.right_values.insert(key, right);
            }
            (JoinSide::Right, Delta::Deletion(right)) => {
                self.right_values
                    .remove_one(key, |tuple| tuple == &right)
                    .ok_or_else(non_existing_tuple_deleted)?;
                for (left, matches) in self.left_values.get_mut(key) {
                    if let Some(joined) = Self::join_if_matches(&self.expression, left, &right)? {
                        *matches = matches
                            .checked_sub(1)
                            .ok_or_else(non_existing_tuple_deleted)?;
                        if *matches == 0 && joined == *left {
                            continue;
                        }
                        self.buffered_results.push_back(Delta::deletion(joined));
                        if *matches == 0 {
                            self.buffered_results
                                .push_back(Delta::addition(left.clone()));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn emit_matches_for_left(
        &mut self,
        key: u64,
        left: &InternalTuple<T>,
        kind: DeltaKind,
    ) -> Result<usize, QueryEvaluationError> {
        let mut matches = 0;
        for right in self.right_values.get(key) {
            if let Some(joined) = Self::join_if_matches(&self.expression, left, right)? {
                self.buffered_results
                    .push_back(Delta::with_kind(kind, joined));
                matches += 1;
            }
        }
        Ok(matches)
    }

    fn join_if_matches(
        expression: &InternalBooleanExpressionEvaluator<'_, T>,
        left: &InternalTuple<T>,
        right: &InternalTuple<T>,
    ) -> Result<Option<InternalTuple<T>>, QueryEvaluationError> {
        let Some(joined) = left.combine_with(right) else {
            return Ok(None);
        };
        Ok((expression(&joined)? == Some(true)).then_some(joined))
    }
}

struct InternalTupleSet<V> {
    key: Vec<usize>,
    map: FxHashMap<u64, Vec<V>>,
    len: usize,
}

impl<V> InternalTupleSet<V> {
    fn new(key: Vec<usize>) -> Self {
        Self {
            key,
            map: FxHashMap::default(),
            len: 0,
        }
    }
    fn reserve(&mut self, additional: usize) {
        self.map.reserve(additional);
    }

    fn insert(&mut self, key: u64, value: V) {
        self.map.entry(key).or_default().push(value);
        self.len += 1;
    }

    fn get(&self, key: u64) -> &[V] {
        self.map.get(&key).map_or(&[], |v| v)
    }

    fn get_mut(&mut self, key: u64) -> &mut [V] {
        self.map
            .get_mut(&key)
            .map(Vec::as_mut_slice)
            .unwrap_or_default()
    }

    fn tuple_key<T: Hash>(&self, tuple: &InternalTuple<T>) -> u64 {
        tuple.hash_key(&self.key)
    }

    fn remove_one(&mut self, key: u64, matches: impl FnMut(&V) -> bool) -> Option<V> {
        let values = self.map.get_mut(&key)?;
        let position = values.iter().position(matches)?;
        let value = values.swap_remove(position);
        self.len -= 1;
        if values.is_empty() {
            self.map.remove(&key);
        }
        Some(value)
    }
}

struct StatsDeltaIterator<'a, T> {
    inner: InternalTupleDeltasIterator<'a, T>,
    stats: Rc<EvalNodeWithStats>,
}

impl<T> Iterator for StatsDeltaIterator<'_, T> {
    type Item = Result<StreamingItem<Delta<InternalTuple<T>>>, QueryEvaluationError>;

    fn next(&mut self) -> Option<Self::Item> {
        let start = Timer::now();
        let result = self.inner.next();
        let duration = start.elapsed()?;
        self.stats.exec_duration.set(
            self.stats
                .exec_duration
                .get()
                .and_then(|d| d.checked_add(duration)),
        );
        if let Some(Ok(StreamingItem::Item(_))) = &result {
            self.stats.exec_count.set(self.stats.exec_count.get() + 1);
        }
        result
    }
}

fn unsupported_incremental_pattern(pattern: &QueryExpression) -> QueryEvaluationError {
    QueryEvaluationError::Unexpected(Box::new(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        format!("incremental SELECT core does not support {pattern:?} yet"),
    )))
}

fn non_existing_tuple_deleted() -> QueryEvaluationError {
    QueryEvaluationError::Unexpected(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        "A tuple was deleted before it was added",
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueryDatasetSpecification;
    use oxrdf::{Dataset, Literal};

    #[test]
    fn group_updates_reuse_stored_keys() -> Result<(), QueryEvaluationError> {
        let dataset = Dataset::new();
        for variables in [vec![], vec![2], vec![2, 0], vec![0, 2]] {
            let mut iter = GroupIterator {
                inner: Box::new(empty()),
                dataset: EvalDataset::new(
                    &dataset,
                    QueryDatasetSpecification::new(),
                    CancellationToken::new(),
                )?,
                tuple_size: 3,
                key_variables: variables.into(),
                accumulator_builders: Rc::from([]),
                accumulator_variables: Rc::from([]),
                groups: HashMap::default(),
                dirty_groups: FxHashSet::default(),
                buffered_results: VecDeque::new(),
                done: false,
            };
            // Populate enough groups to exercise lookup after the map grows.
            for value in 0..32 {
                let mut tuple = InternalTuple::with_capacity(3);
                tuple.set(2, Literal::from(value).into());
                iter.process_delta(Delta::addition(tuple))?;
            }
            for value in 0..32 {
                let mut tuple = InternalTuple::with_capacity(3);
                tuple.set(2, Literal::from(value).into());
                let (key, group) = iter
                    .groups
                    .get_key_value(&GroupKeyRef {
                        tuple: &tuple,
                        variables: &iter.key_variables,
                    })
                    .unwrap();
                let key = Rc::clone(key);
                let row_count = group.row_count;
                for kind in [DeltaKind::Addition, DeltaKind::Deletion] {
                    iter.dirty_groups.clear();
                    iter.process_delta(Delta::with_kind(kind, tuple.clone()))?;
                    assert!(Rc::ptr_eq(iter.dirty_groups.get(&key).unwrap(), &key));
                }
                assert_eq!(iter.groups.get(&key).unwrap().row_count, row_count);
            }
        }
        Ok(())
    }
}
