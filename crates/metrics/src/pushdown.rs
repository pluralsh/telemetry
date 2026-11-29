//! Choosing the parts of a PromQL query that shards can evaluate alone.
//!
//! A shard holds every sample of the series placed on it, so work that is
//! done per series is exact where the series is stored, and aggregations
//! that can be combined from partial results can be computed on each shard
//! and merged. [`plan`] finds the largest such subtrees: an aggregation on
//! the explicit support list over per-series operations only. Each becomes
//! a [`Fragment`] of queries every shard evaluates, and is replaced in the
//! coordinator's query by selectors named `__pushdown_<index>` that stand
//! for the partials, with the same aggregation re-applied over them.
//! Anything off the support list is left for the coordinator to evaluate
//! over raw samples, as without pushdown.
//!
//! | Aggregation   | Each shard returns                           | Coordinator combines            |
//! |---------------|----------------------------------------------|---------------------------------|
//! | min, max, group | the same aggregation                       | the same again                  |
//! | sum           | sum, mixed groups, residual, max, min        | sum, less mixed groups          |
//! | count         | count                                        | sum                             |
//! | avg           | sum, count, mixed groups, residual, max, min | sum ÷ sum, less mixed groups    |
//! | topk, bottomk | its local top k                              | the top k of those              |
//!
//! A shard's compensated (Kahan) sum loses its compensation when it is
//! rounded to one `f64`, so adding rounded partials can differ from a sum
//! over every series: in the last bits usually, but entirely when large
//! values cancel across shards (`1e308` on one, `-1e308` on another). Each
//! shard therefore also returns the rounding residual of its sum
//! ([`Pushdown::residuals`]), which the coordinator adds into the same sum.
//! Where an input's magnitude reaches [`HUGE`], a running sum can overflow
//! depending on the order series are added in, and `avg` switches to an
//! incremental mean: guard queries ([`Pushdown::guards`], the largest and
//! smallest input) find such inputs, and the query is then evaluated over
//! raw samples instead.
//!
//! `sum` and `avg` return nothing for a group that mixes floats and native
//! histograms. A shard that sees such a group alone reports it as "mixed"
//! (`count unless sum`), so the coordinator drops the group too instead of
//! combining the other shards' partials. `stddev` and `stdvar` are not
//! pushed down: combining them from sums of squares loses all precision
//! when a group's mean is large next to its spread.
//!
//! Every query text built here is parsed back and compared with what it was
//! printed from, so a construct the parser does not print faithfully (such
//! as a string escape) is never pushed down.

use promql_parser::parser::{self, Expr, LabelModifier};

use crate::promql::plan::pushdown_selector_name;

/// Smallest input magnitude for which a sum is evaluated over raw samples:
/// below it, fewer than 2^23 inputs cannot overflow whatever their order.
pub const HUGE: f64 = 1e301;

/// What shards evaluate for one pushed-down aggregation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fragment {
    /// Index of this fragment's first partial; its queries' partials are
    /// `first_index..first_index + queries.len()`.
    pub first_index: usize,
    /// Queries each shard evaluates over the whole step grid.
    pub queries: Vec<String>,
    /// `(residual, sum)` partial indices: `residual` is evaluated as the
    /// rounding residual of `sum`'s query, and its series are added into
    /// `sum`'s.
    pub residuals: Vec<(usize, usize)>,
    /// Partial indices where any sample of magnitude [`HUGE`] or more means
    /// the query is evaluated over raw samples instead.
    pub guards: Vec<usize>,
}

/// A query with its pushed-down parts replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pushdown {
    /// The coordinator's query, over `__pushdown_<index>` selectors.
    pub query: String,
    pub fragments: Vec<Fragment>,
}

impl Pushdown {
    /// Every partial's shard query, in index order.
    pub fn queries(&self) -> Vec<&str> {
        self.fragments
            .iter()
            .flat_map(|fragment| fragment.queries.iter().map(String::as_str))
            .collect()
    }

    /// Every fragment's `(residual, sum)` partial indices.
    pub fn residuals(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.fragments
            .iter()
            .flat_map(|fragment| fragment.residuals.iter().copied())
    }

    /// Every fragment's guard partial indices.
    pub fn guards(&self) -> impl Iterator<Item = usize> + '_ {
        self.fragments
            .iter()
            .flat_map(|fragment| fragment.guards.iter().copied())
    }
}

/// Functions that map each input series to an output series on its own,
/// reading only that series' samples.
const PER_SERIES_FUNCTIONS: &[&str] = &[
    "rate",
    "irate",
    "increase",
    "delta",
    "idelta",
    "resets",
    "changes",
    "deriv",
    "predict_linear",
    "avg_over_time",
    "min_over_time",
    "max_over_time",
    "sum_over_time",
    "count_over_time",
    "last_over_time",
    "present_over_time",
    "stddev_over_time",
    "stdvar_over_time",
    "quantile_over_time",
    "abs",
    "ceil",
    "floor",
    "round",
    "exp",
    "ln",
    "log2",
    "log10",
    "sqrt",
    "sign",
    "clamp",
    "clamp_min",
    "clamp_max",
    "deg",
    "rad",
    "sin",
    "cos",
    "tan",
    "asin",
    "acos",
    "atan",
    "sinh",
    "cosh",
    "tanh",
    "asinh",
    "acosh",
    "atanh",
    "label_replace",
    "label_join",
];

/// Plans pushdown for `query`, or `None` when nothing can be pushed down or
/// the query uses `@`, whose start/end pinning depends on the whole query's
/// range.
pub fn plan(query: &str) -> Option<Pushdown> {
    let mut expr = parser::parse(query).ok()?;
    if uses_at(&expr) {
        return None;
    }
    let mut fragments = Vec::new();
    let mut next_index = 0;
    rewrite(&mut expr, &mut fragments, &mut next_index);
    if fragments.is_empty() {
        return None;
    }
    let query = reprinted(&expr)?;
    Some(Pushdown { query, fragments })
}

/// `expr` as query text, or `None` when that text does not parse back to
/// `expr`.
fn reprinted(expr: &Expr) -> Option<String> {
    let text = expr.to_string();
    (parser::parse(&text).ok()? == *expr).then_some(text)
}

fn rewrite(expr: &mut Expr, fragments: &mut Vec<Fragment>, next_index: &mut usize) {
    if let Expr::Aggregate(aggregate) = expr
        && let Some(Split {
            queries,
            combine,
            residuals,
            guards,
        }) = split_aggregate(aggregate)
    {
        let first_index = *next_index;
        *next_index += queries.len();
        let text = combine(first_index);
        if let Ok(replacement) = parser::parse(&text)
            && queries.iter().all(|query| parser::parse(query).is_ok())
        {
            fragments.push(Fragment {
                first_index,
                queries,
                residuals: residuals
                    .into_iter()
                    .map(|(residual, sum)| (first_index + residual, first_index + sum))
                    .collect(),
                guards: guards.into_iter().map(|g| first_index + g).collect(),
            });
            *expr = Expr::Paren(parser::ParenExpr {
                expr: Box::new(replacement),
            });
            return;
        }
        *next_index = first_index;
    }
    match expr {
        Expr::Aggregate(aggregate) => {
            rewrite(&mut aggregate.expr, fragments, next_index);
            if let Some(param) = &mut aggregate.param {
                rewrite(param, fragments, next_index);
            }
        }
        Expr::Unary(unary) => rewrite(&mut unary.expr, fragments, next_index),
        Expr::Binary(binary) => {
            rewrite(&mut binary.lhs, fragments, next_index);
            rewrite(&mut binary.rhs, fragments, next_index);
        }
        Expr::Paren(paren) => rewrite(&mut paren.expr, fragments, next_index),
        Expr::Call(call) => {
            for arg in &mut call.args.args {
                rewrite(arg, fragments, next_index);
            }
        }
        // A subquery's inner grid is its own: never cut inside it.
        Expr::Subquery(_)
        | Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::VectorSelector(_)
        | Expr::MatrixSelector(_)
        | Expr::Extension(_) => {}
    }
}

type Combine = Box<dyn Fn(usize) -> String>;

/// One aggregation's shard queries and the coordinator's replacement text
/// given the index of the first partial; `residuals` and `guards` index
/// `queries`, as [`Fragment`]'s do the partials.
struct Split {
    queries: Vec<String>,
    combine: Combine,
    residuals: Vec<(usize, usize)>,
    guards: Vec<usize>,
}

impl Split {
    fn plain(queries: Vec<String>, combine: Combine) -> Self {
        Self {
            queries,
            combine,
            residuals: Vec::new(),
            guards: Vec::new(),
        }
    }
}

/// The queries shards evaluate for `aggregate`.
fn split_aggregate(aggregate: &parser::AggregateExpr) -> Option<Split> {
    if !per_series(&aggregate.expr) || !has_selector(&aggregate.expr) {
        return None;
    }
    let op = aggregate.op.to_string();
    let grouping = grouping(aggregate.modifier.as_ref())?;
    let inner = reprinted(&aggregate.expr)?;
    let pd = |index: usize| pushdown_selector_name(index);
    match op.as_str() {
        "min" | "max" | "group" => {
            if aggregate.param.is_some() {
                return None;
            }
            let queries = vec![format!("{op}{grouping}({inner})")];
            Some(Split::plain(
                queries,
                Box::new(move |first| format!("{op}{grouping}({})", pd(first))),
            ))
        }
        "sum" => {
            if aggregate.param.is_some() {
                return None;
            }
            let sum = format!("sum{grouping}({inner})");
            let [max, min] = guards(&inner);
            let queries = vec![sum.clone(), mixed(&grouping, &inner), sum, max, min];
            Some(Split {
                queries,
                combine: Box::new(move |first| {
                    format!(
                        "sum{grouping}({}) unless sum{grouping}({})",
                        pd(first),
                        pd(first + 1)
                    )
                }),
                residuals: vec![(2, 0)],
                guards: vec![3, 4],
            })
        }
        "count" => {
            if aggregate.param.is_some() {
                return None;
            }
            let queries = vec![format!("count{grouping}({inner})")];
            Some(Split::plain(
                queries,
                Box::new(move |first| format!("sum{grouping}({})", pd(first))),
            ))
        }
        "avg" => {
            // Division drops the metric name, which `avg by (__name__)`
            // keeps.
            if aggregate.param.is_some() || keeps_name(aggregate.modifier.as_ref()) {
                return None;
            }
            let sum = format!("sum{grouping}({inner})");
            let [max, min] = guards(&inner);
            let queries = vec![
                sum.clone(),
                format!("count{grouping}({inner})"),
                mixed(&grouping, &inner),
                sum,
                max,
                min,
            ];
            Some(Split {
                queries,
                combine: Box::new(move |first| {
                    format!(
                        "(sum{grouping}({}) / sum{grouping}({})) unless sum{grouping}({})",
                        pd(first),
                        pd(first + 1),
                        pd(first + 2)
                    )
                }),
                residuals: vec![(3, 0)],
                guards: vec![4, 5],
            })
        }
        "topk" | "bottomk" => {
            let param = aggregate.param.as_deref()?;
            let Expr::NumberLiteral(k) = unparen(param) else {
                return None;
            };
            let k = k.val;
            let queries = vec![format!("{op}{grouping}({k}, {inner})")];
            Some(Split::plain(
                queries,
                Box::new(move |first| format!("{op}{grouping}({k}, {})", pd(first))),
            ))
        }
        _ => None,
    }
}

/// The groups a shard sees but `sum` drops, because they mix floats and
/// native histograms there.
fn mixed(grouping: &str, inner: &str) -> String {
    format!("count{grouping}({inner}) unless sum{grouping}({inner})")
}

/// The largest and smallest input: a sample of either whose magnitude
/// reaches [`HUGE`] sends the query down the raw path. Aggregations, unlike
/// `abs` or a comparison, never fail on inputs that differ only by name.
fn guards(inner: &str) -> [String; 2] {
    [format!("max({inner})"), format!("min({inner})")]
}

/// The ` by (...)`/` without (...)` clause, or `None` when a label needs
/// quoting, which the combine text would not survive.
fn grouping(modifier: Option<&LabelModifier>) -> Option<String> {
    let list = |labels: &promql_parser::label::Labels| {
        labels
            .labels
            .iter()
            .all(|label| is_identifier(label))
            .then(|| labels.labels.join(", "))
    };
    Some(match modifier {
        None => String::new(),
        Some(LabelModifier::Include(labels)) => format!(" by ({})", list(labels)?),
        Some(LabelModifier::Exclude(labels)) => format!(" without ({})", list(labels)?),
    })
}

fn is_identifier(label: &str) -> bool {
    let mut chars = label.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn keeps_name(modifier: Option<&LabelModifier>) -> bool {
    matches!(modifier, Some(LabelModifier::Include(labels)) if labels.labels.iter().any(|label| label == "__name__"))
}

fn unparen(expr: &Expr) -> &Expr {
    match expr {
        Expr::Paren(paren) => unparen(&paren.expr),
        other => other,
    }
}

/// Whether `expr` maps each series to an output series on its own.
fn per_series(expr: &Expr) -> bool {
    match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => true,
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) => true,
        Expr::Paren(paren) => per_series(&paren.expr),
        Expr::Unary(unary) => per_series(&unary.expr),
        Expr::Call(call) => {
            PER_SERIES_FUNCTIONS.contains(&call.func.name)
                && call.args.args.iter().all(|arg| per_series(arg))
        }
        Expr::Binary(binary) => {
            // One side must be a scalar literal: vector/vector matching can
            // pair series that live on different shards.
            !binary.op.is_set_operator()
                && per_series(&binary.lhs)
                && per_series(&binary.rhs)
                && (is_number(&binary.lhs) != is_number(&binary.rhs))
        }
        Expr::Aggregate(_) | Expr::Subquery(_) | Expr::Extension(_) => false,
    }
}

fn is_number(expr: &Expr) -> bool {
    match expr {
        Expr::NumberLiteral(_) => true,
        Expr::Paren(paren) => is_number(&paren.expr),
        Expr::Unary(unary) => is_number(&unary.expr),
        _ => false,
    }
}

fn has_selector(expr: &Expr) -> bool {
    match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => true,
        Expr::Paren(paren) => has_selector(&paren.expr),
        Expr::Unary(unary) => has_selector(&unary.expr),
        Expr::Call(call) => call.args.args.iter().any(|arg| has_selector(arg)),
        Expr::Binary(binary) => has_selector(&binary.lhs) || has_selector(&binary.rhs),
        _ => false,
    }
}

fn uses_at(expr: &Expr) -> bool {
    match expr {
        Expr::VectorSelector(vs) => vs.at.is_some(),
        Expr::MatrixSelector(ms) => ms.vs.at.is_some(),
        Expr::Subquery(sq) => sq.at.is_some() || uses_at(&sq.expr),
        Expr::Paren(paren) => uses_at(&paren.expr),
        Expr::Unary(unary) => uses_at(&unary.expr),
        Expr::Call(call) => call.args.args.iter().any(|arg| uses_at(arg)),
        Expr::Binary(binary) => uses_at(&binary.lhs) || uses_at(&binary.rhs),
        Expr::Aggregate(aggregate) => {
            uses_at(&aggregate.expr) || aggregate.param.as_deref().is_some_and(uses_at)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pushed(query: &str) -> Pushdown {
        plan(query).unwrap_or_else(|| panic!("{query} should push down"))
    }

    #[test]
    fn sum_of_rates_is_pushed_and_reapplied() {
        let plan = pushed("sum by (job) (rate(http_requests_total[5m]))");
        assert_eq!(
            plan.queries()[0],
            "sum by (job)(rate(http_requests_total[5m]))"
        );
        assert!(plan.query.contains("__pushdown_0"), "{}", plan.query);
        assert!(plan.query.contains("sum by (job)"), "{}", plan.query);
    }

    #[test]
    fn binary_operands_are_pushed_separately() {
        let plan = pushed("sum(rate(a[1m])) / sum(rate(b[1m]))");
        assert_eq!(plan.fragments.len(), 2);
        let queries = plan.queries();
        assert_eq!(
            (queries[0], queries[5]),
            ("sum(rate(a[1m]))", "sum(rate(b[1m]))")
        );
        assert!(plan.query.contains("__pushdown_0"));
        assert!(plan.query.contains("__pushdown_5"));
        assert_eq!(plan.residuals().collect::<Vec<_>>(), vec![(2, 0), (7, 5)]);
        assert_eq!(plan.guards().collect::<Vec<_>>(), vec![3, 4, 8, 9]);
    }

    #[test]
    fn sum_and_avg_report_mixed_groups() {
        let plan = pushed("sum by (a) (x)");
        assert_eq!(
            plan.queries(),
            vec![
                "sum by (a)(x)",
                "count by (a)(x) unless sum by (a)(x)",
                "sum by (a)(x)",
                "max(x)",
                "min(x)",
            ]
        );
        assert_eq!(plan.residuals().collect::<Vec<_>>(), vec![(2, 0)]);
        assert_eq!(plan.guards().collect::<Vec<_>>(), vec![3, 4]);
        let plan = pushed("avg(x)");
        assert_eq!(plan.queries().len(), 6);
        assert_eq!(plan.residuals().collect::<Vec<_>>(), vec![(3, 0)]);
        assert_eq!(plan.guards().collect::<Vec<_>>(), vec![4, 5]);
        assert_eq!(pushed("max(x)").residuals().count(), 0);
        assert_eq!(pushed("count without (a) (x)").queries().len(), 1);
    }

    #[test]
    fn unfaithfully_printed_queries_are_left_alone() {
        // The parser prints string values without re-escaping them.
        for query in [
            r#"sum(rate(x{path=~"\\d+"}[5m]))"#,
            r#"sum(x{a="\\n"})"#,
            r#"sum by ("service.name") (x)"#,
        ] {
            assert!(plan(query).is_none(), "{query}");
        }
        assert!(plan(r#"sum(x{a="plain"})"#).is_some());
    }

    #[test]
    fn topk_needs_a_literal_k() {
        assert_eq!(pushed("topk(3, rate(x[1m]))").queries().len(), 1);
        assert!(plan("topk(scalar(y), x)").is_none());
    }

    #[test]
    fn outside_the_support_list_is_left_alone() {
        for query in [
            "x",
            "rate(x[5m])",
            "quantile(0.9, x)",
            "count_values(\"v\", x)",
            "sum(x @ 100)",
            "sum(x) @ 100",
            "sum(a + b)",
            "sum(a and b)",
            "sum(timestamp(x))",
            "sum(absent(x))",
            "sum(max_over_time(rate(x[1m])[10m:1m]))",
            "sum(histogram_quantile(0.9, x))",
            "stddev(x)",
            "stdvar by (a) (x)",
            "avg by (__name__) (x)",
        ] {
            assert!(plan(query).is_none(), "{query}");
        }
    }

    #[test]
    fn nests_around_unsupported_operators() {
        // The vector/vector sum cannot be pushed, but its aggregated
        // operands can.
        let plan = pushed("sum(sum by (a) (x) + sum by (a) (y))");
        assert_eq!(plan.fragments.len(), 2);
        let plan = pushed("histogram_quantile(0.9, sum by (le) (rate(b[5m])))");
        assert_eq!(plan.fragments.len(), 1);
        assert!(plan.query.starts_with("histogram_quantile"));
    }
}
