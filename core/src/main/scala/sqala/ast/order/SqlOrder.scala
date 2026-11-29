package sqala.ast.order

import sqala.ast.expr.SqlExpr

/**
 * An `ORDER BY` item.
 */
enum SqlOrderingItem:
    /**
     * An expression ordering item.
     *
     * Renders as `expr [ASC|DESC] [NULLS FIRST|NULLS LAST]`.
     */
    case Expr(
        expr: SqlExpr,
        ordering: Option[SqlOrdering],
        nullsOrdering: Option[SqlNullsOrdering]
    )

    /**
     * A path order item for within-match aggregates.
     *
     * Renders as `PATH ORDER [ASC|DESC]`.
     */
    case PathOrder(ordering: Option[SqlOrdering])

/**
 * Sort direction.
 */
enum SqlOrdering:
    /**
     * Ascending order.
     *
     * Renders as `ASC`.
     */
    case Asc

    /**
     * Descending order.
     *
     * Renders as `DESC`.
     */
    case Desc

/**
 * Nulls ordering option.
 */
enum SqlNullsOrdering:
    /**
     * Nulls first.
     *
     * Renders as `NULLS FIRST`.
     */
    case First

    /**
     * Nulls last.
     *
     * Renders as `NULLS LAST`.
     */
    case Last