package sqala.static.dsl.statement.query

import sqala.ast.limit.SqlFetchMode
import sqala.ir.IrQuery
import sqala.static.dsl.*

/**
 * A query produced by set operations (`union`, `except`, `intersect`).
 */
sealed class SetQuery[T, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Set
)(using
    override private[sqala] val qc: QueryContext[L]
) extends Query[T, OKS, L, S](params, tree):
    override def drop(n: Int): SetQuery[T, OKS, L, S] =
        SetQuery(params, tree.copy(limit = addOffset(tree.limit, n)))

    override def take(n: Int)(using
        s: TakeSize[n.type, S]
    ): SetQuery[T, OKS, L, s.R] =
        SetQuery(params, tree.copy(limit = minFetch(tree.limit, n, SqlFetchMode.Only)))

/**
 * A set-operation query before `sortBy`.
 */
final class PlainSetQuery[T, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Set
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SetQuery[T, OKS, L, S](params, tree):
    /**
     * Adds an `ORDER BY` clause. Sort expressions default to `ASC` unless
     * `.desc` or other ordering is specified.
     *
     * {{{
     * q1.union(q2).sortBy(c => c.name.desc)
     * }}}
     */
    def sortBy[SS](f: QueryContext[L] ?=> T => SS)(using
        a: AsSetSort[SS, L]
    ): PlainSortedSetQuery[T, OKS, L, S] =
        val sort = a.asSorts(f(params))
        PlainSortedSetQuery(
            params,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

/**
 * A sorted set-operation query, enabling `takeWithTies` in addition to
 * all `Query` operations.
 */
sealed class SortedSetQuery[T, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Set
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SetQuery[T, OKS, L, S](params, tree):
    override def drop(n: Int): SortedSetQuery[T, OKS, L, S] =
        SortedSetQuery(params, tree.copy(limit = addOffset(tree.limit, n)))

    /**
     * Limits the result to at most `n` rows, including rows tied with
     * the last row's sort key. Maps to `FETCH NEXT n ROWS WITH TIES`.
     * A following `take` keeps the smaller row count.
     *
     * {{{
     * q1.union(q2).sortBy(c => c.name).takeWithTies(5)
     * }}}
     */
    def takeWithTies(n: Int): SetQuery[T, OKS, L, ManyRows] =
        SetQuery(params, tree.copy(limit = minFetch(tree.limit, n, SqlFetchMode.WithTies)))

/**
 * A sorted set-operation query after `sortBy`.
 */
final class PlainSortedSetQuery[T, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Set
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SortedSetQuery[T, OKS, L, S](params, tree):
    /**
     * Adds an `ORDER BY` clause. Sort expressions default to `ASC` unless
     * `.desc` or other ordering is specified. Multiple calls accumulate.
     *
     * {{{
     * q1.union(q2).sortBy(c => c.name).sortBy(c => c.id.desc)
     * }}}
     */
    def sortBy[SS](f: QueryContext[L] ?=> T => SS)(using
        a: AsSetSort[SS, L]
    ): PlainSortedSetQuery[T, OKS, L, S] =
        val sort = a.asSorts(f(params))
        PlainSortedSetQuery(
            params,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )