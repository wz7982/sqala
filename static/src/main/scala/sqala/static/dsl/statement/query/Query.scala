package sqala.static.dsl.statement.query

import sqala.ast.expr.{SqlBinaryOperator, SqlExpr}
import sqala.ast.limit.{SqlFetchMode, SqlFetchUnit}
import sqala.ast.quantifier.SqlQuantifier
import sqala.ast.statement.*
import sqala.ir.*
import sqala.dialect.Dialect
import sqala.static.dsl.*
import sqala.util.{NonEmptyList, queryToString}

import scala.compiletime.ops.int.-

/**
 * A typed SQL query, the base type for all query operations in the DSL.
 */
abstract class Query[T, OKS <: Tuple, L <: Int, S <: QuerySize](
    private[sqala] val params: T,
    private[sqala] val tree: IrQuery
)(using
    private[sqala] val qc: QueryContext[L]
):
    /**
     * Generates the SQL string for the given dialect.
     *
     * `standardEscapeStrings` controls string literal escaping: `true` treats
     * backslashes literally (standard behavior, e.g. PostgreSQL, Oracle);
     * `false` uses backslashes as escape characters (e.g. MySQL).
     *
     * {{{
     * val sql = q.sql(PostgresqlDialect, true)
     * }}}
     */
    def sql(dialect: Dialect, standardEscapeStrings: Boolean = true): String =
        queryToString(ToAst().toAst(tree), dialect, standardEscapeStrings)

    /**
     * Combines two queries with `UNION`, removing duplicate rows.
     * Both queries must have compatible row types, enforced at compile time.
     *
     * {{{
     * q1.union(q2)
     * }}}
     */
    def union[R, ROKS <: Tuple, RS <: QuerySize](unionQuery: QueryContext[L - 1] ?=> Query[R, ROKS, L, RS])(using
        u: Union[T, R, L],
        c: CombineKindTuple[OKS, ROKS]
    ): PlainSetQuery[u.R, c.R, L, ManyRows] =
        given QueryContext[L - 1] = QueryContext()
        PlainSetQuery(
            u.unionQueryItems(params, 1),
            IrQuery.Set(
                tree,
                SqlSetOperator.Union(None),
                unionQuery.tree,
                Nil,
                None
            )
        )

    /**
     * Combines two queries with `UNION ALL`, preserving duplicate rows.
     * Both queries must have compatible row types, enforced at compile time.
     *
     * {{{
     * q1.unionAll(q2)
     * }}}
     */
    def unionAll[R, ROKS <: Tuple, RS <: QuerySize](unionQuery: QueryContext[L - 1] ?=> Query[R, ROKS, L, RS])(using
        u: Union[T, R, L],
        c: CombineKindTuple[OKS, ROKS]
    ): PlainSetQuery[u.R, c.R, L, ManyRows] =
        given QueryContext[L - 1] = QueryContext()
        PlainSetQuery(
            u.unionQueryItems(params, 1),
            IrQuery.Set(
                tree,
                SqlSetOperator.Union(Some(SqlQuantifier.All)),
                unionQuery.tree,
                Nil,
                None
            )
        )

    /**
     * Computes the set difference with `EXCEPT`, removing duplicates.
     * Both queries must have compatible row types, enforced at compile time.
     *
     * {{{
     * q1.except(q2)
     * }}}
     */
    def except[R, ROKS <: Tuple, RS <: QuerySize](unionQuery: QueryContext[L - 1] ?=> Query[R, ROKS, L, RS])(using
        u: Union[T, R, L],
        c: CombineKindTuple[OKS, ROKS]
    ): PlainSetQuery[u.R, c.R, L, ManyRows] =
        given QueryContext[L - 1] = QueryContext()
        PlainSetQuery(
            u.unionQueryItems(params, 1),
            IrQuery.Set(
                tree,
                SqlSetOperator.Except(None),
                unionQuery.tree,
                Nil,
                None
            )
        )

    /**
     * Computes the set difference with `EXCEPT ALL`, preserving duplicates.
     * Both queries must have compatible row types, enforced at compile time.
     *
     * {{{
     * q1.exceptAll(q2)
     * }}}
     */
    def exceptAll[R, ROKS <: Tuple, RS <: QuerySize](unionQuery: QueryContext[L - 1] ?=> Query[R, ROKS, L, RS])(using
        u: Union[T, R, L],
        c: CombineKindTuple[OKS, ROKS]
    ): PlainSetQuery[u.R, c.R, L, ManyRows] =
        given QueryContext[L - 1] = QueryContext()
        PlainSetQuery(
            u.unionQueryItems(params, 1),
            IrQuery.Set(
                tree,
                SqlSetOperator.Except(Some(SqlQuantifier.All)),
                unionQuery.tree,
                Nil,
                None
            )
        )

    /**
     * Computes the set intersection with `INTERSECT`, removing duplicates.
     * Both queries must have compatible row types, enforced at compile time.
     *
     * {{{
     * q1.intersect(q2)
     * }}}
     */
    def intersect[R, ROKS <: Tuple, RS <: QuerySize](unionQuery: QueryContext[L - 1] ?=> Query[R, ROKS, L, RS])(using
        u: Union[T, R, L],
        c: CombineKindTuple[OKS, ROKS]
    ): PlainSetQuery[u.R, c.R, L, ManyRows] =
        given QueryContext[L - 1] = QueryContext()
        PlainSetQuery(
            u.unionQueryItems(params, 1),
            IrQuery.Set(
                tree,
                SqlSetOperator.Intersect(None),
                unionQuery.tree,
                Nil,
                None
            )
        )

    /**
     * Computes the set intersection with `INTERSECT ALL`, preserving duplicates.
     * Both queries must have compatible row types, enforced at compile time.
     *
     * {{{
     * q1.intersectAll(q2)
     * }}}
     */
    def intersectAll[R, ROKS <: Tuple, RS <: QuerySize](unionQuery: QueryContext[L - 1] ?=> Query[R, ROKS, L, RS])(using
        u: Union[T, R, L],
        c: CombineKindTuple[OKS, ROKS]
    ): PlainSetQuery[u.R, c.R, L, ManyRows] =
        given QueryContext[L - 1] = QueryContext()
        PlainSetQuery(
            u.unionQueryItems(params, 1),
            IrQuery.Set(
                tree,
                SqlSetOperator.Intersect(Some(SqlQuantifier.All)),
                unionQuery.tree,
                Nil,
                None
            )
        )

    /**
     * Skips the first `n` rows of the result. Maps to `OFFSET`.
     * Successive calls accumulate the offset.
     *
     * {{{
     * from(User).drop(10).take(5)
     * }}}
     */
    def drop(n: Int): Query[T, OKS, L, S]

    /**
     * Limits the result to at most `n` rows. Maps to `LIMIT` or `FETCH NEXT`.
     * Successive calls keep the smaller row count.
     *
     * {{{
     * from(User).drop(10).take(5)
     * }}}
     */
    def take(n: Int)(using
        s: TakeSize[n.type, S]
    ): Query[T, OKS, L, s.R]

    /**
     * Wraps the query as a `COUNT(*)` subquery, removing any existing
     * `LIMIT` and `ORDER BY` to produce a valid scalar subquery.
     */
    private[sqala] def size: Query[Expr[Long, Column[L]], EmptyTuple, L, OneRow] =
        val countExpr = count()
        val expr = Expr[Long, Column[L]](countExpr.expr)

        def removeLimitAndOrderBy(tree: IrQuery): IrQuery =
            tree match
                case s: IrQuery.Select =>
                    s.copy(limit = None, orderBy = Nil)
                case s: IrQuery.Set =>
                    s.copy(limit = None, orderBy = Nil)
                case v: IrQuery.Values =>
                    v.copy(limit = None, orderBy = Nil)
                case c: IrQuery.With =>
                    c.copy(query = removeLimitAndOrderBy(c.query))

        val outerQuery: IrQuery.Select = IrQuery.Select(
            None,
            NonEmptyList(IrSelectItem(expr.expr, "c1"), Nil),
            Some(
                IrTable.Subquery(
                    false,
                    removeLimitAndOrderBy(tree),
                    Nil
                )
            ),
            None,
            None,
            None,
            Nil,
            None,
            None
        )
        SelectQuery(expr, outerQuery)

    /**
     * Wraps the query as an `EXISTS` subquery, producing a boolean
     * expression. For a `SELECT` query the inner projection is replaced
     * with `1`, `ORDER BY` is dropped and `LIMIT 1` is added when absent,
     * since existence depends only on whether any row is returned.
     */
    private[sqala] def exists: Query[Expr[Boolean, Column[L]], EmptyTuple, L, OneRow] =
        val one = IrExpr.Native(SqlExpr.NumberLiteral(1))
        val innerTree = tree match
            case s: IrQuery.Select =>
                s.copy(
                    select = NonEmptyList(IrSelectItem(one, "c1"), Nil),
                    orderBy = Nil,
                    limit = s.limit.orElse(Some(IrLimit(None, Some(IrFetch(one, SqlFetchUnit.RowCount, SqlFetchMode.Only)))))
                )
            case _ => tree
        val expr = Expr[Boolean, Column[L]](IrExpr.ExistsPredicate(innerTree))
        val outerQuery: IrQuery.Select = IrQuery.Select(
            None,
            NonEmptyList(IrSelectItem(expr.expr, "c1"), Nil),
            None,
            None,
            None,
            None,
            Nil,
            None,
            None
        )
        SelectQuery(expr, outerQuery)

    private[sqala] def addOffset(limit: Option[IrLimit], n: Int): Option[IrLimit] =
        val expr = IrExpr.Native(SqlExpr.NumberLiteral(n))
        val offset = limit.flatMap(_.offset) match
            case Some(IrExpr.Native(SqlExpr.NumberLiteral(m: Int))) =>
                IrExpr.Native(SqlExpr.NumberLiteral(m + n))
            case Some(o) =>
                IrExpr.Binary(o, SqlBinaryOperator.Plus, expr)
            case None =>
                expr
        Some(limit.map(_.copy(offset = Some(offset))).getOrElse(IrLimit(Some(offset), None)))

    private[sqala] def minFetch(limit: Option[IrLimit], n: Int, mode: SqlFetchMode): Option[IrLimit] =
        val value = limit.flatMap(_.fetch).map(_.limit) match
            case Some(IrExpr.Native(SqlExpr.NumberLiteral(m: Int))) => math.min(m, n)
            case _ => n
        val fetch = IrFetch(IrExpr.Native(SqlExpr.NumberLiteral(value)), SqlFetchUnit.RowCount, mode)
        Some(limit.map(_.copy(fetch = Some(fetch))).getOrElse(IrLimit(None, Some(fetch))))