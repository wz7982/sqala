package sqala.static.dsl.statement.query

import sqala.ast.expr.{SqlBinaryOperator, SqlExpr}
import sqala.ast.limit.SqlFetchMode
import sqala.ast.quantifier.SqlQuantifier
import sqala.ast.table.SqlJoinType
import sqala.ir.*
import sqala.metadata.SqlBoolean
import sqala.static.dsl.*
import sqala.static.dsl.table.{AsRecursiveTable, AsTableParam}
import sqala.util.NonEmptyList

/**
 * A `SELECT` query.
 */
sealed class SelectQuery[T, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends Query[T, OKS, L, S](params, tree):
    override def drop(n: Int): SelectQuery[T, OKS, L, S] =
        SelectQuery(params, tree.copy(limit = addOffset(tree.limit, n)))

    override def take(n: Int)(using
        s: TakeSize[n.type, S]
    ): SelectQuery[T, OKS, L, s.R] =
        SelectQuery(params, tree.copy(limit = minFetch(tree.limit, n, SqlFetchMode.Only)))

    /**
     * Locks selected rows for update. Maps to `FOR UPDATE`.
     *
     * {{{
     * from(User).forUpdate
     * }}}
     */
    def forUpdate: Query[T, OKS, L, S] =
        val newTree: IrQuery.Select = tree.copy(lock = Some(IrLock.Update(None)))
        SelectQuery(params, newTree)

    /**
     * Locks selected rows for update, failing immediately if rows are
     * already locked. Maps to `FOR UPDATE NOWAIT`.
     *
     * {{{
     * from(User).forUpdateNoWait
     * }}}
     */
    def forUpdateNoWait: Query[T, OKS, L, S] =
        val newTree: IrQuery.Select = tree.copy(lock = Some(IrLock.Update(Some(IrLockWaitMode.NoWait))))
        SelectQuery(params, newTree)

    /**
     * Locks selected rows for update, skipping already locked rows.
     * Maps to `FOR UPDATE SKIP LOCKED`.
     *
     * {{{
     * from(User).forUpdateSkipLocked
     * }}}
     */
    def forUpdateSkipLocked: Query[T, OKS, L, S] =
        val newTree: IrQuery.Select = tree.copy(lock = Some(IrLock.Update(Some(IrLockWaitMode.SkipLocked))))
        SelectQuery(params, newTree)

    /**
     * Locks selected rows in share mode, allowing other transactions to
     * read but not update. Maps to `FOR SHARE`.
     *
     * {{{
     * from(User).forShare
     * }}}
     */
    def forShare: Query[T, OKS, L, S] =
        val newTree: IrQuery.Select = tree.copy(lock = Some(IrLock.Share(None)))
        SelectQuery(params, newTree)

    /**
     * Locks selected rows in share mode, failing immediately if rows
     * are already locked. Maps to `FOR SHARE NOWAIT`.
     *
     * {{{
     * from(User).forShareNoWait
     * }}}
     */
    def forShareNoWait: Query[T, OKS, L, S] =
        val newTree: IrQuery.Select = tree.copy(lock = Some(IrLock.Share(Some(IrLockWaitMode.NoWait))))
        SelectQuery(params, newTree)

    /**
     * Locks selected rows in share mode, skipping already locked rows.
     * Maps to `FOR SHARE SKIP LOCKED`.
     *
     * {{{
     * from(User).forShareSkipLocked
     * }}}
     */
    def forShareSkipLocked: Query[T, OKS, L, S] =
        val newTree: IrQuery.Select = tree.copy(lock = Some(IrLock.Share(Some(IrLockWaitMode.SkipLocked))))
        SelectQuery(params, newTree)

/**
 * A query with an `ORDER BY` clause, enabling `takeWithTies`/`limitWithTies`
 * in addition to all `Query` operations.
 */
sealed class SortedSelectQuery[T, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SelectQuery[T, OKS, L, S](params, tree):
    override def drop(n: Int): SortedSelectQuery[T, OKS, L, S] =
        SortedSelectQuery(params, tree.copy(limit = addOffset(tree.limit, n)))

    /**
     * Limits the result to at most `n` rows, including rows tied with
     * the last row's sort key. Maps to `FETCH NEXT n ROWS WITH TIES`.
     * Only available on sorted queries. A following `take` keeps the
     * smaller row count.
     *
     * {{{
     * from(User).sortBy(u => u.name).takeWithTies(5)
     * }}}
     */
    def takeWithTies(n: Int): SelectQuery[T, OKS, L, ManyRows] =
        SelectQuery(params, tree.copy(limit = minFetch(tree.limit, n, SqlFetchMode.WithTies)))

/**
 * A `SELECT` query. Created by `from`.
 */
final class TableQuery[T, OKS <: Tuple, L <: Int](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SelectQuery[T, OKS, L, ManyRows](params, tree):
    /**
     * Adds a `WHERE` clause to the query. The condition must be a valid
     * filter expression — aggregate functions and window functions are
     * rejected at compile time.
     *
     * {{{
     * from(User).filter(u => u.id > 1)
     * }}}
     */
    def filter[F](f: QueryContext[L] ?=> T => F)(using
        a: AsExpr[F, L],
        ba: ValidateArgType[SqlBoolean, a.R, "boolean"],
        kt: KindToTuple[a.K],
        ci: CanInSimpleClause[kt.R, "filter"],
        e: ExcludeCurrentLevelColumn[kt.R, L],
        c: CombineKindTuple[OKS, e.R]
    ): TableQuery[T, c.R, L] =
        val cond = a.asExpr(f(params))
        TableQuery(params, tree.addWhere(cond.expr))

    /**
     * Conditionally adds a `WHERE` clause. The condition is only applied
     * when `test` evaluates to `true`. Useful for building dynamic queries
     * without manually concatenating `WHERE TRUE`.
     *
     * {{{
     * val name: Option[String] = None
     * from(User).filterIf(name.isDefined)(u => u.name === name)
     * }}}
     */
    def filterIf[F](test: => Boolean)(f: QueryContext[L] ?=> T => F)(using
        a: AsExpr[F, L],
        ba: ValidateArgType[SqlBoolean, a.R, "boolean"],
        kt: KindToTuple[a.K],
        ci: CanInSimpleClause[kt.R, "filter"],
        e: ExcludeCurrentLevelColumn[kt.R, L],
        c: CombineKindTuple[OKS, e.R]
    ): TableQuery[T, c.R, L] =
        if test then filter(f) else TableQuery(params, tree)

    /**
     * Enables `for` comprehension syntax. Equivalent to `filter`.
     * Used automatically by Scala's desugaring of `for` with `if`.
     *
     * {{{
     * for u <- from(User) if u.id > 1 yield u.name
     * }}}
     */
    def withFilter[F](f: QueryContext[L] ?=> T => F)(using
        a: AsExpr[F, L],
        ba: ValidateArgType[SqlBoolean, a.R, "boolean"],
        kt: KindToTuple[a.K],
        ci: CanInSimpleClause[kt.R, "filter"],
        e: ExcludeCurrentLevelColumn[kt.R, L],
        c: CombineKindTuple[OKS, e.R]
    ): TableQuery[T, c.R, L] =
        filter(f)

    /**
     * Adds an `ORDER BY` clause. Sort expressions default to `ASC` unless
     * `.desc` or other ordering is specified. Multiple calls accumulate.
     *
     * {{{
     * from(User).sortBy(u => (u.name, u.id.desc))
     * }}}
     */
    def sortBy[S](f: QueryContext[L] ?=> T => S)(using
        a: AsTableSort[S, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R]
    ): SortedTableQuery[T, c.R, L] =
        val sort = a.asSorts(f(params))
        SortedTableQuery(
            params,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

    /**
     * Specifies the projection list, maps to `SELECT`. Accepts
     * expressions, tuples, and named tuples. The return type is
     * automatically derived, including nullability from outer joins.
     *
     * {{{
     * // Single expression
     * from(User).map(u => u.name)
     *
     * // Tuple
     * from(User).map(u => (u.id, u.name))
     *
     * // Named tuple
     * from(User).map(u => (name = u.name, count = count()))
     * }}}
     */
    def map[M](f: QueryContext[L] ?=> T => M)(using
        a: AsMap[M, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        i: CanInMap[a.KS, e.R, L],
        c: CombineKindTuple[OKS, e.R],
        an: AggNotNested[a.KS]
    ): MappedQuery[a.R, T, a.KS, c.R, L, i.R] =
        val mapped = f(params)
        val selectItems = a.asSelectItems(mapped, 1)
        MappedQuery(
            a.transform(mapped),
            params,
            tree.copy(select = selectItems)
        )

    /**
     * Adds `DISTINCT` to the projection. Maps to `SELECT DISTINCT`.
     * After `mapDistinct`, the `sortBy` lambda parameter type represents
     * the projected fields rather than the underlying table.
     *
     * {{{
     * from(User).mapDistinct(u => u.name)
     * }}}
     */
    def mapDistinct[M](f: QueryContext[L] ?=> T => M)(using
        a: AsMap[M, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        i: CanInMap[a.KS, e.R, L],
        c: CombineKindTuple[OKS, e.R],
        td: TransformKind[M, Distinct, L],
        an: AggNotNested[a.KS]
    ): MappedDistinctQuery[a.R, td.R, c.R, L, i.R] =
        val mapped = f(params)
        val selectItems = a.asSelectItems(mapped, 1)
        MappedDistinctQuery(
            a.transform(mapped),
            td.transform(mapped),
            tree.copy(quantifier = Some(SqlQuantifier.Distinct), select = selectItems)
        )

    /**
     * Adds a `GROUP BY` clause. All non-grouped columns are marked as
     * `UngroupedColumn` and rejected from subsequent `having` or `map`
     * unless wrapped in aggregate functions.
     *
     * Supports grouping by expressions, tuples, and named tuples.
     *
     * {{{
     * // Single expression
     * from(Post).groupBy(p => p.channelId).map((g, p) => (g, count()))
     *
     * // Tuple
     * from(Post).groupBy(p => (p.channelId, p.title)).map((g, p) => (g._1, g._2, count()))
     *
     * // Named tuple
     * from(Post).groupBy(p => (cid = p.channelId, title = p.title))
     *     .map((g, p) => (g.cid, g.title, count()))
     * }}}
     */
    def groupBy[G](f: QueryContext[L] ?=> T => G)(using
        a: AsGroup[G, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R],
        tu: TransformKind[T, UngroupedColumn, L]
    ): Grouping[a.R *: WrapToTuple[tu.R], c.R, L] =
        val group = f(params)
        val groupExprs = a.asExprs(group)
        Grouping(
            a.asGroup(group) *: wrapToTuple(tu.transform(params)),
            tree.copy(
                groupBy = Some(
                    IrGroup(None, groupExprs.map(g => IrGroupingItem.Expr(g.expr)))
                )
            )
        )

    /**
     * Adds a multi-dimensional `GROUP BY` clause. The first argument declares the
     * grouping keys; the second builds the grouping sets from those keys. Columns
     * outside the keys stay `UngroupedColumn` and are rejected from `having` or
     * `map` unless wrapped in an aggregate function.
     *
     * A declared key that no grouping set uses is appended as a top-level grouping
     * item, so it is grouped in every set and stays safely projectable. Because that
     * key is then crossed into every set, an intended grand-total set (`()`) becomes
     * a per-key set whenever such an unused key is declared; declare only the keys
     * each grouping set should vary over to keep `()` a true total.
     *
     * Supports grouping by expressions, tuples, and named tuples.
     *
     * {{{
     * // a and b are both grouped, so the projection may reference them freely.
     * from(Entity).groupBySets(e => (a = e.a, b = e.b))(
     *     g => groupingSets((), g.a, (g.a, g.b))
     * ).map((g, e) => (g.a, g.b, count()))
     *
     * // b is declared but not used by any set, so it is appended to the GROUP BY:
     * // GROUP BY GROUPING SETS((), a), b
     * from(Entity).groupBySets(e => (a = e.a, b = e.b))(
     *     g => groupingSets((), g.a)
     * ).map((g, e) => (g.a, g.b, count()))
     * }}}
     */
    def groupBySets[G, S](f: QueryContext[L] ?=> T => G)(using
        a: AsGroup[G, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R],
        to: ToOption[a.R],
        tot: ToOption[T],
        tu: TransformKind[tot.R, UngroupedColumn, L]
    )(g: QueryContext[L] ?=> a.R => S)(using
        s: AsMultidimensionalGrouping[S]
    ): Grouping[to.R *: WrapToTuple[tu.R], c.R, L] =
        val keys = f(params)
        val group = a.asGroup(keys)
        val groupingItems = s.asIrGroupingItems(g(group))

        def collectGroupingExprs(items: NonEmptyList[IrGroupingItem]): Set[IrExpr] =
            def collectExpr(expr: IrExpr): Set[IrExpr] =
                expr match
                    case IrExpr.Tuple(fields) =>
                        fields.toList.foldLeft(Set.empty[IrExpr])((acc, f) => acc ++ collectExpr(f))
                    case _ =>
                        Set(expr)

            items.toList.foldLeft(Set.empty[IrExpr]): (acc, item) =>
                item match
                    case IrGroupingItem.EmptyGroup =>
                        acc
                    case IrGroupingItem.Expr(expr) =>
                        acc ++ collectExpr(expr)
                    case IrGroupingItem.Cube(exprs) =>
                        acc ++ exprs.toList.foldLeft(Set.empty[IrExpr])((a2, e) => a2 ++ collectExpr(e))
                    case IrGroupingItem.Rollup(exprs) =>
                        acc ++ exprs.toList.foldLeft(Set.empty[IrExpr])((a2, e) => a2 ++ collectExpr(e))
                    case IrGroupingItem.GroupingSets(nested) =>
                        acc ++ collectGroupingExprs(nested)

        val usedGroupingExprs = collectGroupingExprs(groupingItems)
        val missingGroupingItems = a.asExprs(keys).toList
            .map(_.expr)
            .distinct
            .filterNot(usedGroupingExprs.contains)
            .map(IrGroupingItem.Expr.apply)
        Grouping(
            to.toOption(group) *: wrapToTuple(tu.transform(tot.toOption(params))),
            tree.copy(
                groupBy = Some(
                    IrGroup(None, groupingItems ++ missingGroupingItems)
                )
            )
        )

object TableQuery:
    extension [T, OKS <: Tuple, L <: Int](query: TableQuery[T, OKS, L])(using p: AsTableParam[T, L])
        /**
         * Creates a hierarchical recursive query using `WITH RECURSIVE`
         * under the hood. The function receives the current and prior
         * table references for the recursive join condition.
         *
         * {{{
         * from(Comment).filter(c => c.postId === postId)
         *     .connectBy((c, prior) => c.parentId === prior.id)
         *     .startWith(c => c.parentId.isEmpty)
         *     .map((c, level) => (id = c.id, content = c.content, level = level))
         * }}}
         */
        def connectBy[F](f: QueryContext[L] ?=> (T, p.R) => F)(using
            r: AsRecursiveTable[T],
            a: AsExpr[F, L],
            b: ValidateArgType[SqlBoolean, a.R, "boolean"],
            kt: KindToTuple[a.K],
            i: CanInSimpleClause[kt.R, "connectBy"],
            e: ExcludeCurrentLevelColumn[kt.R, L],
            c: CombineKindTuple[OKS, e.R]
        ): ConnectBy[T, p.R, c.R, L] =
            given QueryContext[L] = query.qc
            val stepCte = IrTable.Cte(0, Nil)
            val finalCte = IrTable.Cte(0, Nil)
            val prior = p.asTableParam(stepCte, 1)
            val cteRow = p.asTableParam(finalCte, 1)
            val cond = a.asExpr(f(query.params, prior)).expr
            val levelName = s"c${query.tree.select.size + 1}"
            val sourceFrom = query.tree.from
            val stepTree = query.tree.copy(
                from = sourceFrom.map(IrTable.Join(_, SqlJoinType.Inner, stepCte, Some(cond))),
                select = query.tree.select :+ IrSelectItem(
                    IrExpr.Binary(IrExpr.Column(Some(stepCte), levelName), SqlBinaryOperator.Plus, IrExpr.Native(SqlExpr.NumberLiteral(1))),
                    levelName
                )
            )
            val seedTree = query.tree.copy(
                select = query.tree.select :+ IrSelectItem(IrExpr.Native(SqlExpr.NumberLiteral(1)), levelName)
            )
            ConnectBy(query.params, cteRow, stepCte, finalCte, seedTree, stepTree)

/**
 * A sorted `SELECT` query.
 */
final class SortedTableQuery[T, OKS <: Tuple, L <: Int](
    override private[sqala] val params: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SortedSelectQuery[T, OKS, L, ManyRows](params, tree):
    /**
     * Adds an `ORDER BY` clause. Sort expressions default to `ASC` unless
     * `.desc` or other ordering is specified. Multiple calls accumulate.
     *
     * {{{
     * from(User).sortBy(u => u.name).sortBy(u => u.id.desc)
     * }}}
     */
    def sortBy[S](f: QueryContext[L] ?=> T => S)(using
        a: AsTableSort[S, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R]
    ): SortedTableQuery[T, c.R, L] =
        val sort = a.asSorts(f(params))
        SortedTableQuery(
            params,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

/**
 * A `SELECT` query after `map` projection.
 */
final class MappedQuery[M, T, PKS <: Tuple, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: M,
    private[sqala] val tables: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SelectQuery[M, OKS, L, S](params, tree):
    /**
     * Adds an `ORDER BY` clause. Sort expressions default to `ASC` unless
     * `.desc` or other ordering is specified. Multiple calls accumulate.
     *
     * {{{
     * from(User).map(u => u.name).sortBy(u => u.id.desc)
     * }}}
     */
    def sortBy[SS](f: QueryContext[L] ?=> T => SS)(using
        a: AsSort[SS, S, PKS, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R],
        an: AggNotNested[a.KS]
    ): MappedSortedQuery[M, T, PKS, c.R, L, a.R] =
        val sort = a.asSorts(f(tables))
        MappedSortedQuery(
            params,
            tables,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

/**
 * A `SELECT` query after `map` and `sortBy`.
 */
final class MappedSortedQuery[M, T, PKS <: Tuple, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: M,
    private[sqala] val tables: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SortedSelectQuery[M, OKS, L, S](params, tree):
    /**
     * Adds an `ORDER BY` clause. Sort expressions default to `ASC` unless
     * `.desc` or other ordering is specified. Multiple calls accumulate.
     *
     * {{{
     * from(User).map(u => u.name).sortBy(u => u.id).sortBy(u => u.id.desc)
     * }}}
     */
    def sortBy[SS](f: QueryContext[L] ?=> T => SS)(using
        a: AsSort[SS, S, PKS, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R],
        an: AggNotNested[a.KS]
    ): MappedSortedQuery[M, T, PKS, c.R, L, a.R] =
        val sort = a.asSorts(f(tables))
        MappedSortedQuery(
            params,
            tables,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

/**
 * A `SELECT DISTINCT` query after `mapDistinct` projection.
 */
final class MappedDistinctQuery[M, D, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: M,
    private[sqala] val distinctExprs: D,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SelectQuery[M, OKS, L, S](params, tree):
    /**
     * Sorts by distinct-projected fields. The lambda parameter type represents the projected type,
     * ensuring only columns in the `DISTINCT` list appear in `ORDER BY`.
     *
     * {{{
     * from(User).mapDistinct(u => (name = u.name)).sortBy(u => u.name.desc)
     * }}}
     */
    def sortBy[SS](f: QueryContext[L] ?=> D => SS)(using
        a: AsDistinctSort[SS, L]
    ): MappedSortedDistinctQuery[M, D, OKS, L, S] =
        val sort = a.asSorts(f(distinctExprs))
        MappedSortedDistinctQuery(
            params,
            distinctExprs,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

/**
 * A sorted `SELECT DISTINCT` query after `mapDistinct` and `sortBy`.
 */
final class MappedSortedDistinctQuery[M, D, OKS <: Tuple, L <: Int, S <: QuerySize](
    override private[sqala] val params: M,
    private[sqala] val distinctExprs: D,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SortedSelectQuery[M, OKS, L, S](params, tree):
    /**
     * Sorts by distinct-projected fields. The lambda parameter type represents the projected type,
     * ensuring only columns in the `DISTINCT` list appear in `ORDER BY`.
     *
     * {{{
     * from(User).mapDistinct(u => (id = u.id, name = u.name)).sortBy(u => u.id).sortBy(u => u.name.desc)
     * }}}
     */
    def sortBy[SS](f: QueryContext[L] ?=> D => SS)(using
        a: AsDistinctSort[SS, L]
    ): MappedSortedDistinctQuery[M, D, OKS, L, S] =
        val sort = a.asSorts(f(distinctExprs))
        MappedSortedDistinctQuery(
            params,
            distinctExprs,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

/**
 * A `SELECT` query after `groupBy`.
 */
final class Grouping[T, OKS <: Tuple, L <: Int](
    private[sqala] val params: T,
    private[sqala] val tree: IrQuery.Select
)(using
    private[sqala] val qc: QueryContext[L]
):
    given GroupingContext = GroupingContext()

    /**
     * Adds a `HAVING` clause, filtering groups after aggregation.
     * Only aggregate functions and grouped column references are
     * allowed; window functions and ungrouped column references are
     * rejected at compile time.
     *
     * {{{
     * from(Post).groupBy(p => p.channelId)
     *     .having((g, p) => count() > 1)
     *     .map((g, p) => (g, count()))
     * }}}
     */
    def having[F](f: QueryContext[L] ?=> GroupingContext ?=> T => F)(using
        a: AsExpr[F, L],
        b: ValidateArgType[SqlBoolean, a.R, "boolean"],
        kt: KindToTuple[a.K],
        i: CanInHaving[kt.R],
        e: ExcludeCurrentLevelColumn[kt.R, L],
        c: CombineKindTuple[OKS, e.R],
        an: AggNotNested[kt.R]
    ): Grouping[T, c.R, L] =
        val cond = a.asExpr(f(params))
        Grouping(params, tree.addHaving(cond.expr))

    /**
     * Specifies the grouped projection list, maps to `SELECT` after
     * `groupBy`. Only grouped expressions and aggregate functions
     * are allowed; raw columns and window functions are rejected at
     * compile time.
     *
     * Supports expressions, tuples, and named tuples.
     *
     * {{{
     * // Single expression
     * from(Post).groupBy(p => p.channelId)
     *     .map((g, p) => count())
     *
     * // Tuple
     * from(Post).groupBy(p => p.channelId)
     *     .map((g, p) => (g, count()))
     *
     * // Named tuple
     * from(Post).groupBy(p => p.channelId)
     *     .map((g, p) => (channelId = g, count = count()))
     * }}}
     */
    def map[M](f: QueryContext[L] ?=> GroupingContext ?=> T => M)(using
        a: AsMap[M, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        i: CanInGroupedMap[a.KS],
        c: CombineKindTuple[OKS, e.R],
        an: AggNotNested[a.KS]
    ): GroupedQuery[a.R, T, c.R, L] =
        val mapped = f(params)
        val selectItems = a.asSelectItems(mapped, 1)
        GroupedQuery(
            a.transform(mapped),
            params,
            tree.copy(select = selectItems)
        )

/**
 * A grouped `SELECT` query after `map` projection.
 */
final class GroupedQuery[M, T, OKS <: Tuple, L <: Int](
    override private[sqala] val params: M,
    private[sqala] val tables: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SelectQuery[M, OKS, L, ManyRows](params, tree):
    given GroupingContext = GroupingContext()

    /**
     * Sorts the grouped result. ensuring only grouped expressions
     * and aggregate functions appear in `ORDER BY`.
     *
     * {{{
     * from(Post).groupBy(p => p.channelId)
     *     .map((g, p) => (g, count()))
     *     .sortBy((g, p) => g.desc)
     * }}}
     */
    def sortBy[S](f: QueryContext[L] ?=> GroupingContext ?=> T => S)(using
        a: AsGroupedSort[S, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R],
        an: AggNotNested[a.KS]
    ): GroupedSortedQuery[M, T, c.R, L] =
        val sort = a.asSorts(f(tables))
        GroupedSortedQuery(
            params,
            tables,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )

/**
 * A grouped and sorted `SELECT` query.
 */
final class GroupedSortedQuery[M, T, OKS <: Tuple, L <: Int](
    override private[sqala] val params: M,
    private[sqala] val tables: T,
    override private[sqala] val tree: IrQuery.Select
)(using
    override private[sqala] val qc: QueryContext[L]
) extends SortedSelectQuery[M, OKS, L, ManyRows](params, tree):
    given GroupingContext = GroupingContext()

    /**
     * Sorts the grouped result. ensuring only grouped expressions
     * and aggregate functions appear in `ORDER BY`.
     *
     * {{{
     * from(Post).groupBy(p => p.channelId)
     *     .map((g, p) => (g, count()))
     *     .sortBy((g, p) => g.desc)
     *     .sortBy((g, p) => count().asc)
     * }}}
     */
    def sortBy[S](f: QueryContext[L] ?=> GroupingContext ?=> T => S)(using
        a: AsGroupedSort[S, L],
        e: ExcludeCurrentLevelColumn[a.KS, L],
        c: CombineKindTuple[OKS, e.R],
        an: AggNotNested[a.KS]
    ): GroupedSortedQuery[M, T, c.R, L] =
        val sort = a.asSorts(f(tables))
        GroupedSortedQuery(
            params,
            tables,
            tree.copy(orderBy = tree.orderBy ++ sort.map(_.ordering))
        )