package sqala.static.dsl.statement.query

import sqala.ast.statement.SqlQuery
import sqala.metadata.SqlBoolean
import sqala.static.dsl.table.*
import sqala.static.dsl.{CompileTimeOnlyError, ToOption, WrapToTuple}

import scala.annotation.compileTimeOnly

/**
 * A non-table `SELECT` query. Only select-level clauses are available here;
 * table-specific operations live on [[TableQuery]].
 */
class SelectQuery[T](query: SqlQuery) extends Query[T](query):
    /**
     * Skips the first `n` rows of the result.
     *
     * {{{
     * from[User].drop(10)
     * }}}
     */
    @compileTimeOnly("Method `drop` can only be used at compile time.")
    def drop(n: Int): SelectQuery[T] =
        throw new CompileTimeOnlyError("drop")

    /**
     * Limits the result to at most `n` rows.
     *
     * {{{
     * from[User].take(10)
     * }}}
     */
    @compileTimeOnly("Method `take` can only be used at compile time.")
    def take(n: Int): SelectQuery[T] =
        throw new CompileTimeOnlyError("take")

    /**
     * Limits the result to at most `n` rows including ties.
     *
     * {{{
     * from[User].sortBy(u => u.age).takeWithTies(10)
     * }}}
     */
    @compileTimeOnly("Method `takeWithTies` can only be used at compile time.")
    def takeWithTies(n: Int): SelectQuery[T] =
        throw new CompileTimeOnlyError("takeWithTies")

    /**
     * Adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].sortBy(u => u.age)
     * }}}
     */
    @compileTimeOnly("Method `sortBy` can only be used at compile time.")
    def sortBy[S](f: T => S): SelectQuery[T] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Conditionally adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].sortByIf(onlyWhen)(u => u.age)
     * }}}
     */
    @compileTimeOnly("Method `sortByIf` can only be used at compile time.")
    def sortByIf[S](test: => Boolean)(f: T => S): SelectQuery[T] =
        throw new CompileTimeOnlyError("sortByIf")

    /**
     * Locks selected rows for update. Maps to `FOR UPDATE`.
     *
     * {{{
     * from[User].forUpdate
     * }}}
     */
    @compileTimeOnly("Method `forUpdate` can only be used at compile time.")
    def forUpdate: SelectQuery[T] =
        throw new CompileTimeOnlyError("forUpdate")

    /**
     * Locks selected rows for update with `NOWAIT`.
     *
     * {{{
     * from[User].forUpdateNoWait
     * }}}
     */
    @compileTimeOnly("Method `forUpdateNoWait` can only be used at compile time.")
    def forUpdateNoWait: SelectQuery[T] =
        throw new CompileTimeOnlyError("forUpdateNoWait")

    /**
     * Locks selected rows for update with `SKIP LOCKED`.
     *
     * {{{
     * from[User].forUpdateSkipLocked
     * }}}
     */
    @compileTimeOnly("Method `forUpdateSkipLocked` can only be used at compile time.")
    def forUpdateSkipLocked: SelectQuery[T] =
        throw new CompileTimeOnlyError("forUpdateSkipLocked")

    /**
     * Locks selected rows in share mode. Maps to `FOR SHARE`.
     *
     * {{{
     * from[User].forShare
     * }}}
     */
    @compileTimeOnly("Method `forShare` can only be used at compile time.")
    def forShare: SelectQuery[T] =
        throw new CompileTimeOnlyError("forShare")

    /**
     * Locks selected rows in share mode with `NOWAIT`.
     *
     * {{{
     * from[User].forShareNoWait
     * }}}
     */
    @compileTimeOnly("Method `forShareNoWait` can only be used at compile time.")
    def forShareNoWait: SelectQuery[T] =
        throw new CompileTimeOnlyError("forShareNoWait")

    /**
     * Locks selected rows in share mode with `SKIP LOCKED`.
     *
     * {{{
     * from[User].forShareSkipLocked
     * }}}
     */
    @compileTimeOnly("Method `forShareSkipLocked` can only be used at compile time.")
    def forShareSkipLocked: SelectQuery[T] =
        throw new CompileTimeOnlyError("forShareSkipLocked")

/**
 * A table `SELECT` query created by `from`. Adds table-specific clauses on
 * top of [[SelectQuery]].
 */
final class TableQuery[T](query: SqlQuery) extends SelectQuery[T](query):
    /**
     * Inner join with an entity table type.
     *
     * {{{
     * from[Post].join[Comment].on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `join` can only be used at compile time.")
    def join[B]: JoinPart[Tuple.Concat[WrapToTuple[T], WrapToTuple[B]]] =
        throw new CompileTimeOnlyError("join")

    /**
     * Inner join with a table source.
     *
     * {{{
     * from[Post].join(tableRef[Comment]).on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `join` can only be used at compile time.")
    def join[S](source: S)(using table: AsTable[S], join: Join[T, table.R]): JoinPart[join.R] =
        throw new CompileTimeOnlyError("join")

    /**
     * Lateral inner join with a correlated subquery.
     *
     * {{{
     * from[User].joinLateral(u => from[Post].filter(p => p.userId == u.id).map(p => (title = p.title))).on((u, p) => true)
     * }}}
     */
    @compileTimeOnly("Method `joinLateral` can only be used at compile time.")
    def joinLateral[S](source: T => S)(using
        right: AsLateralTable[S],
        join: Join[T, right.R]
    ): JoinPart[join.R] =
        throw new CompileTimeOnlyError("joinLateral")

    /**
     * Cross join with an entity table type.
     *
     * {{{
     * from[Post].crossJoin[Comment]
     * }}}
     */
    @compileTimeOnly("Method `crossJoin` can only be used at compile time.")
    def crossJoin[B]: TableQuery[Tuple.Concat[WrapToTuple[T], WrapToTuple[B]]] =
        throw new CompileTimeOnlyError("crossJoin")

    /**
     * Cross join with a table source.
     *
     * {{{
     * from[Post].crossJoin(tableRef[Comment])
     * }}}
     */
    @compileTimeOnly("Method `crossJoin` can only be used at compile time.")
    def crossJoin[S](source: S)(using table: AsTable[S], join: Join[T, table.R]): TableQuery[join.R] =
        throw new CompileTimeOnlyError("crossJoin")

    /**
     * Lateral cross join with a correlated subquery.
     *
     * {{{
     * from[User].crossJoinLateral(u => from[Post].filter(p => p.userId == u.id).map(p => (title = p.title)))
     * }}}
     */
    @compileTimeOnly("Method `crossJoinLateral` can only be used at compile time.")
    def crossJoinLateral[S](source: T => S)(using
        right: AsLateralTable[S],
        join: Join[T, right.R]
    ): TableQuery[join.R] =
        throw new CompileTimeOnlyError("crossJoinLateral")

    /**
     * Left outer join with an entity table type.
     *
     * {{{
     * from[Post].leftJoin[Comment].on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `leftJoin` can only be used at compile time.")
    def leftJoin[B](using join: LeftJoin[T, B]): JoinPart[join.R] =
        throw new CompileTimeOnlyError("leftJoin")

    /**
     * Left outer join with a table source.
     *
     * {{{
     * from[Post].leftJoin(tableRef[Comment]).on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `leftJoin` can only be used at compile time.")
    def leftJoin[S](source: S)(using table: AsTable[S], join: LeftJoin[T, table.R]): JoinPart[join.R] =
        throw new CompileTimeOnlyError("leftJoin")

    /**
     * Lateral left outer join with a correlated subquery.
     *
     * {{{
     * from[User].leftJoinLateral(u => from[Post].filter(p => p.userId == u.id).map(p => (title = p.title))).on((u, p) => true)
     * }}}
     */
    @compileTimeOnly("Method `leftJoinLateral` can only be used at compile time.")
    def leftJoinLateral[S](source: T => S)(using
        right: AsLateralTable[S],
        join: LeftJoin[T, right.R]
    ): JoinPart[join.R] =
        throw new CompileTimeOnlyError("leftJoinLateral")

    /**
     * Right outer join with an entity table type.
     *
     * {{{
     * from[Post].rightJoin[Comment].on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `rightJoin` can only be used at compile time.")
    def rightJoin[B](using join: RightJoin[T, B]): JoinPart[join.R] =
        throw new CompileTimeOnlyError("rightJoin")

    /**
     * Right outer join with a table source.
     *
     * {{{
     * from[Post].rightJoin(tableRef[Comment]).on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `rightJoin` can only be used at compile time.")
    def rightJoin[S](source: S)(using table: AsTable[S], join: RightJoin[T, table.R]): JoinPart[join.R] =
        throw new CompileTimeOnlyError("rightJoin")

    /**
     * Full outer join with an entity table type.
     *
     * {{{
     * from[Post].fullJoin[Comment].on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `fullJoin` can only be used at compile time.")
    def fullJoin[B](using join: FullJoin[T, B]): JoinPart[join.R] =
        throw new CompileTimeOnlyError("fullJoin")

    /**
     * Full outer join with a table source.
     *
     * {{{
     * from[Post].fullJoin(tableRef[Comment]).on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `fullJoin` can only be used at compile time.")
    def fullJoin[S](source: S)(using table: AsTable[S], join: FullJoin[T, table.R]): JoinPart[join.R] =
        throw new CompileTimeOnlyError("fullJoin")

    /**
     * Adds a `WHERE` clause.
     *
     * {{{
     * from[User].filter(u => u.age > 18)
     * }}}
     */
    @compileTimeOnly("Method `filter` can only be used at compile time.")
    def filter[F: SqlBoolean](f: T => F): TableQuery[T] =
        throw new CompileTimeOnlyError("filter")

    /**
     * Conditionally adds a `WHERE` clause.
     *
     * {{{
     * from[User].filterIf(onlyWhen)(u => u.age > 18)
     * }}}
     */
    @compileTimeOnly("Method `filterIf` can only be used at compile time.")
    def filterIf[F: SqlBoolean](test: => Boolean)(f: T => F): TableQuery[T] =
        throw new CompileTimeOnlyError("filterIf")

    /**
     * Enables `for` comprehension syntax. Equivalent to [[filter]].
     *
     * {{{
     * for u <- from[User] if u.age > 18 yield u.name
     * }}}
     */
    @compileTimeOnly("Method `withFilter` can only be used at compile time.")
    def withFilter[F: SqlBoolean](f: T => F): TableQuery[T] =
        throw new CompileTimeOnlyError("withFilter")

    /**
     * Adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].sortBy(u => u.age)
     * }}}
     */
    override def sortBy[S](f: T => S): TableQuery[T] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Conditionally adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].sortByIf(onlyWhen)(u => u.age)
     * }}}
     */
    override def sortByIf[S](test: => Boolean)(f: T => S): TableQuery[T] =
        throw new CompileTimeOnlyError("sortByIf")

    /**
     * Specifies the projection list, returning a [[SelectQuery]].
     *
     * {{{
     * from[User].map(u => u.name)
     * }}}
     */
    @compileTimeOnly("Method `map` can only be used at compile time.")
    def map[M](f: T => M): SelectQuery[M] =
        throw new CompileTimeOnlyError("map")

    /**
     * Adds `DISTINCT` to the projection.
     *
     * {{{
     * from[User].mapDistinct(u => u.age)
     * }}}
     */
    @compileTimeOnly("Method `mapDistinct` can only be used at compile time.")
    def mapDistinct[M](f: T => M): SelectQuery[M] =
        throw new CompileTimeOnlyError("mapDistinct")

    /**
     * Adds a `GROUP BY` clause.
     *
     * {{{
     * from[User].groupBy(u => u.age).map(u => (u.age, count()))
     * }}}
     */
    @compileTimeOnly("Method `groupBy` can only be used at compile time.")
    def groupBy[G](f: T => G): Grouping[T] =
        throw new CompileTimeOnlyError("groupBy")

    /**
     * Adds a multi-dimensional `GROUP BY` clause.
     *
     * {{{
     * from[User].groupBySets(u => groupingSets((), u.age)).map(u => count())
     * }}}
     */
    @compileTimeOnly("Method `groupBySets` can only be used at compile time.")
    def groupBySets[S](f: T => S)(using
        toOption: ToOption[T]
    ): Grouping[toOption.R] =
        throw new CompileTimeOnlyError("groupBySets")

    /**
     * Creates a hierarchical recursive query with `WITH RECURSIVE`.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).map((u, l) => (u.name, l))
     * }}}
     */
    @compileTimeOnly("Method `connectBy` can only be used at compile time.")
    def connectBy[F: SqlBoolean](f: (T, T) => F)(using
        recursiveTable: AsRecursiveTable[T]
    ): ConnectBy[T, T] =
        throw new CompileTimeOnlyError("connectBy")

/**
 * A query after `GROUP BY`, supporting `HAVING` and grouped projection.
 * Callbacks keep using the source row type with no extra key parameter.
 */
final class Grouping[T]:
    /**
     * Adds a `HAVING` clause.
     *
     * {{{
     * from[User].groupBy(u => u.age).having(u => count() > 1).map(u => count())
     * }}}
     */
    @compileTimeOnly("Method `having` can only be used at compile time.")
    def having[F: SqlBoolean](f: T => F): Grouping[T] =
        throw new CompileTimeOnlyError("having")

    /**
     * Conditionally adds a `HAVING` clause.
     *
     * {{{
     * from[User].groupBy(u => u.age).havingIf(onlyWhen)(u => count() > 1).map(u => count())
     * }}}
     */
    @compileTimeOnly("Method `havingIf` can only be used at compile time.")
    def havingIf[F: SqlBoolean](test: => Boolean)(f: T => F): Grouping[T] =
        throw new CompileTimeOnlyError("havingIf")

    /**
     * Specifies the grouped projection list, returning a [[SelectQuery]].
     *
     * {{{
     * from[User].groupBy(u => u.age).map(u => (u.age, count()))
     * }}}
     */
    @compileTimeOnly("Method `map` can only be used at compile time.")
    def map[M](f: T => M): SelectQuery[M] =
        throw new CompileTimeOnlyError("map")

    /**
     * Sorts grouped rows.
     *
     * {{{
     * from[User].groupBy(u => u.age).sortBy(u => u.age)
     * }}}
     */
    @compileTimeOnly("Method `sortBy` can only be used at compile time.")
    def sortBy[S](f: T => S): Grouping[T] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Conditionally sorts grouped rows.
     *
     * {{{
     * from[User].groupBy(u => u.age).sortByIf(onlyWhen)(u => u.age)
     * }}}
     */
    @compileTimeOnly("Method `sortByIf` can only be used at compile time.")
    def sortByIf[S](test: => Boolean)(f: T => S): Grouping[T] =
        throw new CompileTimeOnlyError("sortByIf")