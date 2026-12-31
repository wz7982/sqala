package sqala.static.dsl.statement.query

import sqala.ast.statement.SqlQuery
import sqala.static.dsl.table.WithItem
import sqala.static.dsl.{CompileTimeOnlyError, WrapToTuple}

import scala.annotation.compileTimeOnly
import scala.util.NotGiven

/**
 * A query with a `WITH` clause.
 */
final class WithQuery[T](query: SqlQuery) extends Query[T](query):
    /**
     * Skips the first `n` rows of the result.
     *
     * {{{
     * withQuery(from[User]).query(q => from(q).map(r => r.name)).drop(1)
     * }}}
     */
    @compileTimeOnly("Method `drop` can only be used at compile time.")
    def drop(n: Int): WithQuery[T] =
        throw new CompileTimeOnlyError("drop")

    /**
     * Limits the result to at most `n` rows.
     *
     * {{{
     * withQuery(from[User]).query(q => from(q).map(r => r.name)).take(10)
     * }}}
     */
    @compileTimeOnly("Method `take` can only be used at compile time.")
    def take(n: Int): WithQuery[T] =
        throw new CompileTimeOnlyError("take")

    /**
     * Limits the result to at most `n` rows including ties.
     *
     * {{{
     * withQuery(from[User]).query(q => from(q).map(r => r.name)).sortBy(x => x).takeWithTies(10)
     * }}}
     */
    @compileTimeOnly("Method `takeWithTies` can only be used at compile time.")
    def takeWithTies(n: Int): WithQuery[T] =
        throw new CompileTimeOnlyError("takeWithTies")

    /**
     * Adds an `ORDER BY` clause.
     *
     * {{{
     * withQuery(from[User]).query(q => from(q).map(r => r.name)).sortBy(x => x)
     * }}}
     */
    @compileTimeOnly("Method `sortBy` can only be used at compile time.")
    def sortBy[S](f: T => S): WithQuery[T] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Conditionally adds an `ORDER BY` clause.
     *
     * {{{
     * withQuery(from[User]).query(q => from(q).map(r => r.name)).sortByIf(onlyWhen)(x => x)
     * }}}
     */
    @compileTimeOnly("Method `sortByIf` can only be used at compile time.")
    def sortByIf[S](test: => Boolean)(f: T => S): WithQuery[T] =
        throw new CompileTimeOnlyError("sortByIf")

/**
 * A non-recursive `WITH` query builder.
 */
final class WithBuilder[I]:
    /**
     * Adds a CTE item using previously defined CTE items.
     *
     * {{{
     * withQuery(from[User]).add(q => from[Post]).query((u, p) => from(u).join(p).on((a, b) => a.id == b.userId).map((a, b) => a.name))
     * }}}
     */
    @compileTimeOnly("Method `add` can only be used at compile time.")
    def add[R, Q <: Query[R]](f: I => Q)(using
        notTuple: NotGiven[R <:< Tuple]
    ): WithBuilder[Tuple.Concat[WrapToTuple[I], WithItem[R] *: EmptyTuple]] =
        throw new CompileTimeOnlyError("add")

    /**
     * Defines the main query using all CTE items.
     *
     * {{{
     * withQuery(from[User]).query(q => from(q).filter(r => r.id == 1).map(r => r.name))
     * }}}
     */
    @compileTimeOnly("Method `query` can only be used at compile time.")
    def query[R, Q <: Query[R]](f: I => Q): WithQuery[R] =
        throw new CompileTimeOnlyError("query")