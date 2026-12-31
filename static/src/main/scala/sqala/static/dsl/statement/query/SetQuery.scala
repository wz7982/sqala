package sqala.static.dsl.statement.query

import sqala.ast.statement.SqlQuery
import sqala.static.dsl.CompileTimeOnlyError

import scala.annotation.compileTimeOnly

/**
 * A query produced by set operations such as `union`.
 */
final class SetQuery[T](query: SqlQuery) extends Query[T](query):
    /**
     * Skips the first `n` rows of the result.
     *
     * {{{
     * from[User].map(u => u.id).union(from[Post].map(p => p.id)).drop(1)
     * }}}
     */
    @compileTimeOnly("Method `drop` can only be used at compile time.")
    def drop(n: Int): SetQuery[T] =
        throw new CompileTimeOnlyError("drop")

    /**
     * Limits the result to at most `n` rows.
     *
     * {{{
     * from[User].map(u => u.id).union(from[Post].map(p => p.id)).take(10)
     * }}}
     */
    @compileTimeOnly("Method `take` can only be used at compile time.")
    def take(n: Int): SetQuery[T] =
        throw new CompileTimeOnlyError("take")

    /**
     * Limits the result to at most `n` rows including ties.
     *
     * {{{
     * from[User].map(u => u.id).union(from[Post].map(p => p.id)).sortBy(x => x).takeWithTies(10)
     * }}}
     */
    @compileTimeOnly("Method `takeWithTies` can only be used at compile time.")
    def takeWithTies(n: Int): SetQuery[T] =
        throw new CompileTimeOnlyError("takeWithTies")

    /**
     * Adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].map(u => u.id).union(from[Post].map(p => p.id)).sortBy(x => x)
     * }}}
     */
    @compileTimeOnly("Method `sortBy` can only be used at compile time.")
    def sortBy[S](f: T => S): SetQuery[T] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Conditionally adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].map(u => u.id).union(from[Post].map(p => p.id)).sortByIf(onlyWhen)(x => x)
     * }}}
     */
    @compileTimeOnly("Method `sortByIf` can only be used at compile time.")
    def sortByIf[S](test: => Boolean)(f: T => S): SetQuery[T] =
        throw new CompileTimeOnlyError("sortByIf")