package sqala.static.dsl.statement.query

import sqala.ast.statement.SqlQuery
import sqala.metadata.SqlBoolean
import sqala.static.dsl.{CompileTimeOnlyError, Union}

import scala.annotation.compileTimeOnly

/**
 * A recursive `WITH RECURSIVE` query produced by `connectBy`.
 */
final class RecursiveQuery[T](query: SqlQuery) extends Query[T](query):
    /**
     * Skips the first `n` rows of the result.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).map((u, l) => l).drop(1)
     * }}}
     */
    @compileTimeOnly("Method `drop` can only be used at compile time.")
    def drop(n: Int): RecursiveQuery[T] =
        throw new CompileTimeOnlyError("drop")

    /**
     * Limits the result to at most `n` rows.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).map((u, l) => l).take(10)
     * }}}
     */
    @compileTimeOnly("Method `take` can only be used at compile time.")
    def take(n: Int): RecursiveQuery[T] =
        throw new CompileTimeOnlyError("take")

    /**
     * Limits the result to at most `n` rows including ties.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).map((u, l) => l).sortBy((u, l) => l).takeWithTies(10)
     * }}}
     */
    @compileTimeOnly("Method `takeWithTies` can only be used at compile time.")
    def takeWithTies(n: Int): RecursiveQuery[T] =
        throw new CompileTimeOnlyError("takeWithTies")

    /**
     * Adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).map((u, l) => l).sortBy((u, l) => l)
     * }}}
     */
    @compileTimeOnly("Method `sortBy` can only be used at compile time.")
    def sortBy[S](f: T => S): RecursiveQuery[T] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Conditionally adds an `ORDER BY` clause.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).map((u, l) => l).sortByIf(onlyWhen)((u, l) => l)
     * }}}
     */
    @compileTimeOnly("Method `sortByIf` can only be used at compile time.")
    def sortByIf[S](test: => Boolean)(f: T => S): RecursiveQuery[T] =
        throw new CompileTimeOnlyError("sortByIf")

/**
 * A hierarchical recursive query before its final projection.
 */
final class ConnectBy[T, C]:
    /**
     * Specifies the root-level condition for starting recursion.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).startWith(u => u.parentId.isEmpty).map((u, l) => (u.name, l))
     * }}}
     */
    @compileTimeOnly("Method `startWith` can only be used at compile time.")
    def startWith[F: SqlBoolean](f: T => F): ConnectBy[T, C] =
        throw new CompileTimeOnlyError("startWith")

    /**
     * Limits the recursion depth.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).maxDepth(3).map((u, l) => (u.name, l))
     * }}}
     */
    @compileTimeOnly("Method `maxDepth` can only be used at compile time.")
    def maxDepth(n: Int): ConnectBy[T, C] =
        throw new CompileTimeOnlyError("maxDepth")

    /**
     * Defines the seed projection and the step projection for the CTE row.
     * Both projections must have compatible row types.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).preMap(u => u.id)((u, id, l) => id).map((id, l) => id)
     * }}}
     */
    @compileTimeOnly("Method `preMap` can only be used at compile time.")
    def preMap[S, R](
        seed: T => S
    )(
        step: (T, S, Int) => R
    )(using union: Union[S, R]): ConnectBy[T, union.R] =
        throw new CompileTimeOnlyError("preMap")

    /**
     * Projects the final recursive query result. The callback receives the
     * current CTE row and the recursion level.
     *
     * {{{
     * from[User].connectBy((u, p) => u.parentId == p.id).map((u, l) => (u.name, l))
     * }}}
     */
    @compileTimeOnly("Method `map` can only be used at compile time.")
    def map[M](f: (C, Int) => M): RecursiveQuery[M] =
        throw new CompileTimeOnlyError("map")