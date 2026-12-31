package sqala.static.dsl.statement.query

import sqala.ast.statement.SqlQuery
import sqala.dialect.Dialect
import sqala.static.compiler.QueryCompiler
import sqala.static.dsl.{CompileTimeOnlyError, Union, Wrap}
import sqala.util.queryToString

import scala.annotation.{compileTimeOnly, publicInBinary}

/**
 * A typed SQL query with its compiled SQL AST.
 */
class Query[T](private[sqala] val query: SqlQuery):
    /**
     * Uses this query as a scalar expression.
     *
     * {{{
     * from[Post].map(p => p.userId).asExpr
     * }}}
     */
    @compileTimeOnly("Method `asExpr` can only be used at compile time.")
    def asExpr: Wrap[T, Option] =
        throw new CompileTimeOnlyError("asExpr")

    private[sqala] def sql(dialect: Dialect, standardEscapeStrings: Boolean = true): String =
        queryToString(query, dialect, standardEscapeStrings)

    /**
     * Combines two queries with `UNION`.
     *
     * {{{
     * from[User].map(u => u.id).union(from[Post].map(p => p.id))
     * }}}
     */
    @compileTimeOnly("Method `union` can only be used at compile time.")
    def union[R](query: Query[R])(using union: Union[T, R]): SetQuery[union.R] =
        throw new CompileTimeOnlyError("union")

    /**
     * Combines two queries with `UNION ALL`.
     *
     * {{{
     * from[User].map(u => u.id).unionAll(from[Post].map(p => p.id))
     * }}}
     */
    @compileTimeOnly("Method `unionAll` can only be used at compile time.")
    def unionAll[R](query: Query[R])(using union: Union[T, R]): SetQuery[union.R] =
        throw new CompileTimeOnlyError("unionAll")

    /**
     * Computes the set difference with `EXCEPT`.
     *
     * {{{
     * from[User].map(u => u.id).except(from[Post].map(p => p.id))
     * }}}
     */
    @compileTimeOnly("Method `except` can only be used at compile time.")
    def except[R](query: Query[R])(using union: Union[T, R]): SetQuery[union.R] =
        throw new CompileTimeOnlyError("except")

    /**
     * Computes the set difference with `EXCEPT ALL`.
     *
     * {{{
     * from[User].map(u => u.id).exceptAll(from[Post].map(p => p.id))
     * }}}
     */
    @compileTimeOnly("Method `exceptAll` can only be used at compile time.")
    def exceptAll[R](query: Query[R])(using union: Union[T, R]): SetQuery[union.R] =
        throw new CompileTimeOnlyError("exceptAll")

    /**
     * Computes the set intersection with `INTERSECT`.
     *
     * {{{
     * from[User].map(u => u.id).intersect(from[Post].map(p => p.id))
     * }}}
     */
    @compileTimeOnly("Method `intersect` can only be used at compile time.")
    def intersect[R](query: Query[R])(using union: Union[T, R]): SetQuery[union.R] =
        throw new CompileTimeOnlyError("intersect")

    /**
     * Computes the set intersection with `INTERSECT ALL`.
     *
     * {{{
     * from[User].map(u => u.id).intersectAll(from[Post].map(p => p.id))
     * }}}
     */
    @compileTimeOnly("Method `intersectAll` can only be used at compile time.")
    def intersectAll[R](query: Query[R])(using union: Union[T, R]): SetQuery[union.R] =
        throw new CompileTimeOnlyError("intersectAll")

object Query:
    /**
     * Compiles a DSL query and returns a renderer for the given dialect.
     *
     * {{{
     * from[User].map(u => u.name).sql(PostgresqlDialect)
     * }}}
     */
    extension [T](inline query: Query[T])
        inline def sql: QuerySql =
            new QuerySql(QueryCompiler.compileAny(query))

final class QuerySql @publicInBinary private[sqala] (
    private[sqala] val query: Query[?]
):
    /**
     * Generates the SQL string for the given dialect.
     *
     * `standardEscapeStrings` controls string literal escaping: `true` treats
     * backslashes literally (standard behavior, e.g. PostgreSQL, Oracle);
     * `false` uses backslashes as escape characters (e.g. MySQL).
     *
     * {{{
     * from[User].map(u => u.name).sql(PostgresqlDialect)
     * }}}
     */
    def apply(dialect: Dialect, standardEscapeStrings: Boolean = true): String =
        queryToString(query.query, dialect, standardEscapeStrings)