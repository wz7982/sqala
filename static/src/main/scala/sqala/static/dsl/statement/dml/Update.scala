package sqala.static.dsl.statement.dml

import sqala.ast.statement.SqlStatement
import sqala.dialect.Dialect
import sqala.metadata.SqlBoolean
import sqala.static.compiler.QueryCompiler
import sqala.static.dsl.CompileTimeOnlyError
import sqala.util.statementToString

import scala.annotation.compileTimeOnly

/**
 * A column assignment pair produced by `:=`.
 */
final class UpdatePair

/**
 * An `UPDATE` statement builder.
 */
final class Update[T <: Product](private[sqala] val statement: SqlStatement):
    /**
     * Adds `SET column = value` assignments.
     *
     * {{{
     * update[User].set(u => u.name := "Alice")
     * }}}
     */
    @compileTimeOnly("Method `set` can only be used at compile time.")
    def set[P](f: T => P): Update[T] =
        throw new CompileTimeOnlyError("set")

    /**
     * Adds a `WHERE` clause.
     *
     * {{{
     * update[User].set(u => u.name := "Alice").where(u => u.id == 1)
     * }}}
     */
    @compileTimeOnly("Method `where` can only be used at compile time.")
    def where[F: SqlBoolean](f: T => F): Update[T] =
        throw new CompileTimeOnlyError("where")

    /**
     * Generates the SQL string for the given dialect.
     *
     * {{{
     * update[User].set(u => u.name := "Alice").where(u => u.id == 1).sql(PostgresqlDialect)
     * }}}
     */
    private[sqala] def sql(dialect: Dialect, standardEscapeStrings: Boolean = true): String =
        statementToString(statement, dialect, standardEscapeStrings)

object Update:
    /**
     * Compiles a DSL `UPDATE` statement and returns a renderer for the given
     * dialect.
     *
     * {{{
     * update[User].set(u => u.name := "Alice").where(u => u.id == 1).sql(PostgresqlDialect)
     * }}}
     */
    extension [T <: Product](inline update: Update[T])
        inline def sql: StatementSql =
            StatementSql.fromUpdate(QueryCompiler.compile(update))