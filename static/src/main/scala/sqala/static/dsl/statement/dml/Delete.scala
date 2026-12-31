package sqala.static.dsl.statement.dml

import sqala.ast.statement.SqlStatement
import sqala.dialect.Dialect
import sqala.metadata.SqlBoolean
import sqala.static.compiler.QueryCompiler
import sqala.static.dsl.CompileTimeOnlyError
import sqala.util.statementToString

import scala.annotation.compileTimeOnly

/**
 * A `DELETE` statement builder.
 */
final class Delete[T <: Product](private[sqala] val statement: SqlStatement):
    /**
     * Adds a `WHERE` clause.
     *
     * {{{
     * delete[User].where(u => u.id == 1)
     * }}}
     */
    @compileTimeOnly("Method `where` can only be used at compile time.")
    def where[F: SqlBoolean](f: T => F): Delete[T] =
        throw new CompileTimeOnlyError("where")

    /**
     * Generates the SQL string for the given dialect.
     *
     * {{{
     * delete[User].where(u => u.id == 1).sql(PostgresqlDialect)
     * }}}
     */
    private[sqala] def sql(dialect: Dialect, standardEscapeStrings: Boolean = true): String =
        statementToString(statement, dialect, standardEscapeStrings)

object Delete:
    /**
     * Compiles a DSL `DELETE` statement and returns a renderer for the given
     * dialect.
     *
     * {{{
     * delete[User].where(u => u.id == 1).sql(PostgresqlDialect)
     * }}}
     */
    extension [T <: Product](inline delete: Delete[T])
        inline def sql: StatementSql =
            StatementSql.fromDelete(QueryCompiler.compile(delete))