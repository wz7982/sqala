package sqala.static.dsl.statement.dml

import sqala.ast.statement.SqlStatement
import sqala.dialect.Dialect
import sqala.util.statementToString

import scala.annotation.publicInBinary

final class StatementSql @publicInBinary private[sqala] (
    private[sqala] val statement: SqlStatement
):
    /**
     * Generates the SQL string for the given dialect.
     *
     * `standardEscapeStrings` controls string literal escaping: `true` treats
     * backslashes literally (standard behavior, e.g. PostgreSQL, Oracle);
     * `false` uses backslashes as escape characters (e.g. MySQL).
     *
     * {{{
     * insert[User](u => u.name).values(Seq("Alice")).sql(PostgresqlDialect)
     * }}}
     */
    def apply(dialect: Dialect, standardEscapeStrings: Boolean = true): String =
        statementToString(statement, dialect, standardEscapeStrings)

object StatementSql:
    @publicInBinary
    private[sqala] def fromInsert(insert: Insert[?]): StatementSql =
        new StatementSql(insert.statement)

    @publicInBinary
    private[sqala] def fromUpdate(update: Update[?]): StatementSql =
        new StatementSql(update.statement)

    @publicInBinary
    private[sqala] def fromDelete(delete: Delete[?]): StatementSql =
        new StatementSql(delete.statement)