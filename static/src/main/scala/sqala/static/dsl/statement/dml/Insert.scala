package sqala.static.dsl.statement.dml

import sqala.ast.statement.SqlStatement
import sqala.dialect.Dialect
import sqala.static.compiler.QueryCompiler
import sqala.static.dsl.CompileTimeOnlyError
import sqala.static.dsl.statement.query.Query
import sqala.util.statementToString

import scala.annotation.compileTimeOnly
import scala.quoted.{Expr, Quotes, Type}

/**
 * An `INSERT` statement builder.
 */
final class Insert[T](private[sqala] val statement: SqlStatement):
    /**
     * Selects the inserted columns and their value types.
     *
     * {{{
     * insert[User].apply(u => (u.id, u.name)).values(Seq((1, "Alice")))
     * }}}
     */
    @compileTimeOnly("Method `apply` can only be used at compile time.")
    def apply[I](f: T => I): Insert[I] =
        throw new CompileTimeOnlyError("apply")

    /**
     * Provides rows for the `INSERT`.
     *
     * {{{
     * insert[User](u => (u.id, u.name)).values(Seq((1, "Alice"), (2, "Bob")))
     * }}}
     */
    @compileTimeOnly("Method `values` can only be used at compile time.")
    def values(rows: Seq[T]): Insert[T] =
        throw new CompileTimeOnlyError("values")

    /**
     * Provides a query source for the `INSERT`.
     *
     * {{{
     * insert[User](u => u.name).query(from[Other].map(o => o.name))
     * }}}
     */
    @compileTimeOnly("Method `query` can only be used at compile time.")
    def query(query: Query[T]): Insert[T] =
        throw new CompileTimeOnlyError("query")

    /**
     * Generates the SQL string for the given dialect.
     *
     * {{{
     * insert[User](u => u.name).values(Seq("Alice")).sql(PostgresqlDialect)
     * }}}
     */
    private[sqala] def sql(dialect: Dialect, standardEscapeStrings: Boolean = true): String =
        statementToString(statement, dialect, standardEscapeStrings)

object Insert:
    /**
     * Compiles a DSL `INSERT` statement and returns a renderer for the given
     * dialect.
     *
     * {{{
     * insert[User](u => u.name).values(Seq("Alice")).sql(PostgresqlDialect)
     * }}}
     */
    extension [T](inline insert: Insert[T])
        inline def sql: StatementSql =
            StatementSql.fromInsert(QueryCompiler.compile(insert))

    /**
     * Replaces the `@autoInc` field of `entity` with `id` and returns a
     * new instance. The original entity is not modified.
     *
     * {{{
     * Insert.bindGeneratedPrimaryKey(1L, User(0, "Alice"))
     * }}}
     */
    inline def bindGeneratedPrimaryKey[A](id: Long, entity: A): A =
        ${ bindGeneratedPrimaryKeyImpl[A]('id, 'entity) }

    def bindGeneratedPrimaryKeyImpl[A: Type](
        id: Expr[Long],
        entity: Expr[A]
    )(using q: Quotes): Expr[A] =
        import q.reflect.*

        val tpr = TypeRepr.of[A]
        val fields = tpr.typeSymbol.caseFields
        val ctor = tpr.typeSymbol.primaryConstructor

        val terms = fields.map: f =>
            val autoInc = f.annotations.find:
                case Apply(Select(New(TypeIdent("autoInc")), _), _) =>
                    true
                case _ =>
                    false
            if autoInc.isDefined then
                f.typeRef.asType match
                    case '[Long] =>
                        id.asTerm
                    case '[Int] =>
                        '{ $id.toInt }.asTerm
                    case _ =>
                        report.errorAndAbort("An @autoInc field must be of type Long or Int.")
            else
                Select.unique(entity.asTerm, f.name)

        New(Inferred(tpr)).select(ctor).appliedToArgs(terms).asExprOf[A]