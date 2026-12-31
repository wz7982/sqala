package sqala.jdbc

import sqala.ast.expr.{SqlBinaryOperator, SqlExpr}
import sqala.ast.statement.{SqlInsertMode, SqlStatement, SqlUpdateSetPair}
import sqala.ast.table.{SqlTable, SqlTableAlias}
import sqala.metadata.AsSqlExprs
import sqala.static.compiler.CompilerMetadata
import sqala.util.NonEmptyList

import scala.compiletime.summonInline
import scala.deriving.Mirror
import scala.quoted.*

private[sqala] final case class EntitySchema(
    tableName: String,
    primaryKeyFields: List[String],
    incrementField: Option[String],
    columns: List[String],
    fields: List[String]
)

private[sqala] object JdbcEntityDml:
    private def isNullExpression(expression: SqlExpr): Boolean =
        expression match
            case SqlExpr.Cast(SqlExpr.NullLiteral, _) =>
                true
            case SqlExpr.TypedNullLiteral(_) =>
                true
            case SqlExpr.InlinedLiteral(SqlExpr.TypedNullLiteral(_)) =>
                true
            case _ =>
                false

    inline def entitySchema[A]: EntitySchema =
        ${ entitySchemaImpl[A] }

    private def entitySchemaImpl[A: Type](using q: Quotes): Expr[EntitySchema] =
        val metadata = new CompilerMetadata(using q) {}
        val schema = metadata.tableSchema[A]
        val incrementExpr = schema.incrementField match
            case Some(value) =>
                '{ Some(${Expr(value)}) }
            case None =>
                '{ None }
        '{
            EntitySchema(
                ${Expr(schema.tableName)},
                ${Expr.ofList(schema.primaryKeyFields.map(Expr(_)))},
                $incrementExpr,
                ${Expr.ofList(schema.columns.toList.map(Expr(_)))},
                ${Expr.ofList(schema.fields.toList.map(Expr(_)))}
            )
        }

    inline def insertStatement[A <: Product](entity: A)(using
        m: Mirror.ProductOf[A]
    ): SqlStatement.Insert =
        val schema = entitySchema[A]
        val data: m.MirroredElemTypes = Tuple.fromProductTyped(entity)
        val expressions = summonInline[AsSqlExprs[m.MirroredElemTypes]].asSqlExprs(data, false)
        val pairs = schema.fields.zip(schema.columns).zip(expressions).map: (fieldColumn, expression) =>
            (fieldColumn._1, fieldColumn._2, expression)
        val selected = pairs.filterNot: (field, _, _) =>
            schema.incrementField.contains(field)
        require(selected.nonEmpty, "`insert` requires at least one insertable column.")
        val table: SqlTable.Ident = SqlTable.Ident(schema.tableName, None, None, None, None)
        val columns = selected.map(_._2)
        val row = selected.map(_._3)
        val values = new NonEmptyList[SqlExpr](row.head, row.tail)
        SqlStatement.Insert(
            table,
            columns,
            SqlInsertMode.Values(new NonEmptyList[NonEmptyList[SqlExpr]](values, Nil))
        )

    inline def insertBatchStatement[A <: Product](entities: Seq[A])(using
        m: Mirror.ProductOf[A]
    ): SqlStatement.Insert =
        val schema = entitySchema[A]
        val converter = summonInline[AsSqlExprs[m.MirroredElemTypes]]
        val fieldColumns = schema.fields.zip(schema.columns)
        val selectedFieldColumns = fieldColumns.filterNot: (field, _) =>
            schema.incrementField.contains(field)
        require(selectedFieldColumns.nonEmpty, "`insert` requires at least one insertable column.")
        val rows = entities.toList.map: entity =>
            val data: m.MirroredElemTypes = Tuple.fromProductTyped(entity)
            val expressions = converter.asSqlExprs(data, false)
            val pairs = fieldColumns.zip(expressions).map: (fieldColumn, expression) =>
                (fieldColumn._1, fieldColumn._2, expression)
            pairs.filterNot((field, _, _) => schema.incrementField.contains(field)).map(_._3)
        require(rows.nonEmpty, "`insert` requires at least one row.")
        val nonEmptyRows = rows.map: row =>
            require(row.nonEmpty, "`insert` requires at least one row.")
            new NonEmptyList[SqlExpr](row.head, row.tail)
        val table: SqlTable.Ident = SqlTable.Ident(schema.tableName, None, None, None, None)
        SqlStatement.Insert(
            table,
            selectedFieldColumns.map(_._2),
            SqlInsertMode.Values(new NonEmptyList[NonEmptyList[SqlExpr]](nonEmptyRows.head, nonEmptyRows.tail))
        )

    inline def updateStatement[A <: Product](
        entity: A,
        skipNone: Boolean
    )(using m: Mirror.ProductOf[A]): Option[SqlStatement.Update] =
        val schema = entitySchema[A]
        require(schema.primaryKeyFields.nonEmpty, "Update table must have at least one primary key column.")
        val data: m.MirroredElemTypes = Tuple.fromProductTyped(entity)
        val expressions = summonInline[AsSqlExprs[m.MirroredElemTypes]].asSqlExprs(data, false)
        val pairs = schema.fields.zip(schema.columns).zip(expressions).map: (fieldColumn, expression) =>
            (fieldColumn._1, fieldColumn._2, expression)
        val setPairs = pairs
            .filterNot((field, _, _) => schema.primaryKeyFields.contains(field))
            .filter: (_, _, expression) =>
                !skipNone || !isNullExpression(expression)
            .map: (_, column, expression) =>
                SqlUpdateSetPair(column, expression)
        if setPairs.isEmpty then None
        else
            val conditions = pairs
                .filter((field, _, _) => schema.primaryKeyFields.contains(field))
                .map: (_, column, expression) =>
                    SqlExpr.Binary(
                        SqlExpr.Column(Some("t1"), column),
                        SqlBinaryOperator.Equal,
                        expression
                    )
            val condition = Some(conditions.reduce((left, right) =>
                SqlExpr.Binary(left, SqlBinaryOperator.And, right)
            ))
            val table: SqlTable.Ident = SqlTable.Ident(
                schema.tableName,
                Some(SqlTableAlias("t1", Nil)),
                None,
                None,
                None
            )
            Some(
                SqlStatement.Update(
                    table,
                    new NonEmptyList[SqlUpdateSetPair](setPairs.head, setPairs.tail),
                    condition
                )
            )

    inline def upsertStatement[A <: Product](entity: A)(using
        m: Mirror.ProductOf[A]
    ): SqlStatement.Upsert =
        val schema = entitySchema[A]
        val primaryKeys = schema.columns.zip(schema.fields)
            .filter((_, field) => schema.primaryKeyFields.contains(field))
            .map(_._1)
        require(primaryKeys.nonEmpty, "Save table must have at least one primary key column.")
        val updateColumns = schema.columns.zip(schema.fields)
            .filterNot((_, field) => schema.primaryKeyFields.contains(field))
            .map(_._1)
        require(updateColumns.nonEmpty, "Save table must have at least one update column.")
        val data: m.MirroredElemTypes = Tuple.fromProductTyped(entity)
        val expressions = summonInline[AsSqlExprs[m.MirroredElemTypes]].asSqlExprs(data, false)
        require(expressions.nonEmpty, "Save table must have at least one column.")
        val table: SqlTable.Ident = SqlTable.Ident(schema.tableName, None, None, None, None)
        SqlStatement.Upsert(
            table,
            new NonEmptyList[String](schema.columns.head, schema.columns.tail),
            new NonEmptyList[SqlExpr](expressions.head, expressions.tail),
            new NonEmptyList[String](primaryKeys.head, primaryKeys.tail),
            new NonEmptyList[String](updateColumns.head, updateColumns.tail)
        )