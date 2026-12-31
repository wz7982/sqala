package sqala.static.compiler

import sqala.ast.expr.{SqlBinaryOperator, SqlExpr}
import sqala.ast.statement.{SqlQuery, SqlSelectItem, SqlStatement}
import sqala.ast.table.SqlTable
import sqala.metadata.{AsSqlExpr, AsSqlExprs}
import sqala.util.NonEmptyList

import scala.annotation.{implicitAmbiguous, implicitNotFound, publicInBinary}
import scala.quoted.{Expr, Quotes, Type}

/**
 * Compiles primary-key lookups and deletes for an entity type at compile
 * time.
 */
@implicitAmbiguous("Cannot resolve the primary key of this entity.")
@implicitNotFound("Cannot resolve the primary key of this entity.")
trait PrimaryKeyQueryCompiler[T]:
    /**
     * The primary key argument type (single type or tuple).
     */
    type Args

    /**
     * Builds a `SELECT` query filtered by primary key values.
     */
    def createQueryTree(x: Seq[Args], inlined: Boolean): SqlQuery

    /**
     * Builds a `DELETE` statement filtered by primary key values.
     */
    def createDeleteTree(x: Seq[Args], inlined: Boolean): SqlStatement.Delete

object PrimaryKeyQueryCompiler:
    type Aux[T, A] = PrimaryKeyQueryCompiler[T]:
        type Args = A

    transparent inline given derived[T]: Aux[T, ?] =
        ${ derivedImpl[T] }

    @publicInBinary
    private[sqala] def derivedImpl[T: Type](using q: Quotes): Expr[Aux[T, ?]] =
        import q.reflect.*

        val metadata = new CompilerMetadata(using q) {}
        val schema = metadata.tableSchema[T]
        val sym = TypeTree.of[T].symbol
        val eles = sym.caseFields
        val pkFields = schema.primaryKeyFields

        if pkFields.isEmpty then
            report.errorAndAbort("The entity does not have a primary key field.")

        val pkColumnNames =
            schema.fields.toList
                .zip(schema.columns.toList)
                .filter((f, _) => pkFields.contains(f))
                .map((_, c) => c)

        val pkEles = eles.filter(e => pkFields.contains(e.name))

        val types = pkEles.map: e =>
            e.termRef.typeSymbol.typeRef

        def typesToTupleType(list: List[TypeRepr]): TypeRepr =
            list match
                case x :: xs =>
                    val remaining = typesToTupleType(xs)
                    x.asType match
                        case '[h] =>
                            remaining.asType match
                                case '[type t <: Tuple; t] =>
                                    TypeRepr.of[h *: t]
                case Nil =>
                    TypeRepr.of[EmptyTuple]

        val tpe =
            if types.size == 1 then types.head.asType
            else
                typesToTupleType(types).asType

        val pkColumnNamesExpr = Expr.ofList(pkColumnNames.map(Expr(_)))
        val tableNameExpr = Expr(schema.tableName)
        val columnsExpr = Expr.ofList(schema.columns.toList.map(Expr(_)))

        val converter = tpe match
            case '[type t <: Tuple; t] =>
                val instanceOption = Expr.summon[AsSqlExprs[t]]
                val instance =
                    if instanceOption.isDefined then
                        instanceOption.get
                    else
                        report.errorAndAbort(
                            s"Cannot derive PrimaryKeyQueryCompiler for ${Type.show[T]}: no AsSqlExprs instance for the primary key type ${Type.show[t]} (columns: ${pkColumnNames.mkString(", ")})."
                        )
                '{ (x: t, inlined: Boolean) => $instance.asSqlExprs(x, inlined) }
            case '[t] =>
                val instanceOption = Expr.summon[AsSqlExpr[t]]
                val instance =
                    if instanceOption.isDefined then
                        instanceOption.get
                    else
                        report.errorAndAbort(
                            s"Cannot derive PrimaryKeyQueryCompiler for ${Type.show[T]}: cannot use ${Type.show[t]} as the value of primary key column ${pkColumnNames.mkString(", ")}."
                        )
                '{ (x: t, inlined: Boolean) => List($instance.asSqlExpr(x, inlined)) }

        tpe match
            case '[t] =>
                val typedConverter = converter.asExprOf[(t, Boolean) => List[SqlExpr]]
                '{
                    val pk = new PrimaryKeyQueryCompiler[T]:
                        type Args = t

                        def createInfo(x: Seq[Args], inlined: Boolean): (SqlExpr, SqlTable.Ident) =
                            val sqlConditions = x.map: p =>
                                val sqlValues = $typedConverter(p, inlined)
                                val sqlConditions = $pkColumnNamesExpr.zip(sqlValues).map: (n, v) =>
                                    SqlExpr.Binary(SqlExpr.Column(None, n), SqlBinaryOperator.Equal, v)
                                sqlConditions
                                    .reduce: (x, y) =>
                                        SqlExpr.Binary(x, SqlBinaryOperator.And, y)
                            val sqlCondition =
                                if sqlConditions.isEmpty then SqlExpr.BooleanLiteral(false)
                                else sqlConditions.reduce((x, y) => SqlExpr.Binary(x, SqlBinaryOperator.Or, y))
                            val table: SqlTable.Ident = SqlTable.Ident($tableNameExpr, None, None, None, None)
                            (sqlCondition, table)

                        def createQueryTree(x: Seq[Args], inlined: Boolean): SqlQuery =
                            val (sqlCondition, table) = createInfo(x, inlined)
                            val columns = $columnsExpr.map(n => SqlSelectItem.Expr(SqlExpr.Column(None, n), None))
                            SqlQuery.Select(
                                None,
                                NonEmptyList(columns.head, columns.tail),
                                table :: Nil,
                                Some(sqlCondition),
                                None,
                                None,
                                Nil,
                                None,
                                Nil,
                                None,
                                None
                            )

                        def createDeleteTree(x: Seq[Args], inlined: Boolean): SqlStatement.Delete =
                            val (sqlCondition, table) = createInfo(x, inlined)
                            SqlStatement.Delete(
                                table,
                                Some(sqlCondition)
                            )

                    pk
                }.asExprOf[Aux[T, t]]