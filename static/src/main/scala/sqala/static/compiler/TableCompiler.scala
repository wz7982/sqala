package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.statement.SqlQuery
import sqala.ast.table.*
import sqala.metadata.AsSqlExprs
import sqala.util.NonEmptyList

import scala.quoted.*

/**
 * Compiles typed DSL table sources into quoted runtime SQL table ASTs and
 * row bindings using metadata produced by the main query compiler.
 */
private[sqala] trait TableCompiler:
    this: CompilerMetadata & ExprCompiler & MatchRecognizeCompiler & JsonTableCompiler & FuncTableCompiler & GraphTableCompiler =>

    import this.quotes.reflect.*

    def compileTableSource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        withInlineCallSite(term):
            compileTableSourceInner(term, tableMetadata)

    private def compileTableSourceInner(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val stripped = strip(term)
        if isMatchRecognizeTable(stripped.tpe) then
            compileMatchRecognizeSource(stripped, tableMetadata, (term, metadata) => compileTableSource(term, metadata))
        else if isJsonTableSource(stripped.tpe) then
            compileJsonTableSource(stripped, tableMetadata)
        else if isFuncTableSource(stripped.tpe) then
            compileTableFunctionSource(stripped, tableMetadata)
        else if isGraphTableSource(stripped.tpe) then
            compileGraphTableSource(stripped, tableMetadata)
        else compileCteSource(stripped, tableMetadata).getOrElse:
            if isQueryTerm(stripped) then
                compileSubquerySource(stripped, tableMetadata)
            else if seqElementType(stripped.tpe).isDefined then
                compileValuesSource(stripped, tableMetadata)
            else if tupleSourceTerms(stripped).isDefined then
                compileTupleSource(stripped, tableMetadata)
            else
                compileEntitySource(stripped, tableMetadata)

    private def isMatchRecognizeTable(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.typeSymbol.fullName == "sqala.static.dsl.table.MatchRecognizeTable"

    private def isJsonTableSource(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.typeSymbol.fullName == "sqala.static.dsl.table.JsonTableSource"

    private def isFuncTableSource(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.typeSymbol.fullName == "sqala.static.dsl.FuncTable"

    private def isGraphTableSource(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.typeSymbol.fullName == "sqala.static.dsl.table.GraphTable"

    private def tupleSourceTerms(term: Term): Option[List[Term]] =
        tupleTypeElements(term.tpe.widen.dealias) match
            case Some(types) if types.length > 1 =>
                directTupleTerms(term, types.length)
            case _ =>
                None

    private def compileTupleSource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val elements = tupleSourceTerms(term)
            .getOrElse(queryError("could not decompose tuple table source"))
        val operandMetadata = tableMetadata.copy(rowTypeHint = None)
        val compiled = elements.map(element => compileTableSource(element, operandMetadata))
        compiled.reduceRight: (left, right) =>
            val table: Expr[SqlTable] = '{
                SqlTable.Join(
                    ${left.table},
                    SqlJoinType.Cross,
                    ${right.table},
                    None
                )
            }
            TableSource(
                table,
                combineJoinBindings(left.binding, right.binding),
                combineKind(List(left.outerKind, right.outerKind))
            )

    private def compileValuesSource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val elementType = seqElementType(term.tpe)
            .orElse(tableMetadata.rowTypeHint)
            .getOrElse(queryError("requires an element type for a `values` table source"))
        elementType.asType match
            case '[item] =>
                val metadata = tableSchema[item]
                val symbol = elementType.dealias.typeSymbol
                val fields = symbol.caseFields
                if fields.isEmpty then
                    queryError("`values` rows must be case classes")
                val columnPairs = metadata.fields.toList.zip(metadata.columns.toList)
                val columnByField = columnPairs.toMap
                val columnAliases = columnPairs.map(_._2)
                val sourceExpr = term.asExprOf[scala.collection.Seq[item]]
                val fieldTypes = fields.map(elementType.memberType)
                val tupleType = tupleTypeOf(fieldTypes)
                val rowsExpr: Expr[List[List[SqlExpr]]] =
                    tupleType.asType match
                        case '[tupleElements] =>
                            val converter = Expr.summon[AsSqlExprs[tupleElements]].getOrElse(
                                queryError(
                                    s"`values` row type ${Type.show[item]} cannot be converted to SQL values"
                                )
                            )
                            def rowExpr(row: Expr[item]): Expr[List[SqlExpr]] =
                                asSqlExprsOfTuple(row, fields, converter)
                            '{
                                val rows = $sourceExpr.toList
                                require(rows.nonEmpty, "`values` requires at least one row.")
                                rows.map: row =>
                                    ${ rowExpr('row) }
                            }
                val alias = tableMetadata.nextTableAlias()
                val columnsExpr = listOfStrings(columnAliases)
                val valuesAst: Expr[SqlQuery.Values] = '{
                    val rows = $rowsExpr
                    val nonEmptyRows = rows.map: row =>
                        row match
                            case head :: tail =>
                                new NonEmptyList[SqlExpr](head, tail)
                            case Nil =>
                                throw new IllegalArgumentException("`values` rows require at least one column.")
                    SqlQuery.Values(
                        new NonEmptyList[NonEmptyList[SqlExpr]](nonEmptyRows.head, nonEmptyRows.tail),
                        Nil,
                        None
                    )
                }
                val table: Expr[SqlTable] = '{
                    SqlTable.Subquery(
                        false,
                        $valuesAst,
                        Some(SqlTableAlias($alias, $columnsExpr)),
                        None
                    )
                }
                val bindingFields = fields.map: field =>
                    val fieldType = elementType.memberType(field)
                    val columnName = columnByField.getOrElse(
                        field.name,
                        queryError(s"could not resolve column for field `${field.name}`")
                    )
                    val expr: Expr[SqlExpr] = '{
                        SqlExpr.Column(Some($alias), ${Expr(columnName)})
                    }
                    field.name -> RowTree.Leaf(
                        ScalarExpr(
                            expr,
                            fieldType,
                            kind = ExprKind.Column(tableMetadata.level),
                            columnName = Some(columnName)
                        )
                    )
                TableSource(table, RowTree.Struct(bindingFields))

    private def compileCteSource(
        term: Term,
        tableMetadata: TableMetadata
    ): Option[TableSource] =
        val tupleInfo = term match
            case Select(qualifier: Ident, name) if name.startsWith("_") =>
                for
                    index <- name.drop(1).toIntOption
                    definitions <- tupleTableRefs.get(qualifier.symbol)
                    definition <- definitions.lift(index - 1)
                yield definition
            case Apply(TypeApply(Select(qualifier: Ident, "apply"), _), List(Literal(IntConstant(index)))) =>
                tupleTableRefs.get(qualifier.symbol).flatMap(_.lift(index))
            case Apply(Select(qualifier: Ident, "apply"), List(Literal(IntConstant(index)))) =>
                tupleTableRefs.get(qualifier.symbol).flatMap(_.lift(index))
            case _ =>
                None
        val symbol = term match
            case ident: Ident =>
                Some(ident.symbol)
            case select: Select =>
                Some(select.symbol)
            case _ =>
                None
        tupleInfo.orElse(symbol.flatMap(tableRefs.get)).map: info =>
            val alias = tableMetadata.nextTableAlias()
            val table: Expr[SqlTable] = '{
                SqlTable.Ident(
                    ${Expr(info.name)},
                    Some(SqlTableAlias($alias, Nil)),
                    None,
                    None,
                    None
                )
            }
            TableSource(table, shapeToBinding(info.outputShape, alias, tableMetadata.level))

    private def compileSubquerySource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val state = tableMetadata.compileQuery(term)
        val alias = tableMetadata.nextTableAlias()
        val innerQuery: Expr[SqlQuery] = queryAstExpr(state.ast)
        val table: Expr[SqlTable] = '{
            SqlTable.Subquery(
                false,
                $innerQuery,
                Some(SqlTableAlias($alias, Nil)),
                None
            )
        }
        TableSource(
            table,
            shapeToBinding(state.outputShape, alias, tableMetadata.level),
            excludeCurrentLevelKind(state.outerKind, tableMetadata.level)
        )

    private def compileEntitySource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val entityType = entityTypeOf(term).orElse(tableMetadata.rowTypeHint)
            .getOrElse(queryError("requires an entity table source"))
        compileEntitySourceType(entityType, tableMetadata)

    def compileEntitySourceType(
        entityType: TypeRepr,
        tableMetadata: TableMetadata
    ): TableSource =
        val alias = tableMetadata.nextTableAlias()
        val (metadata, binding) = entityRowBinding(
            entityType,
            alias,
            tableMetadata.level,
            "entity"
        )
        val table: Expr[SqlTable] = '{
            SqlTable.Ident(
                ${Expr(metadata.tableName)},
                Some(SqlTableAlias($alias, Nil)),
                None,
                None,
                None
            )
        }
        TableSource(table, binding)

    private def entityTypeOf(term: Term): Option[TypeRepr] =
        def fromTable(tpe: TypeRepr): Option[TypeRepr] =
            val tableSymbol = Symbol.requiredClass("sqala.static.dsl.table.Table")
            tpe.widen.dealias.baseType(tableSymbol) match
                case AppliedType(constructor, List(entityType)) if constructor.typeSymbol == tableSymbol =>
                    Some(entityType)
                case _ =>
                    None

        def fromSymbol(symbol: Symbol): Option[TypeRepr] =
            if !symbol.exists then None
            else if symbol.flags.is(Flags.Module) then
                val companion = symbol.companionClass
                if companion.exists then Some(companion.typeRef) else None
            else
                val companion = symbol.companionClass
                if companion.exists && companion.flags.is(Flags.Case) then
                    Some(companion.typeRef)
                else if symbol.flags.is(Flags.Case) && !isTupleSymbol(symbol) then
                    Some(symbol.typeRef)
                else None
        val stripped = strip(term)
        val symbolCandidates = List(
            stripped match
                case ident @ Ident(_) =>
                    Some(ident.symbol)
                case select @ Select(_, _) =>
                    Some(select.symbol)
                case _ =>
                    None
            ,
            Some(stripped.tpe.widen.typeSymbol),
            Some(stripped.tpe.typeSymbol)
        ).flatten

        fromTable(stripped.tpe)
            .orElse(symbolCandidates.iterator.flatMap(fromSymbol).nextOption())

    private def isTupleSymbol(symbol: Symbol): Boolean =
        symbol.fullName.startsWith("scala.Tuple")