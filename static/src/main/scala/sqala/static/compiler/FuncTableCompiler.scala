package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.table.*

import scala.quoted.*

/**
 * Compiles annotated table function calls into SQL function table ASTs
 * and row bindings.
 */
private[sqala] trait FuncTableCompiler:
    this: CompilerMetadata & ExprCompiler =>

    import this.quotes.reflect.*

    def compileTableFunctionSource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val normalized = normalizeTerm(term, Map.empty)
        val call = decomposeCall(normalized)
            .getOrElse(queryError("received an invalid table function source"))
        val (functionName, withOrdinality) = tableFunctionAnnotation(call.symbol)
            .getOrElse(queryError("table function calls must be annotated with `@tableFunction`"))
        if functionName.isEmpty then
            queryError("`@tableFunction` requires a non-empty function name")
        val argumentTerms = explicitCallArguments(call).map(unwrapNamedArg)
        val expressionMetadata = ExpressionMetadata(
            env = tableMetadata.outerEnv,
            operation = "tableFunction",
            compileQuery = term => tableMetadata.compileQueryWithEnv(term, Map.empty),
            level = tableMetadata.level
        )
        val compiledArguments = argumentTerms.map: argument =>
            val compiled = compileExpr(argument, expressionMetadata)
            validateSimpleClause(compiled, expressionMetadata)
            compiled.expr
        val alias = tableMetadata.nextTableAlias()
        val rowType = tableFunctionRowType(term.tpe)
        val (columns, binding) = compileTableFunctionRow(rowType, alias, tableMetadata.level)
        val argumentListExpr = listOf(compiledArguments)
        val columnAliasesExpr = listOfStrings(columns)
        val table: Expr[SqlTable] = '{
            SqlTable.Func(
                false,
                ${ Expr(functionName) },
                $argumentListExpr,
                ${ Expr(withOrdinality) },
                Some(SqlTableAlias($alias, $columnAliasesExpr)),
                None
            )
        }
        TableSource(table, binding)

    private def tableFunctionRowType(tpe: TypeRepr): TypeRepr =
        val symbol = Symbol.requiredClass("sqala.static.dsl.FuncTable")
        tpe.widen.dealias.baseType(symbol) match
            case AppliedType(_, List(row)) =>
                row
            case _ =>
                queryError("could not determine the table function row type")

    private def compileTableFunctionRow(
        rowType: TypeRepr,
        alias: Expr[String],
        level: Int
    ): (List[String], RowTree[ScalarExpr]) =
        val normalized = normalizeValueType(rowType)
        namedTupleInfo(normalized) match
            case Some((labels, valueTypes)) =>
                val fields = labels.zip(valueTypes).map: (label, valueType) =>
                    label -> RowTree.Leaf(
                        ScalarExpr(
                            '{ SqlExpr.Column(Some($alias), ${ Expr(label) }) },
                            valueType,
                            kind = ExprKind.Column(level),
                            columnName = Some(label)
                        )
                    )
                (labels, RowTree.Struct(fields))
            case None =>
                val (schema, binding) = entityRowBinding(
                    rowType,
                    alias,
                    level,
                    "table function row"
                )
                (schema.columns.toList, binding)

    private def tableFunctionAnnotation(symbol: Symbol): Option[(String, Boolean)] =
        symbol.annotations.iterator.flatMap: annotation =>
            if annotation.tpe.typeSymbol.name == "tableFunction" then
                val args = annotationArgumentTerms(annotation)
                args match
                    case name :: rest =>
                        annotationString(name).map: functionName =>
                            val withOrdinality =
                                rest.headOption.flatMap(annotationBoolean).getOrElse(false)
                            (functionName, withOrdinality)
                    case Nil =>
                        None
            else None
        .nextOption()