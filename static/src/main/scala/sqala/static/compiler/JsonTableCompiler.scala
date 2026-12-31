package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.table.*
import sqala.metadata.AsSqlExpr

import scala.collection.mutable.ListBuffer
import scala.quoted.*

/**
 * Compiles JSON_TABLE DSL table sources into SQL table ASTs and row
 * bindings.
 */
private[sqala] trait JsonTableCompiler:
    this: CompilerMetadata & ExprCompiler =>

    import this.quotes.reflect.*

    private final class JsonColumnState(
        var cursor: Int,
        val columns: ListBuffer[Expr[SqlJsonColumn]]
    )

    def compileJsonTableSource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val normalized = normalizeTerm(term, Map.empty)
        val call = decomposeCall(normalized)
            .filter(_.name == "jsonTable")
            .getOrElse(queryError("received an invalid `jsonTable` table source"))
        val args = callArguments(call)
        val exprTerm = args.getOrElse("expr", queryError("`jsonTable` requires an expression"))
        val pathTerm = args.getOrElse("path", queryError("`jsonTable` requires a path"))
        val columnsTerm = args.getOrElse("columns", queryError("`jsonTable` requires `columns`"))

        val metadata = ExpressionMetadata(
            env = tableMetadata.outerEnv,
            operation = "jsonTable",
            compileQuery = term => tableMetadata.compileQueryWithEnv(term, Map.empty),
            level = tableMetadata.level
        )

        val exprCompiled = compileExpr(exprTerm, metadata)
        validateSimpleClause(exprCompiled, metadata)
        val pathExpr = compileStringExpr(pathTerm, metadata, "`jsonTable` path")

        val pathAliasExpr: Expr[Option[String]] =
            args.get("pathAlias") match
                case None =>
                    '{ None }
                case Some(term) if avoidDefaultArgument(term) =>
                    '{ None }
                case Some(term) =>
                    literalString(term) match
                        case Some("") =>
                            '{ None }
                        case Some(value) =>
                            '{ Some(${ Expr(value) }) }
                        case None =>
                            semanticError(
                                "jsonTable",
                                "`jsonTable` path alias must be a string literal.",
                                originOf(term)
                            )

        val passingExprs =
            args.get("passing") match
                case None =>
                    Nil
                case Some(term) if avoidDefaultArgument(term) || isEmptyTupleTerm(term) =>
                    Nil
                case Some(term) =>
                    compileJsonPassingPairs(term, metadata, validate = true).map(_.item)

        val tableOnErrorExpr =
            args.get("onError") match
                case None =>
                    '{ None }
                case Some(term) if avoidDefaultArgument(term) =>
                    '{ None }
                case Some(term) =>
                    compileJsonTableError(term)

        val state = JsonColumnState(0, ListBuffer.empty)
        val columnsCall = decomposeCall(dereference(columnsTerm))
            .filter(_.name == "columns")
            .getOrElse(queryError("`jsonTable` requires a `columns(...)` call"))
        val columnsArgs = callArguments(columnsCall)
        val namedTupleTerm = columnsArgs.get("c")
            .orElse(columnsArgs.values.headOption)
            .getOrElse(queryError("`columns` requires a named tuple argument"))
        compileColumnTuple(namedTupleTerm, metadata, state)

        val sqlColumns = state.columns.toList
        if sqlColumns.isEmpty then
            queryError("`jsonTable` columns must contain at least one column")

        val alias = tableMetadata.nextTableAlias()
        val columnsExpr = nonEmptyListOf(
            sqlColumns,
            "`jsonTable` columns must contain at least one column"
        )
        val passingListExpr = listOf(passingExprs)
        val tableExpr: Expr[SqlTable] = '{
            SqlTable.Json(
                false,
                ${ exprCompiled.expr },
                $pathExpr,
                $pathAliasExpr,
                $passingListExpr,
                $columnsExpr,
                $tableOnErrorExpr,
                Some(SqlTableAlias($alias, Nil)),
                None
            )
        }

        val sourceRowType = jsonTableRowType(term.tpe)
        val (labels, valueTypes) = namedTupleInfo(normalizeValueType(sourceRowType))
            .getOrElse(queryError("could not determine the `jsonTable` row type"))
        if labels.length != state.cursor then
            queryError(
                s"`jsonTable` column count mismatch: expected ${labels.length}, found ${state.cursor}"
            )
        val bindingFields = labels.zip(valueTypes).zipWithIndex.map:
            case ((label, valueType), index) =>
                val columnAlias = s"c${index + 1}"
                val columnExpr: Expr[SqlExpr] =
                    '{ SqlExpr.Column(Some($alias), ${ Expr(columnAlias) }) }
                label -> RowTree.Leaf(
                    ScalarExpr(
                        columnExpr,
                        valueType,
                        kind = ExprKind.Column(tableMetadata.level),
                        columnName = Some(columnAlias)
                    )
                )
        TableSource(tableExpr, RowTree.Struct(bindingFields))

    private def jsonTableRowType(tpe: TypeRepr): TypeRepr =
        val sourceSymbol = Symbol.requiredClass("sqala.static.dsl.table.JsonTableSource")
        tpe.widen.dealias.baseType(sourceSymbol) match
            case AppliedType(_, List(row)) =>
                row
            case _ =>
                queryError("could not determine the `jsonTable` row type")

    private def compileStringExpr(
        term: Term,
        metadata: ExpressionMetadata,
        subject: String
    ): Expr[SqlExpr] =
        val compiled = compileExpr(term, metadata, forceInlined = true)
        requireStringExpression(term, metadata, subject)
        compiled.expr

    private def compileJsonTableError(term: Term): Expr[Option[SqlJsonErrorBehavior]] =
        helperName(term) match
            case "unsetOnError" =>
                '{ None }
            case "errorOnError" =>
                '{ Some(SqlJsonErrorBehavior.Error) }
            case "emptyOnError" =>
                '{ Some(SqlJsonErrorBehavior.Empty) }
            case "emptyArrayOnError" =>
                '{ Some(SqlJsonErrorBehavior.EmptyArray) }
            case _ =>
                semanticError(
                    "jsonTable",
                    "The `jsonTable` `onError` clause accepts `errorOnError`, `emptyOnError`, or `emptyArrayOnError`.",
                    originOf(term)
                )

    private def helperName(term: Term): String =
        val stripped = unwrapNamedArg(term)
        val name =
            decomposeCall(stripped) match
                case Some(call) if isDslCall(call) =>
                    call.name
                case _ =>
                    try
                        stripped.symbol.name
                    catch
                        case _: Throwable =>
                            ""
        if name.nonEmpty then name
        else semanticError("jsonTable", "expects a JSON behavior value.", originOf(stripped))

    private def compileColumnTuple(
        namedTupleTerm: Term,
        metadata: ExpressionMetadata,
        state: JsonColumnState
    ): Unit =
        val stripped = unwrapNamedArg(namedTupleTerm)
        val ntType = normalizeValueType(stripped.tpe.widen)
        val (labels, _) = namedTupleInfo(ntType)
            .getOrElse(queryError("`jsonTable` columns must be a named tuple"))
        if labels.isEmpty then
            queryError("`jsonTable` columns must contain at least one column")
        val terms = extractNamedTupleTerms(stripped, labels.length, "jsonTable")
        labels.zip(terms).foreach: (label, term) =>
            compileColumn(label, term, metadata, state)

    private def compileColumn(
        label: String,
        term: Term,
        metadata: ExpressionMetadata,
        state: JsonColumnState
    ): Unit =
        val stripped = unwrapNamedArg(term)
        val call = decomposeCall(stripped)
            .getOrElse(queryError(s"invalid `jsonTable` column `$label`"))
        call.name match
            case "ordinalColumn" =>
                state.cursor += 1
                val alias = s"c${state.cursor}"
                state.columns += '{ SqlJsonColumn.Ordinality(${ Expr(alias) }) }
            case "pathColumn" =>
                compilePathColumn(stripped, call, metadata, state)
            case "existsColumn" =>
                compileExistsColumn(call, metadata, state)
            case "nestedColumns" =>
                compileNestedColumns(call, metadata, state)
            case other =>
                semanticError(
                    "jsonTable",
                    s"Unsupported `jsonTable` column `$other`.",
                    originOf(stripped)
                )

    private def compilePathColumn(
        term: Term,
        call: Call,
        metadata: ExpressionMetadata,
        state: JsonColumnState
    ): Unit =
        val typeArg = baseTypeArgs(term.tpe, "sqala.static.dsl.table.JsonPathColumn")
            .flatMap(_.headOption)
            .getOrElse(queryError("could not determine the `pathColumn` type"))
        typeArg.asType match
            case '[t] =>
                val sqlTypeInstance = Expr.summon[AsSqlExpr[t]]
                    .getOrElse(queryError(s"`pathColumn` type ${Type.show[t]} is not supported"))
                val sqlType: Expr[SqlType] = '{ $sqlTypeInstance.sqlType }
                val args = callArguments(call)
                val pathTerm = args.getOrElse("path", queryError("`pathColumn` requires a path"))
                val pathExpr = compileStringExpr(pathTerm, metadata, "`pathColumn` path")
                val formatExpr = compileJsonOutputFormat(args.get("format"))
                val wrapperExpr = compileJsonWrapper(args.get("wrapper"))
                val quotesExpr = compileJsonQuotes(args.get("quotes"))
                val onEmptyExpr = compileJsonColumnEmpty(
                    args.get("onEmpty"),
                    TypeRepr.of[t],
                    metadata,
                    "pathColumn"
                )
                val onErrorExpr = compileJsonColumnError(
                    args.get("onError"),
                    TypeRepr.of[t],
                    metadata,
                    "pathColumn"
                )
                state.cursor += 1
                val alias = s"c${state.cursor}"
                state.columns += '{
                    SqlJsonColumn.Column(
                        ${ Expr(alias) },
                        $sqlType,
                        $formatExpr,
                        Some($pathExpr),
                        $wrapperExpr,
                        $quotesExpr,
                        $onEmptyExpr,
                        $onErrorExpr
                    )
                }

    private def compileExistsColumn(
        call: Call,
        metadata: ExpressionMetadata,
        state: JsonColumnState
    ): Unit =
        val args = callArguments(call)
        val pathTerm = args.getOrElse("path", queryError("`existsColumn` requires a path"))
        val pathExpr = compileStringExpr(pathTerm, metadata, "`existsColumn` path")
        val onErrorExpr = compileJsonExistsError(args.get("onError"))
        val sqlType: Expr[SqlType] = '{ SqlType.Boolean }
        state.cursor += 1
        val alias = s"c${state.cursor}"
        state.columns += '{
            SqlJsonColumn.Exists(
                ${ Expr(alias) },
                $sqlType,
                Some($pathExpr),
                $onErrorExpr
            )
        }

    private def compileNestedColumns(
        call: Call,
        metadata: ExpressionMetadata,
        state: JsonColumnState
    ): Unit =
        val args = callArguments(call)
        val pathTerm = args.getOrElse("path", queryError("`nestedColumns` requires a path"))
        val pathExpr = compileStringExpr(pathTerm, metadata, "`nestedColumns` path")
        val pathAliasExpr: Expr[Option[String]] =
            args.get("pathAlias") match
                case None =>
                    '{ None }
                case Some(aliasTerm) if avoidDefaultArgument(aliasTerm) =>
                    '{ None }
                case Some(aliasTerm) =>
                    val alias = literalString(aliasTerm).getOrElse:
                        semanticError(
                            "jsonTable",
                            "`nestedColumns` path alias must be a string literal.",
                            originOf(aliasTerm)
                        )
                    '{ Some(${ Expr(alias) }) }
        val nestedTupleTerm = args.get("c")
            .orElse(args.values.find(t => namedTupleInfo(normalizeValueType(t.tpe.widen)).isDefined))
            .getOrElse(queryError("`nestedColumns` requires a named tuple of columns"))

        val start = state.columns.length
        compileColumnTuple(nestedTupleTerm, metadata, state)
        val innerColumns = state.columns.slice(start, state.columns.length).toList
        state.columns.dropRightInPlace(innerColumns.length)
        if innerColumns.isEmpty then
            queryError("`nestedColumns` must contain at least one column")
        val innerColumnsExpr = nonEmptyListOf(
            innerColumns,
            "`jsonTable` columns must contain at least one column"
        )
        state.columns += '{
            SqlJsonColumn.Nested(
                $pathExpr,
                $pathAliasExpr,
                $innerColumnsExpr
            )
        }

    private def compileJsonOutputFormat(
        term: Option[Term]
    ): Expr[Option[SqlJsonOutputFormat]] =
        term match
            case None =>
                '{ None }
            case Some(value) if avoidDefaultArgument(value) =>
                '{ None }
            case Some(value) =>
                helperName(value) match
                    case "formatJson" =>
                        '{ Some(SqlJsonOutputFormat(None)) }
                    case _ =>
                        semanticError(
                            "jsonTable",
                            "Unsupported `format` option for `pathColumn`.",
                            originOf(value)
                        )

    private def compileJsonWrapper(
        term: Option[Term]
    ): Expr[Option[SqlJsonQueryWrapperBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => helperName(value),
            parse = (name, _) => jsonWrapperBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    "jsonTable",
                    "Unsupported `wrapper` option for `pathColumn`.",
                    originOf(value)
                )
        )

    private def compileJsonQuotes(
        term: Option[Term]
    ): Expr[Option[SqlJsonQueryQuotesBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => helperName(value),
            parse = (name, _) => jsonQuotesBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    "jsonTable",
                    "Unsupported `quotes` option for `pathColumn`.",
                    originOf(value)
                )
        )

    private def compileJsonColumnEmpty(
        term: Option[Term],
        columnType: TypeRepr,
        metadata: ExpressionMetadata,
        columnKind: String
    ): Expr[Option[SqlJsonQueryEmptyBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => helperName(value),
            parse = (name, value) =>
                if name == "defaultOnEmpty" then
                    val defaultArg = defaultArgument(value, "defaultOnEmpty")
                    val defaultValue = compileDefaultValue(
                        defaultArg,
                        columnType,
                        metadata,
                        "defaultOnEmpty",
                        columnKind
                    )
                    Some('{ Some(SqlJsonQueryEmptyBehavior.Default($defaultValue)) })
                else
                    jsonQueryEmptyBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    "jsonTable",
                    s"The `$columnKind` `onEmpty` clause accepts `errorOnEmpty`, `nullOnEmpty`, `emptyObjectOnEmpty`, `emptyArrayOnEmpty`, or `defaultOnEmpty`.",
                    originOf(value)
                )
        )

    private def compileJsonColumnError(
        term: Option[Term],
        columnType: TypeRepr,
        metadata: ExpressionMetadata,
        columnKind: String
    ): Expr[Option[SqlJsonQueryErrorBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => helperName(value),
            parse = (name, value) =>
                if name == "defaultOnError" then
                    val defaultArg = defaultArgument(value, "defaultOnError")
                    val defaultValue = compileDefaultValue(
                        defaultArg,
                        columnType,
                        metadata,
                        "defaultOnError",
                        columnKind
                    )
                    Some('{ Some(SqlJsonQueryErrorBehavior.Default($defaultValue)) })
                else
                    jsonQueryErrorBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    "jsonTable",
                    s"The `$columnKind` `onError` clause accepts `errorOnError`, `nullOnError`, `emptyObjectOnError`, `emptyArrayOnError`, or `defaultOnError`.",
                    originOf(value)
                )
        )

    private def compileJsonExistsError(
        term: Option[Term]
    ): Expr[Option[SqlJsonExistsErrorBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => helperName(value),
            parse = (name, _) => jsonExistsErrorBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    "jsonTable",
                    "The `existsColumn` `onError` clause accepts `errorOnError`, `trueOnError`, `falseOnError`, or `unknownOnError`.",
                    originOf(value)
                )
        )

    private def compileDefaultValue(
        term: Term,
        columnType: TypeRepr,
        metadata: ExpressionMetadata,
        helper: String,
        columnKind: String
    ): Expr[SqlExpr] =
        val compiled = compileJsonDefaultArgument(
            term,
            Some(normalizeValueType(columnType)),
            helper,
            columnKind,
            metadata,
            kind =>
                !(hasColumn(kind) ||
                    hasAgg(kind) ||
                    hasWindow(kind) ||
                    hasUngroupedColumn(kind))
        )
        compiled.expr