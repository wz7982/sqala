package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.order.SqlOrderingItem
import sqala.ast.table.*
import sqala.metadata.SqlBoolean
import sqala.util.NonEmptyList

import scala.collection.mutable.ListBuffer
import scala.quoted.*

/**
 * Compiles MATCH_RECOGNIZE DSL table sources into SQL table ASTs and
 * row bindings.
 */
private[sqala] trait MatchRecognizeCompiler:
    this: CompilerMetadata & ExprCompiler =>

    import this.quotes.reflect.*

    private final case class CompiledPatternTerm(
        expr: Expr[SqlRowPatternTerm],
        quantified: Boolean
    )

    private final case class MatchRecognizeChain(
        partitionBy: List[Call],
        sortBy: List[Call],
        rowsMode: Option[String],
        skipCall: Option[Call],
        defineCall: Option[Call],
        patternCall: Option[Call],
        measuresCall: Option[Call]
    )

    private val matchRecognizeBuilderMethods: Set[String] = Set(
        "partitionBy",
        "sortBy",
        "oneRowPerMatch",
        "allRowsPerMatch",
        "afterMatchSkipToNextRow",
        "afterMatchSkipPastLastRow",
        "afterMatchSkipToFirst",
        "afterMatchSkipToLast",
        "afterMatchSkipTo",
        "define",
        "pattern",
        "measures"
    )

    def compileMatchRecognizeSource(
        term: Term,
        tableMetadata: TableMetadata,
        compileSource: (Term, TableMetadata) => TableSource
    ): TableSource =
        val normalized = normalizeTerm(term, Map.empty)
        val entryCall = decomposeCall(normalized)
            .getOrElse(queryError("received an invalid `matchRecognize` table source"))
        if entryCall.name != "matchRecognize" then
            queryError("received an invalid `matchRecognize` table source")

        val sourceTerm = entryCall.receiver
            .orElse(explicitCallArguments(entryCall).headOption)
            .getOrElse(queryError("expects a source for `matchRecognize`"))
        val (entryParams, entryBody) = findLambda(entryCall)
        validateCallbackArity(1, entryParams)

        val baseSource = compileSource(sourceTerm, tableMetadata.copy(rowTypeHint = None))
        val chain = parseChain(entryBody)
        val level = tableMetadata.level

        val rowsModeExpr: Expr[Option[SqlRecognizePatternRowsMode]] =
            chain.rowsMode match
                case Some("one") =>
                    '{ Some(SqlRecognizePatternRowsMode.OneRow) }
                case Some("all") =>
                    '{ Some(SqlRecognizePatternRowsMode.AllRows(None)) }
                case _ =>
                    '{ None }

        val partitionByExprs =
            chain.partitionBy.flatMap(call => compilePartitionBy(call, baseSource.binding, level))
        val orderByExprs =
            chain.sortBy.flatMap(call => compileRecognizeSortBy(call, baseSource.binding, level))

        val defineCall = chain.defineCall
            .getOrElse(queryError("`matchRecognize` requires a `define` clause"))
        val (defineNames, defineItems) =
            compileDefine(defineCall, baseSource.binding, level)

        val patternCall = chain.patternCall
            .getOrElse(queryError("`matchRecognize` requires a `pattern` clause"))
        val (patternParams, patternBody) = findLambda(patternCall)
        validateCallbackArity(1, patternParams)
        val patternTerm = compilePatternTerm(
            normalizeTerm(patternBody, Map.empty),
            defineNames.toSet
        )

        val skipExpr = compileSkip(chain.skipCall, defineNames.toSet)

        val measuresCall = chain.measuresCall
            .getOrElse(queryError("`matchRecognize` requires a `measures` clause"))
        val (measureParams, measureBody) = findLambda(measuresCall)
        validateCallbackArity(1, measureParams)
        val normalizedMeasureBody = normalizeTerm(measureBody, Map.empty)
        validateDynamicReferences(
            normalizedMeasureBody,
            "RecognizeRow",
            defineNames.toSet,
            "measures"
        )
        val measuresMetadata = ExpressionMetadata(
            env = Map(measureParams.head -> RowTree.Struct(Nil)),
            operation = "measures",
            compileQuery = _ => queryError("subqueries are not allowed in `matchRecognize` measures"),
            level = level,
            recognizePhase = Some(RecognizePhase.Measures)
        )
        val measureRow =
            withRecognizeRowResolver(name => patternRow(baseSource.binding, level, name)) {
                compileMeasureRow(
                    normalizedMeasureBody,
                    measuresMetadata.env,
                    normalizeValueType(measureBody.tpe.widen),
                    measuresMetadata
                )
            }

        val outputAlias = tableMetadata.nextTableAlias()
        val (measureItemsExpr, outputBinding) =
            buildMeasureItems(measureRow, outputAlias, level)

        val defineItemsExpr =
            nonEmptyListOf(defineItems, "expects at least one define item")
        val measuresExpr =
            nonEmptyListOf(measureItemsExpr, "expects at least one measure item")

        val rowPatternExpr: Expr[SqlRowPattern] = '{
            SqlRowPattern(
                $skipExpr,
                None,
                ${ patternTerm.expr },
                Nil,
                $defineItemsExpr
            )
        }
        val matchRecognizeExpr: Expr[SqlMatchRecognize] = '{
            SqlMatchRecognize(
                ${ listOf(partitionByExprs) },
                ${ listOf(orderByExprs) },
                $measuresExpr,
                $rowsModeExpr,
                $rowPatternExpr,
                Some(SqlTableAlias($outputAlias, Nil))
            )
        }
        val tableExpr: Expr[SqlTable] = '{
            QueryCompiler.attachMatchRecognize(
                ${ baseSource.table },
                $matchRecognizeExpr
            )
        }
        TableSource(tableExpr, outputBinding)

    private def parseChain(entryBody: Term): MatchRecognizeChain =
        val builderCalls = ListBuffer.empty[Call]
        var current = dereference(entryBody)
        var continue = true
        while continue do
            decomposeCall(current) match
                case Some(call) if call.receiver.nonEmpty && matchRecognizeBuilderMethods.contains(call.name) =>
                    builderCalls += call
                    current = dereference(call.receiver.get)
                case _ =>
                    continue = false

        val partitionBy = ListBuffer.empty[Call]
        val sortBy = ListBuffer.empty[Call]
        var rowsMode: Option[String] = None
        var skipCall: Option[Call] = None
        var defineCall: Option[Call] = None
        var patternCall: Option[Call] = None
        var measuresCall: Option[Call] = None

        def setOnce(current: Option[Call], call: Call, name: String): Option[Call] =
            if current.nonEmpty then queryError(s"`matchRecognize` can only specify `${name}` once")
            Some(call)

        builderCalls.reverseIterator.foreach: call =>
            call.name match
                case "partitionBy" =>
                    partitionBy += call
                case "sortBy" =>
                    sortBy += call
                case "oneRowPerMatch" =>
                    rowsMode = Some("one")
                case "allRowsPerMatch" =>
                    rowsMode = Some("all")
                case "afterMatchSkipToNextRow" |
                     "afterMatchSkipPastLastRow" |
                     "afterMatchSkipToFirst" |
                     "afterMatchSkipToLast" |
                     "afterMatchSkipTo" =>
                    skipCall = Some(call)
                case "define" =>
                    defineCall = setOnce(defineCall, call, "define")
                case "pattern" =>
                    patternCall = setOnce(patternCall, call, "pattern")
                case "measures" =>
                    measuresCall = setOnce(measuresCall, call, "measures")
                case other =>
                    queryError(s"unsupported `matchRecognize` clause `$other`")

        MatchRecognizeChain(
            partitionBy.toList,
            sortBy.toList,
            rowsMode,
            skipCall,
            defineCall,
            patternCall,
            measuresCall
        )

    private def compilePartitionBy(
        call: Call,
        sourceBinding: RowTree[ScalarExpr],
        level: Int
    ): List[Expr[SqlExpr]] =
        val (params, body) = findLambda(call)
        val unaliased = stripSourceAlias(sourceBinding)
        val env = bindParams(unaliased, params)
        val sourceColumns = flattenRow(unaliased)
        val metadata = recognizeSourceMetadata(env, "partitionBy", level)
        flattenTupleTerms(body).map: term =>
            val compiled = compileExpr(term, metadata)
            validateRecognizeSourceExpr(compiled, "partitionBy", env, sourceColumns)
            compiled.expr

    private def compileRecognizeSortBy(
        call: Call,
        sourceBinding: RowTree[ScalarExpr],
        level: Int
    ): List[Expr[SqlOrderingItem]] =
        val (params, body) = findLambda(call)
        val unaliased = stripSourceAlias(sourceBinding)
        val env = bindParams(unaliased, params)
        val sourceColumns = flattenRow(unaliased)
        val metadata = recognizeSourceMetadata(env, "sortBy", level)
        compileOrderingExprs(body, metadata).map: ordering =>
            validateRecognizeSourceExpr(ordering.expr, "sortBy", env, sourceColumns)
            ordering.item

    private def recognizeSourceMetadata(
        env: Map[Symbol, RowTree[ScalarExpr]],
        operation: String,
        level: Int
    ): ExpressionMetadata =
        ExpressionMetadata(
            env = env,
            operation = operation,
            compileQuery = _ => queryError(s"subqueries are not allowed in `matchRecognize` $operation"),
            level = level
        )

    private def validateRecognizeSourceExpr(
        compiled: CompiledExpr,
        operation: String,
        env: Map[Symbol, RowTree[ScalarExpr]],
        sourceColumns: List[ScalarExpr]
    ): Unit =
        failOnKind(
            compiled,
            operation,
            kind => hasAgg(kind),
            s"Aggregate functions are not allowed in matchRecognize $operation."
        )
        failOnKind(
            compiled,
            operation,
            kind => hasWindow(kind),
            s"Window functions are not allowed in matchRecognize $operation."
        )
        failOnKind(
            compiled,
            operation,
            kind => hasUngroupedColumn(kind),
            s"Outer columns are not allowed in matchRecognize $operation."
        )
        val isSourceColumn =
            resolveRow(compiled.origin.rawTerm, env).exists:
                case RowTree.Leaf(scalar) =>
                    sourceColumns.exists(_.expr eq scalar.expr)
                case _ =>
                    false
        if !isSourceColumn then
            semanticError(
                operation,
                s"Only source table column references are allowed in matchRecognize $operation.",
                compiled.origin
            )

    private def compileDefine(
        call: Call,
        sourceBinding: RowTree[ScalarExpr],
        level: Int
    ): (List[String], List[Expr[SqlRowPatternDefineItem]]) =
        val (params, body) = findLambda(call)
        validateCallbackArity(1, params)
        val normalizedBody = normalizeTerm(body, Map.empty)
        val bodyType = normalizeValueType(normalizedBody.tpe.widen)
        val (labels, valueTypes) = namedTupleInfo(bodyType)
            .getOrElse(queryError("`matchRecognize` define must return a named tuple"))
        if labels.isEmpty then
            queryError("`matchRecognize` define must contain at least one pattern variable")
        if labels.distinct.length != labels.length then
            queryError("Pattern variable names cannot be duplicated.")
        val nameSet = labels.toSet
        validateDynamicReferences(normalizedBody, "RecognizeRow", nameSet, "define")

        val terms = extractNamedTupleTerms(normalizedBody, labels.length, "define")
        val metadata = ExpressionMetadata(
            env = Map(params.head -> RowTree.Struct(Nil)),
            operation = "define",
            compileQuery = _ => queryError("subqueries are not allowed in `matchRecognize` define"),
            level = level,
            recognizePhase = Some(RecognizePhase.Define)
        )
        val items = withRecognizeRowResolver(name => patternRow(sourceBinding, level, name)) {
            labels.zip(valueTypes).zip(terms).map:
                case ((label, fieldType), term) =>
                    val compiled = compileExpr(term, metadata)
                    validateRecognizeExpression(compiled, "define")
                    if !isSqlBooleanType(fieldType) then
                        semanticError("define", "Define conditions must be boolean expressions.", originOf(term))
                    '{ SqlRowPatternDefineItem(${ Expr(label) }, ${ compiled.expr }) }
        }
        (labels, items.toList)

    private def compileSkip(
        skipCall: Option[Call],
        definedNames: Set[String]
    ): Expr[Option[SqlRowPatternSkipMode]] =
        skipCall match
            case None =>
                '{ None }
            case Some(call) =>
                call.name match
                    case "afterMatchSkipToNextRow" =>
                        '{ Some(SqlRowPatternSkipMode.ToNextRow) }
                    case "afterMatchSkipPastLastRow" =>
                        '{ Some(SqlRowPatternSkipMode.PastLastRow) }
                    case "afterMatchSkipToFirst" | "afterMatchSkipToLast" | "afterMatchSkipTo" =>
                        val (params, body) = findLambda(call)
                        validateCallbackArity(1, params)
                        val normalizedBody = normalizeTerm(body, Map.empty)
                        val name = extractPatternName(
                            normalizedBody,
                            definedNames,
                            "afterMatchSkip"
                        )
                        call.name match
                            case "afterMatchSkipToFirst" =>
                                '{ Some(SqlRowPatternSkipMode.ToFirst(${ Expr(name) })) }
                            case "afterMatchSkipToLast" =>
                                '{ Some(SqlRowPatternSkipMode.ToLast(${ Expr(name) })) }
                            case _ =>
                                '{ Some(SqlRowPatternSkipMode.To(${ Expr(name) })) }
                    case other =>
                        queryError(s"unsupported match skip clause `$other`")

    private def extractPatternName(
        term: Term,
        definedNames: Set[String],
        operation: String
    ): String =
        val stripped = dereference(term)
        decomposeCall(stripped) match
            case Some(call) if call.name == "selectDynamic" =>
                val receiver = call.receiver
                    .getOrElse(queryError("expects a pattern variable name"))
                requireRecognizeContextType(receiver.tpe, "RecognizePatternNameContext", operation, stripped)
                val name = dynamicStringArg(call, stripped, operation)
                if !definedNames.contains(name) then
                    semanticError(
                        operation,
                        s"""Pattern variable "$name" is not defined in `define`.""",
                        originOf(stripped)
                    )
                name
            case _ =>
                semanticError(
                    operation,
                    "Expected a pattern variable name.",
                    originOf(stripped)
                )

    private def compilePatternTerm(
        term: Term,
        definedNames: Set[String]
    ): CompiledPatternTerm =
        val stripped = dereference(term)
        decomposeCall(stripped) match
            case Some(call) =>
                call.name match
                    case "selectDynamic" =>
                        val receiver = call.receiver
                            .getOrElse(queryError("expects a pattern variable reference"))
                        requireRecognizeContextType(receiver.tpe, "RecognizePatternContext", "pattern", stripped)
                        val name = dynamicStringArg(call, stripped, "pattern")
                        if !definedNames.contains(name) then
                            semanticError(
                                "pattern",
                                s"""Pattern variable "$name" is not defined in `define`.""",
                                originOf(stripped)
                            )
                        CompiledPatternTerm(
                            '{ SqlRowPatternTerm.Pattern(${ Expr(name) }, None) },
                            false
                        )
                    case "+" | "*" | "?" =>
                        val receiver = call.receiver
                            .getOrElse(queryError("expects a pattern term receiver"))
                        val inner = compilePatternTerm(receiver, definedNames)
                        if inner.quantified then
                            semanticError(
                                "pattern",
                                "Row pattern quantifiers cannot be nested.",
                                originOf(stripped)
                            )
                        val quantifier: Expr[SqlRowPatternQuantifier] =
                            call.name match
                                case "+" =>
                                    '{ SqlRowPatternQuantifier.Plus(false) }
                                case "*" =>
                                    '{ SqlRowPatternQuantifier.Asterisk(false) }
                                case _ =>
                                    '{ SqlRowPatternQuantifier.Question(false) }
                        CompiledPatternTerm(
                            withQuantifier(inner.expr, quantifier),
                            true
                        )
                    case "between" | "least" | "most" | "at" =>
                        val receiver = call.receiver
                            .getOrElse(queryError("expects a pattern term receiver"))
                        val inner = compilePatternTerm(receiver, definedNames)
                        if inner.quantified then
                            semanticError(
                                "pattern",
                                "Row pattern quantifiers cannot be nested.",
                                originOf(stripped)
                            )
                        val args = callArgs(call)
                        val termOrigin = originOf(stripped)
                        def intBound(term: Term): Int =
                            constantIntValue(term).getOrElse(
                                semanticError(
                                    "pattern",
                                    "Quantifier bounds must be integer constants.",
                                    originOf(term)
                                )
                            )
                        def nonNegative(value: Int): Int =
                            if value < 0 then
                                semanticError(
                                    "pattern",
                                    "Quantifier bounds must be non-negative.",
                                    termOrigin
                                )
                            value
                        def oneArg(operation: String): Int =
                            args match
                                case List(valueTerm) =>
                                    intBound(valueTerm)
                                case _ =>
                                    queryError(s"`$operation` expects one integer argument")
                        val quantifier: Expr[SqlRowPatternQuantifier] =
                            call.name match
                                case "between" =>
                                    args match
                                        case List(startTerm, endTerm) =>
                                            val start = nonNegative(intBound(startTerm))
                                            val end = nonNegative(intBound(endTerm))
                                            val startExpr = numberLiteralExpr(start)
                                            val endExpr = numberLiteralExpr(end)
                                            '{ SqlRowPatternQuantifier.Between(Some($startExpr), Some($endExpr), false) }
                                        case _ =>
                                            queryError("`between` expects two integer arguments")
                                case "least" =>
                                    val value = nonNegative(oneArg("least"))
                                    val valueExpr = numberLiteralExpr(value)
                                    '{ SqlRowPatternQuantifier.Between(Some($valueExpr), None, false) }
                                case "most" =>
                                    val value = nonNegative(oneArg("most"))
                                    val valueExpr = numberLiteralExpr(value)
                                    '{ SqlRowPatternQuantifier.Between(None, Some($valueExpr), false) }
                                case _ =>
                                    val value = oneArg("at")
                                    if value <= 0 then
                                        semanticError(
                                            "pattern",
                                            "Quantifier quantity must be positive.",
                                            termOrigin
                                        )
                                    val valueExpr = numberLiteralExpr(value)
                                    '{ SqlRowPatternQuantifier.Quantity($valueExpr) }
                        CompiledPatternTerm(
                            withQuantifier(inner.expr, quantifier),
                            true
                        )
                    case "~" | "|" =>
                        val receiver = call.receiver
                            .getOrElse(queryError("expects a pattern term receiver"))
                        val right = callArgs(call) match
                            case List(term) =>
                                term
                            case _ =>
                                queryError(s"`${call.name}` expects one pattern term argument")
                        val leftCompiled = compilePatternTerm(receiver, definedNames)
                        val rightCompiled = compilePatternTerm(right, definedNames)
                        val result =
                            if call.name == "~" then
                                '{ SqlRowPatternTerm.Concatenation(${ leftCompiled.expr }, ${ rightCompiled.expr }, None) }
                            else
                                '{ SqlRowPatternTerm.Union(${ leftCompiled.expr }, ${ rightCompiled.expr }, None) }
                        CompiledPatternTerm(result, false)
                    case "permute" =>
                        val args = callArgs(call)
                        if args.isEmpty then
                            queryError("`permute` expects at least one pattern term")
                        val compiled = args.map(arg => compilePatternTerm(arg, definedNames))
                        val head = compiled.head.expr
                        val tail = listOf(compiled.tail.map(_.expr))
                        CompiledPatternTerm(
                            '{
                                SqlRowPatternTerm.Permute(
                                    new NonEmptyList[SqlRowPatternTerm]($head, $tail),
                                    None
                                )
                            },
                            false
                        )
                    case "exclusion" =>
                        val arg = callArgs(call) match
                            case List(value) =>
                                value
                            case _ =>
                                queryError("`exclusion` expects one pattern term argument")
                        val compiled = compilePatternTerm(arg, definedNames)
                        CompiledPatternTerm(
                            '{ SqlRowPatternTerm.Exclusion(${ compiled.expr }, None) },
                            false
                        )
                    case "^" =>
                        CompiledPatternTerm('{ SqlRowPatternTerm.Circumflex(None) }, false)
                    case "$" =>
                        CompiledPatternTerm('{ SqlRowPatternTerm.Dollar(None) }, false)
                    case other =>
                        queryError(s"unsupported row pattern expression `$other`")
            case None =>
                queryError("expects a row pattern term")

    private def callArgs(call: Call): List[Term] =
        call.argLists.flatten.flatMap(expandArg)

    private def expandArg(term: Term): List[Term] =
        strip(term) match
            case Repeated(elements, _) =>
                elements.flatMap(expandArg)
            case Typed(inner, _) =>
                expandArg(inner)
            case other =>
                List(other)

    private def dynamicStringArg(call: Call, term: Term, operation: String): String =
        callArgs(call) match
            case List(Literal(StringConstant(name))) =>
                name
            case _ =>
                semanticError(
                    operation,
                    "Dynamic pattern variable name must be a string literal.",
                    originOf(term)
                )

    private def requireRecognizeContextType(
        tpe: TypeRepr,
        expected: String,
        operation: String,
        term: Term
    ): Unit =
        if !isRecognizeContextType(tpe, expected) then
            semanticError(
                operation,
                s"Expected a `$expected` reference.",
                originOf(term)
            )

    private def isRecognizeContextType(tpe: TypeRepr, expected: String): Boolean =
        tpe.widen.dealias.typeSymbol.fullName == s"sqala.static.dsl.table.$expected"

    private def withQuantifier(
        term: Expr[SqlRowPatternTerm],
        quantifier: Expr[SqlRowPatternQuantifier]
    ): Expr[SqlRowPatternTerm] =
        val q: Expr[Option[SqlRowPatternQuantifier]] = '{ Some($quantifier) }
        '{
            $term match
                case SqlRowPatternTerm.Pattern(name, _) =>
                    SqlRowPatternTerm.Pattern(name, $q)
                case SqlRowPatternTerm.Circumflex(_) =>
                    SqlRowPatternTerm.Circumflex($q)
                case SqlRowPatternTerm.Dollar(_) =>
                    SqlRowPatternTerm.Dollar($q)
                case SqlRowPatternTerm.Exclusion(inner, _) =>
                    SqlRowPatternTerm.Exclusion(inner, $q)
                case SqlRowPatternTerm.Permute(terms, _) =>
                    SqlRowPatternTerm.Permute(terms, $q)
                case SqlRowPatternTerm.Concatenation(left, right, _) =>
                    SqlRowPatternTerm.Concatenation(left, right, $q)
                case SqlRowPatternTerm.Union(left, right, _) =>
                    SqlRowPatternTerm.Union(left, right, $q)
        }

    private def patternRow(
        sourceBinding: RowTree[ScalarExpr],
        level: Int,
        name: String
    ): RowTree[ScalarExpr] =
        sourceBinding.map: scalar =>
            val expr: Expr[SqlExpr] = '{
                ${ scalar.expr } match
                    case SqlExpr.Column(_, column) =>
                        SqlExpr.Column(Some(${ Expr(name) }), column)
                    case other =>
                        other
            }
            scalar.copy(
                expr = expr,
                kind = ExprKind.Grouped(List(ExprKind.Column(level)))
            )

    private def stripSourceAlias(row: RowTree[ScalarExpr]): RowTree[ScalarExpr] =
        row.map: scalar =>
            val expr: Expr[SqlExpr] = '{
                ${ scalar.expr } match
                    case SqlExpr.Column(_, column) =>
                        SqlExpr.Column(None, column)
                    case other =>
                        other
            }
            scalar.copy(expr = expr)

    private def compileMeasureRow(
        term: Term,
        env: Map[Symbol, RowTree[ScalarExpr]],
        valueType: TypeRepr,
        metadata: ExpressionMetadata
    ): RowTree[ScalarExpr] =
        compileCompositeRow(
            term,
            valueType,
            metadata,
            allowTuple = false,
            tupleErrorMessage =
                "Measures row type must not be a tuple; use a NamedTuple, case class DTO, or a single value.",
            compileChild = (element, fieldType) =>
                compileMeasureRow(element, env, fieldType, metadata),
            compileLeaf = (leafTerm, leafType) =>
                val compiled = compileExpr(leafTerm, metadata)
                validateRecognizeExpression(compiled, "measures")
                RowTree.Leaf(
                    ScalarExpr(
                        compiled.expr,
                        normalizeValueType(leafType),
                        compiled.kind,
                        origin = Some(compiled.origin)
                    )
                )
        )

    private def failOnKind(
        compiled: CompiledExpr,
        operation: String,
        predicate: ExprKind => Boolean,
        message: String
    ): Unit =
        if predicate(compiled.kind) then
            val site = findKindSite(compiled, predicate).getOrElse(compiled)
            semanticError(operation, message, site.origin)

    private def validateRecognizeExpression(
        compiled: CompiledExpr,
        operation: String
    ): Unit =
        failOnKind(
            compiled,
            operation,
            kind => hasWindow(kind),
            "Window functions are not allowed in matchRecognize expressions."
        )
        failOnKind(
            compiled,
            operation,
            kind => hasUngroupedColumn(kind),
            "Outer columns are not allowed in matchRecognize expressions."
        )
        failOnKind(
            compiled,
            operation,
            kind => hasColumn(kind),
            "Only pattern variables and aggregate functions over them are allowed in `matchRecognize` expressions."
        )
        failOnKind(
            compiled,
            operation,
            kind => hasDistinct(kind),
            "Distinct expressions are not allowed in matchRecognize expressions."
        )
        failOnKind(
            compiled,
            operation,
            kind => aggNested(kind),
            "Aggregate function calls cannot be nested."
        )

    private def isSqlBooleanType(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.asType match
            case '[t] =>
                Expr.summon[SqlBoolean[t]].isDefined

    private def validateDynamicReferences(
        term: Term,
        contextType: String,
        definedNames: Set[String],
        operation: String
    ): Unit =
        val traverser = new TreeTraverser:
            override def traverseTree(tree: Tree)(owner: Symbol): Unit =
                tree match
                    case app @ Apply(Select(receiver, "selectDynamic"), args) =>
                        if isRecognizeContextType(receiver.tpe, contextType) then
                            args match
                                case List(Literal(StringConstant(name))) =>
                                    if !definedNames.contains(name) then
                                        semanticError(
                                            operation,
                                            s"""Pattern variable "$name" is not defined in `define`.""",
                                            originOf(app)
                                        )
                                case _ =>
                                    semanticError(
                                        operation,
                                        "Dynamic pattern variable name must be a string literal.",
                                        originOf(app)
                                    )
                    case _ =>
                traverseTreeChildren(tree)(owner)
        traverser.traverseTree(term)(Symbol.spliceOwner)

    private def buildMeasureItems(
        row: RowTree[ScalarExpr],
        outputAlias: Expr[String],
        level: Int
    ): (List[Expr[SqlRowPatternMeasureItem]], RowTree[ScalarExpr]) =
        val items = ListBuffer.empty[Expr[SqlRowPatternMeasureItem]]
        var index = 0

        val outputBinding = row.map: scalar =>
            index += 1
            val alias = s"c$index"
            items += '{ SqlRowPatternMeasureItem(${ scalar.expr }, ${ Expr(alias) }) }
            val column: Expr[SqlExpr] =
                '{ SqlExpr.Column(Some($outputAlias), ${ Expr(alias) }) }
            ScalarExpr(
                column,
                scalar.valueType,
                kind = ExprKind.Column(level),
                columnName = Some(alias)
            )
        if items.isEmpty then
            queryError("`matchRecognize` measures must contain at least one expression")
        (items.toList, outputBinding)