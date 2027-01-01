package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.statement.SqlSelectItem
import sqala.ast.table.*
import sqala.util.NonEmptyList

import scala.collection.mutable.ListBuffer
import scala.quoted.*

/**
 * Compiles GRAPH_TABLE DSL table sources into SQL table ASTs and row
 * bindings.
 */
private[sqala] trait GraphTableCompiler:
    this: CompilerMetadata & ExprCompiler =>

    import this.quotes.reflect.*

    private final case class GraphSchemaField(
        fieldName: String,
        isVertex: Boolean,
        entityType: TypeRepr,
        label: String
    )

    private final case class GraphSchemaInfo(
        name: String,
        fields: List[GraphSchemaField]
    )

    private enum ParsedGraphQuantifier:
        case Asterisk
        case Plus
        case Question
        case Between(start: Option[Expr[SqlExpr]], end: Option[Expr[SqlExpr]])
        case Quantity(quantity: Expr[SqlExpr])

    private final case class ParsedGraphTerm(
        alias: String,
        field: GraphSchemaField,
        filters: List[(List[Symbol], Term)],
        quantifier: Option[ParsedGraphQuantifier],
        leftSymbol: Option[SqlGraphSymbol],
        rightSymbol: Option[SqlGraphSymbol]
    )

    private final case class GraphMatchChain(
        matchingCall: Call,
        filters: List[Call],
        columnsCall: Call
    )

    def compileGraphTableSource(
        term: Term,
        tableMetadata: TableMetadata
    ): TableSource =
        val normalized = normalizeTerm(term, Map.empty)
        val call = decomposeCall(normalized)
            .filter(_.name == "graphTable")
            .getOrElse(queryError("received an invalid `graphTable` table source"))
        val callArguments = call.argLists.flatten
        val schemaTerm = callArguments.headOption
            .getOrElse(queryError("`graphTable` requires a graph schema"))
        val schema = graphSchemaInfo(schemaTerm.tpe)
        val (callbackParams, callbackBody) = findLambda(call)
        validateCallbackArity(1, callbackParams)
        val graphParam = callbackParams.head
        val chain = parseGraphMatchChain(callbackBody)
        val matchingArgs = explicitCallArguments(chain.matchingCall).map(dereference)
        val patternTerm = matchingArgs.headOption
            .getOrElse(queryError("`matching` requires a graph pattern"))
        val parsedPattern = parseGraphPattern(patternTerm, schema, graphParam)
        if parsedPattern.isEmpty then
            queryError("`matching` requires a non-empty graph pattern")
        val duplicateAlias = parsedPattern.groupBy(_.alias).collectFirst:
            case (alias, occurrences) if occurrences.length > 1 =>
                alias
        duplicateAlias.foreach: alias =>
            queryError(s"""Pattern alias "$alias" cannot be declared more than once.""")

        val level = tableMetadata.level
        val patternResult = ListBuffer.empty[(ParsedGraphTerm, Expr[String], RowTree[ScalarExpr], Expr[SqlGraphPatternTerm])]
        val patternItems = parsedPattern.map: graphTerm =>
            val alias = tableMetadata.nextTableAlias()
            val entityRow = graphEntityRow(graphTerm.field.entityType, alias, level)
            val whereExpr = compileGraphEdgeFilters(
                graphTerm.filters,
                entityRow,
                tableMetadata
            )
            val termExpr: Expr[SqlGraphPatternTerm] =
                if graphTerm.field.isVertex then
                    '{
                        SqlGraphPatternTerm.Vertex(
                            Some($alias),
                            Some(SqlGraphLabel.Label(${ Expr(graphTerm.field.label) })),
                            None
                        )
                    }
                else
                    val leftSymbol = graphTerm.leftSymbol
                        .getOrElse(queryError(s"""Edge pattern "${graphTerm.alias}" must be connected to a vertex."""))
                    val rightSymbol = graphTerm.rightSymbol
                        .getOrElse(queryError(s"""Edge pattern "${graphTerm.alias}" must be connected to a vertex."""))
                    val leftExpr = graphSymbolExpr(leftSymbol)
                    val rightExpr = graphSymbolExpr(rightSymbol)
                    val edgeTerm: Expr[SqlGraphPatternTerm] = '{
                        SqlGraphPatternTerm.Edge(
                            $leftExpr,
                            Some($alias),
                            Some(SqlGraphLabel.Label(${ Expr(graphTerm.field.label) })),
                            $whereExpr,
                            $rightExpr
                        )
                    }
                    graphTerm.quantifier match
                        case Some(quantifier) =>
                            val quantifierExpr = graphQuantifierExpr(quantifier)
                            '{ SqlGraphPatternTerm.Quantified($edgeTerm, $quantifierExpr) }
                        case None =>
                            edgeTerm
            patternResult += ((graphTerm, alias, entityRow, termExpr))
            termExpr

        val combinedTerm = patternItems.reduceLeft: (left, right) =>
            '{ SqlGraphPatternTerm.Concatenation($left, $right) }
        val patternExpression: Expr[SqlGraphPattern] =
            '{ SqlGraphPattern(None, None, $combinedTerm) }
        val patternsExpression: Expr[NonEmptyList[SqlGraphPattern]] =
            '{ new NonEmptyList[SqlGraphPattern]($patternExpression, Nil) }

        val patternBinding = RowTree.Struct(
            patternResult.toList.map:
                case (graphTerm, _, entityRow, _) =>
                    graphTerm.alias -> entityRow
        )

        val columnsCall = chain.columnsCall
        val (columnParams, columnBody) = findLambda(columnsCall)
        validateCallbackArity(1, columnParams)
        val columnsParam = columnParams.head
        val columnsEnv = tableMetadata.outerEnv + (columnsParam -> patternBinding)
        val columnsExpressionMetadata = ExpressionMetadata(
            env = columnsEnv,
            operation = "columns",
            compileQuery = queryTerm => tableMetadata.compileQueryWithEnv(queryTerm, columnsEnv),
            level = level
        )

        val outputRowType = graphOutputRowType(term.tpe)
        val (outputLabels, outputTypes) = namedTupleInfo(normalizeValueType(outputRowType))
            .getOrElse(queryError("`graphTable` `columns` must return a named tuple"))
        if outputLabels.isEmpty then
            queryError("`graphTable` `columns` must contain at least one column")
        val columnTerms = extractNamedTupleTerms(columnBody, outputLabels.length, "columns")
        val outputAlias = tableMetadata.nextTableAlias()
        val compiledColumns = outputLabels.zip(outputTypes).zip(columnTerms).zipWithIndex.map:
            case (((label, fieldType), columnTerm), index) =>
                requireExpr(fieldType, "columns", Some(originOf(columnTerm)))
                val compiled = compileExpr(columnTerm, columnsExpressionMetadata)
                validateSimpleClause(compiled, columnsExpressionMetadata)
                val columnAlias = s"c${index + 1}"
                val item: Expr[SqlSelectItem] = '{
                    SqlSelectItem.Expr(${ compiled.expr }, Some(${ Expr(columnAlias) }))
                }
                val columnExpr: Expr[SqlExpr] =
                    '{ SqlExpr.Column(Some($outputAlias), ${ Expr(columnAlias) }) }
                val binding = RowTree.Leaf(
                    ScalarExpr(
                        columnExpr,
                        fieldType,
                        kind = ExprKind.Column(level),
                        columnName = Some(label)
                    )
                )
                (item, label -> binding)
        val columnItems = compiledColumns.map(_._1).toList
        val outputBinding = RowTree.Struct(compiledColumns.map(_._2).toList)
        val columnsExpression: Expr[List[SqlSelectItem]] = Expr.ofList(columnItems)

        val graphWhere = compileGraphMatchFilters(
            chain.filters,
            patternBinding,
            tableMetadata
        )

        val tableExpression: Expr[SqlTable] = '{
            SqlTable.Graph(
                false,
                ${ Expr(schema.name) },
                None,
                $patternsExpression,
                None,
                $graphWhere,
                None,
                $columnsExpression,
                None,
                Some(SqlTableAlias($outputAlias, Nil)),
                None
            )
        }
        TableSource(tableExpression, outputBinding)

    private def graphMethodArguments(call: Call): List[Term] =
        val explicit = explicitCallArguments(call).map(dereference)
        call.receiver match
            case Some(receiver) =>
                dereference(receiver) :: explicit
            case None =>
                explicit

    private def graphSchemaInfo(tpe: TypeRepr): GraphSchemaInfo =
        val schemaSymbol = Symbol.requiredClass("sqala.static.dsl.table.GraphSchema")
        val (nameType, namesType, valuesType) =
            tpe.widen.dealias.baseType(schemaSymbol) match
                case AppliedType(_, List(nameType, namesType, valuesType)) =>
                    (nameType, namesType, valuesType)
                case _ =>
                    queryError("could not determine the graph schema type")
        val name = graphTypeLevelString(nameType)
            .getOrElse(queryError("could not determine the graph name"))
        val fieldNames = tupleTypeElements(namesType)
            .getOrElse(queryError("could not determine graph schema fields"))
            .map: labelType =>
                graphTypeLevelString(labelType)
                    .getOrElse(queryError("invalid graph schema field name"))
        val elementTypes = tupleTypeElements(valuesType)
            .getOrElse(queryError("could not determine graph schema elements"))
        if fieldNames.length != elementTypes.length then
            queryError("invalid graph schema definition")
        val fields = fieldNames.zip(elementTypes).map:
            (fieldName, elementType) => graphSchemaField(fieldName, elementType)
        GraphSchemaInfo(name, fields)

    private def graphTypeLevelString(tpe: TypeRepr): Option[String] =
        tpe.dealias match
            case ConstantType(StringConstant(value)) =>
                Some(value)
            case AnnotatedType(inner, _) =>
                graphTypeLevelString(inner)
            case _ =>
                None

    private def graphSchemaField(
        fieldName: String,
        elementType: TypeRepr
    ): GraphSchemaField =
        val vertexSymbol = Symbol.requiredClass("sqala.static.dsl.table.GraphVertexSchema")
        val edgeSymbol = Symbol.requiredClass("sqala.static.dsl.table.GraphEdgeSchema")
        elementType.widen.dealias.baseType(vertexSymbol) match
            case AppliedType(_, List(entityType, labelType)) =>
                val label = graphTypeLevelString(labelType)
                    .getOrElse(queryError(s"""could not determine the label of graph field "$fieldName""""))
                GraphSchemaField(fieldName, isVertex = true, entityType, label)
            case _ =>
                elementType.widen.dealias.baseType(edgeSymbol) match
                    case AppliedType(_, List(entityType, labelType)) =>
                        val label = graphTypeLevelString(labelType)
                            .getOrElse(queryError(s"""could not determine the label of graph field "$fieldName""""))
                        GraphSchemaField(fieldName, isVertex = false, entityType, label)
                    case _ =>
                        queryError(s"""graph field "$fieldName" must be created by `vertex` or `edge`""")

    private def parseGraphMatchChain(body: Term): GraphMatchChain =
        var current = dereference(body)
        var columnsCall: Option[Call] = None
        var matchingCall: Option[Call] = None
        val filters = ListBuffer.empty[Call]
        while matchingCall.isEmpty do
            decomposeCall(current) match
                case Some(call) if call.name == "columns" && columnsCall.isEmpty =>
                    columnsCall = Some(call)
                    current = dereference(call.receiver.getOrElse(
                        queryError("`columns` requires a graph match receiver")
                    ))
                case Some(call) if call.name == "filter" && call.receiver.nonEmpty =>
                    filters += call
                    current = dereference(call.receiver.get)
                case Some(call) if call.name == "matching" =>
                    matchingCall = Some(call)
                case _ =>
                    queryError("invalid `graphTable` callback expression")
        GraphMatchChain(
            matchingCall.get,
            filters.toList.reverse,
            columnsCall.getOrElse(queryError("`graphTable` requires a `columns` clause"))
        )

    private def parseGraphPattern(
        term: Term,
        schema: GraphSchemaInfo,
        graphParam: Symbol
    ): List[ParsedGraphTerm] =
        val stripped = dereference(term)
        val call = decomposeCall(stripped)
            .getOrElse(queryError("invalid graph pattern"))
        call.name match
            case "is" =>
                val args = graphMethodArguments(call)
                args match
                    case List(aliasTerm, elementTerm) =>
                        val alias = literalString(aliasTerm)
                            .getOrElse(semanticError(
                                "matching",
                                "Graph pattern alias must be a string literal.",
                                originOf(aliasTerm)
                            ))
                        val element = parseGraphElement(elementTerm, schema, graphParam)
                        List(ParsedGraphTerm(
                            alias,
                            element._1,
                            element._2,
                            element._3,
                            None,
                            None
                        ))
                    case _ =>
                        queryError("invalid graph pattern binding")
            case "|-|" | "|~|" | "|->|" | "|~>|" | "|<-|" | "|<~|" =>
                val receiver = call.receiver.getOrElse(queryError("invalid graph pattern connector"))
                val rightTerm = explicitCallArguments(call).map(dereference).headOption
                    .getOrElse(queryError("invalid graph pattern connector"))
                val leftTerms = parseGraphPattern(receiver, schema, graphParam)
                val rightTerms = parseGraphPattern(rightTerm, schema, graphParam)
                if rightTerms.length != 1 then
                    queryError("graph pattern connector requires a single term on the right")
                val right = rightTerms.head
                if isGraphPatternPartType(receiver.tpe) then
                    if leftTerms.isEmpty then queryError("invalid graph pattern connector")
                    val edge = leftTerms.last
                    if edge.field.isVertex || !right.field.isVertex then
                        semanticError(
                            "matching",
                            "Graph pattern connector expects an edge followed by a vertex.",
                            originOf(stripped)
                        )
                    if edge.rightSymbol.nonEmpty then
                        semanticError("matching", "Edge pattern is already connected.", originOf(stripped))
                    val rightSymbol = rightConnectorSymbol(call.name)
                    leftTerms.dropRight(1) :+ edge.copy(rightSymbol = Some(rightSymbol)) :+ right
                else
                    if leftTerms.isEmpty then queryError("invalid graph pattern connector")
                    val left = leftTerms.last
                    if !left.field.isVertex || right.field.isVertex then
                        semanticError(
                            "matching",
                            "Graph pattern connector expects a vertex followed by an edge.",
                            originOf(stripped)
                        )
                    if right.leftSymbol.nonEmpty then
                        semanticError("matching", "Edge pattern is already connected.", originOf(stripped))
                    val leftSymbol = leftConnectorSymbol(call.name)
                    leftTerms :+ right.copy(leftSymbol = Some(leftSymbol))
            case other =>
                queryError(s"unsupported graph pattern operation `$other`")

    private def parseGraphElement(
        term: Term,
        schema: GraphSchemaInfo,
        graphParam: Symbol
    ): (GraphSchemaField, List[(List[Symbol], Term)], Option[ParsedGraphQuantifier]) =
        val stripped = dereference(term)
        decomposeCall(stripped) match
            case Some(call) if call.name == "selectDynamic" =>
                val receiver = call.receiver.getOrElse(queryError("invalid graph schema field access"))
                if !isGraphParameter(receiver, graphParam) then
                    queryError("invalid graph schema field access")
                val fieldName = call.argLists.flatten.iterator.flatMap(literalString).nextOption()
                    .getOrElse(queryError("graph schema field name must be a string literal"))
                val field = schema.fields.find(_.fieldName == fieldName)
                    .getOrElse(queryError(s"""unknown graph schema field "$fieldName""""))
                (field, Nil, None)
            case Some(call) if call.name == "filter" =>
                val receiver = call.receiver.getOrElse(queryError("invalid graph edge filter"))
                val (field, filters, quantifier) = parseGraphElement(receiver, schema, graphParam)
                if field.isVertex then
                    semanticError("matching", "Only edge pattern terms can have filters.", originOf(stripped))
                val (params, body) = findLambda(call)
                validateCallbackArity(1, params)
                (field, filters :+ (params, body), quantifier)
            case Some(call) if isGraphQuantifierMethod(call.name) =>
                val receiver = call.receiver.getOrElse(queryError("invalid graph edge quantifier"))
                val (field, filters, existingQuantifier) = parseGraphElement(receiver, schema, graphParam)
                if field.isVertex then
                    semanticError("matching", "Only edge pattern terms can have quantifiers.", originOf(stripped))
                if existingQuantifier.nonEmpty then
                    semanticError("matching", "Edge quantifiers cannot be nested.", originOf(stripped))
                val args = explicitCallArguments(call).map(dereference)
                val quantifier = parseGraphQuantifier(call.name, args, stripped)
                (field, filters, Some(quantifier))
            case _ =>
                queryError("invalid graph pattern term")

    private def isGraphParameter(term: Term, graphParam: Symbol): Boolean =
        val stripped = dereference(term)
        try
            stripped.symbol == graphParam
        catch
            case _: Throwable =>
                false

    private def isGraphPatternPartType(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.typeSymbol.fullName == "sqala.static.dsl.table.GraphPatternPart"

    private def isGraphQuantifierMethod(name: String): Boolean =
        name match
            case "*" | "+" | "?" | "between" | "least" | "most" | "at" =>
                true
            case _ =>
                false

    private def parseGraphQuantifier(
        name: String,
        args: List[Term],
        originTerm: Term
    ): ParsedGraphQuantifier =
        def integer(term: Term): Int =
            constantIntValue(term).getOrElse(
                semanticError("matching", "Graph quantifier bounds must be integer constants.", originOf(term))
            )
        name match
            case "*" =>
                ParsedGraphQuantifier.Asterisk
            case "+" =>
                ParsedGraphQuantifier.Plus
            case "?" =>
                ParsedGraphQuantifier.Question
            case "between" =>
                args match
                    case List(startTerm, endTerm) =>
                        val start = integer(startTerm)
                        val end = integer(endTerm)
                        if start < 0 || end < 0 then
                            semanticError("matching", "Graph quantifier bounds must be non-negative.", originOf(originTerm))
                        ParsedGraphQuantifier.Between(
                            Some(numberLiteralExpr(start)),
                            Some(numberLiteralExpr(end))
                        )
                    case _ =>
                        queryError("`between` expects two integer arguments")
            case "least" =>
                args match
                    case List(valueTerm) =>
                        val value = integer(valueTerm)
                        if value < 0 then
                            semanticError("matching", "Graph quantifier bounds must be non-negative.", originOf(originTerm))
                        ParsedGraphQuantifier.Between(Some(numberLiteralExpr(value)), None)
                    case _ =>
                        queryError("`least` expects one integer argument")
            case "most" =>
                args match
                    case List(valueTerm) =>
                        val value = integer(valueTerm)
                        if value < 0 then
                            semanticError("matching", "Graph quantifier bounds must be non-negative.", originOf(originTerm))
                        ParsedGraphQuantifier.Between(None, Some(numberLiteralExpr(value)))
                    case _ =>
                        queryError("`most` expects one integer argument")
            case "at" =>
                args match
                    case List(valueTerm) =>
                        val value = integer(valueTerm)
                        if value <= 0 then
                            semanticError("matching", "Graph quantifier quantity must be positive.", originOf(originTerm))
                        ParsedGraphQuantifier.Quantity(numberLiteralExpr(value))
                    case _ =>
                        queryError("`at` expects one integer argument")
            case other =>
                queryError(s"unsupported graph quantifier `$other`")

    private def graphQuantifierExpr(
        quantifier: ParsedGraphQuantifier
    ): Expr[SqlGraphQuantifier] =
        quantifier match
            case ParsedGraphQuantifier.Asterisk =>
                '{ SqlGraphQuantifier.Asterisk }
            case ParsedGraphQuantifier.Plus =>
                '{ SqlGraphQuantifier.Plus }
            case ParsedGraphQuantifier.Question =>
                '{ SqlGraphQuantifier.Question }
            case ParsedGraphQuantifier.Between(start, end) =>
                val startExpr = optionOf(start)
                val endExpr = optionOf(end)
                '{ SqlGraphQuantifier.Between($startExpr, $endExpr) }
            case ParsedGraphQuantifier.Quantity(quantity) =>
                '{ SqlGraphQuantifier.Quantity($quantity) }


    private def leftConnectorSymbol(name: String): SqlGraphSymbol =
        name match
            case "|-|" =>
                SqlGraphSymbol.Dash
            case "|~|" =>
                SqlGraphSymbol.Tilde
            case "|<-|" =>
                SqlGraphSymbol.LeftArrow
            case "|<~|" =>
                SqlGraphSymbol.LeftTildeArrow
            case other =>
                queryError(s"unsupported graph connector `$other`")

    private def rightConnectorSymbol(name: String): SqlGraphSymbol =
        name match
            case "|-|" =>
                SqlGraphSymbol.Dash
            case "|~|" =>
                SqlGraphSymbol.Tilde
            case "|->|" =>
                SqlGraphSymbol.RightArrow
            case "|~>|" =>
                SqlGraphSymbol.RightTildeArrow
            case other =>
                queryError(s"unsupported graph connector `$other`")

    private def graphSymbolExpr(symbol: SqlGraphSymbol): Expr[SqlGraphSymbol] =
        symbol match
            case SqlGraphSymbol.Dash =>
                '{ SqlGraphSymbol.Dash }
            case SqlGraphSymbol.Tilde =>
                '{ SqlGraphSymbol.Tilde }
            case SqlGraphSymbol.LeftArrow =>
                '{ SqlGraphSymbol.LeftArrow }
            case SqlGraphSymbol.RightArrow =>
                '{ SqlGraphSymbol.RightArrow }
            case SqlGraphSymbol.LeftTildeArrow =>
                '{ SqlGraphSymbol.LeftTildeArrow }
            case SqlGraphSymbol.RightTildeArrow =>
                '{ SqlGraphSymbol.RightTildeArrow }
            case SqlGraphSymbol.LeftRightArrow =>
                '{ SqlGraphSymbol.LeftRightArrow }

    private def graphEntityRow(
        entityType: TypeRepr,
        alias: Expr[String],
        level: Int
    ): RowTree[ScalarExpr] =
        entityRowBinding(entityType, alias, level, "graph entity")._2

    private def compileGraphFilterCondition(
        binding: RowTree[ScalarExpr],
        params: List[Symbol],
        body: Term,
        tableMetadata: TableMetadata
    ): Expr[SqlExpr] =
        val env = tableMetadata.outerEnv ++ bindParams(binding, params)
        val metadata = ExpressionMetadata(
            env = env,
            operation = "filter",
            compileQuery = queryTerm => tableMetadata.compileQueryWithEnv(queryTerm, env),
            level = tableMetadata.level
        )
        validateGraphFilterType(body)
        val compiled = compileExpr(body, metadata)
        validateSimpleClause(compiled, metadata)
        compiled.expr

    private def compileGraphEdgeFilters(
        filters: List[(List[Symbol], Term)],
        edgeRow: RowTree[ScalarExpr],
        tableMetadata: TableMetadata
    ): Expr[Option[SqlExpr]] =
        filters.foldLeft[Expr[Option[SqlExpr]]]('{ None }):
            case (current, (params, body)) =>
                val condition = compileGraphFilterCondition(
                    edgeRow,
                    params,
                    body,
                    tableMetadata
                )
                '{ QueryCompiler.andCondition($current, $condition) }

    private def compileGraphMatchFilters(
        filters: List[Call],
        patternBinding: RowTree[ScalarExpr],
        tableMetadata: TableMetadata
    ): Expr[Option[SqlExpr]] =
        filters.foldLeft[Expr[Option[SqlExpr]]]('{ None }):
            case (current, filterCall) =>
                val (params, body) = findLambda(filterCall)
                validateCallbackArity(1, params)
                val condition = compileGraphFilterCondition(
                    patternBinding,
                    params,
                    body,
                    tableMetadata
                )
                '{ QueryCompiler.andCondition($current, $condition) }

    private def validateGraphFilterType(body: Term): Unit =
        val valueType = normalizeValueType(body.tpe.widen)
        val valid = valueType.asType match
            case '[value] =>
                Expr.summon[sqala.metadata.SqlBoolean[value]].isDefined
        if !valid then
            semanticError("filter", "Graph filter condition must be a boolean expression.", originOf(body))

    private def graphOutputRowType(tpe: TypeRepr): TypeRepr =
        val graphSymbol = Symbol.requiredClass("sqala.static.dsl.table.GraphTable")
        tpe.widen.dealias.baseType(graphSymbol) match
            case AppliedType(_, List(rowType)) =>
                rowType
            case _ =>
                queryError("could not determine the `graphTable` result row type")