package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.order.*
import sqala.ast.quantifier.SqlQuantifier
import sqala.ast.statement.SqlQuery
import sqala.ast.token.SqlUnsafeCustomToken
import sqala.ast.window.*
import sqala.metadata.{AsSqlExpr, Interval, SqlString}
import sqala.static.compiler.ExprKind.*
import sqala.util.NonEmptyList

import scala.collection.mutable.ListBuffer
import scala.quoted.*

/**
 * Compiles typed DSL expressions into quoted runtime SQL expression ASTs.
 *
 * Receives row and query metadata produced by the main query compiler.
 */
private[sqala] trait ExprCompiler:
    this: CompilerMetadata =>

    import this.quotes.reflect.*

    private enum FunctionKind:
        case Scalar
        case Aggregate
        case Window
        case RowPattern(defineAllowed: Boolean)

    private final case class FunctionAnnotation(
        kind: FunctionKind,
        name: String,
        withBracket: Boolean
    )

    final case class CompiledOrdering(
        item: Expr[SqlOrderingItem],
        expr: CompiledExpr
    )

    private final case class FunctionArguments(
        args: List[CompiledExpr],
        sortBy: List[CompiledOrdering],
        withinGroup: List[CompiledOrdering]
    )

    private def combineValueTypes(
        types: List[TypeRepr],
        fallback: TypeRepr
    ): TypeRepr =
        types match
            case Nil =>
                fallback
            case head :: tail =>
                tail.foldLeft(head):
                    (left, right) =>
                        if left =:= right then left
                        else if left <:< right then right
                        else if right <:< left then left
                        else fallback

    private def inferExprValueType(term: Term): TypeRepr =
        term match
            case Typed(inner, _) =>
                inferExprValueType(inner)
            case Inlined(_, _, inner) =>
                inferExprValueType(inner)
            case Block(_, inner) =>
                inferExprValueType(inner)
            case If(_, thenBranch, elseBranch) =>
                combineValueTypes(
                    List(inferExprValueType(thenBranch), inferExprValueType(elseBranch)),
                    normalizeSqlType(term.tpe.widen)
                )
            case Match(_, cases) =>
                combineValueTypes(
                    cases.map(caseDef => inferExprValueType(caseDef.rhs)),
                    normalizeSqlType(term.tpe.widen)
                )
            case _ =>
                normalizeSqlType(term.tpe.widen)

    private def expressionValueType(
        original: Term,
        stripped: Term
    ): TypeRepr =
        stripped match
            case If(_, thenBranch, elseBranch) =>
                combineValueTypes(
                    List(inferExprValueType(thenBranch), inferExprValueType(elseBranch)),
                    normalizeSqlType(original.tpe.widen)
                )
            case Match(_, cases) =>
                combineValueTypes(
                    cases.map(caseDef => inferExprValueType(caseDef.rhs)),
                    normalizeSqlType(original.tpe.widen)
                )
            case _ =>
                normalizeSqlType(original.tpe.widen)

    private def isNoneExpression(term: Term): Boolean =
        val names = List(
            term.symbol.fullName,
            term.tpe.widen.dealias.typeSymbol.fullName
        ).map(_.stripSuffix("$"))
        names.contains("scala.None")

    private def hasSqlExpr(valueType: TypeRepr): Boolean =
        valueType.asType match
            case '[t] =>
                Expr.summon[AsSqlExpr[t]].isDefined

    private def finalizeExpr(
        compiled: CompiledExpr,
        queryMetadata: ExpressionMetadata
    ): CompiledExpr =
        val originTerm = compiled.origin.normalizedTerm
        val currentMatch = queryMetadata.grouping.exists: grouping =>
            !queryMetadata.insideAggregate && grouping.matches(originTerm)
        val outerMatch = queryMetadata.outerGroupings.exists(_.matches(originTerm))
        if currentMatch || outerMatch then
            compiled.copy(kind = ExprKind.Grouped(flatKinds(compiled.kind)))
        else
            compiled

    def compileExpr(
        term: Term,
        queryMetadata: ExpressionMetadata,
        forceInlined: Boolean = false,
        allowWindowFunction: Boolean = false
    ): CompiledExpr =
        withInlineCallSite(term):
            compileExprWithContext(term, queryMetadata, forceInlined, allowWindowFunction)

    private def compileExprWithContext(
        term: Term,
        queryMetadata: ExpressionMetadata,
        forceInlined: Boolean,
        allowWindowFunction: Boolean
    ): CompiledExpr =
        val effectiveMetadata =
            if forceInlined && !queryMetadata.forceInlined then
                queryMetadata.copy(forceInlined = true)
            else
                queryMetadata
        val origin = originOf(term)
        val compiled = compileExprInner(
            term,
            origin,
            effectiveMetadata,
            forceInlined || effectiveMetadata.forceInlined,
            allowWindowFunction
        )
        finalizeExpr(compiled, effectiveMetadata)

    private def compileExprInner(
        term: Term,
        origin: ExprOrigin,
        queryMetadata: ExpressionMetadata,
        forceInlined: Boolean,
        allowWindowFunction: Boolean
    ): CompiledExpr =
        val stripped = dereference(term)
        val operation = queryMetadata.operation
        resolveRow(stripped, queryMetadata.env) match
            case Some(RowTree.Leaf(scalar)) =>
                CompiledExpr(scalar.expr, scalar.kind, origin)
            case Some(_) =>
                queryError(s"expects a scalar expression for `$operation` but found a row")
            case None =>
                if isQueryTerm(stripped) then
                    queryError(
                        s"query values must be converted to expressions with `asExpr` for `$operation`"
                    )
                else
                    optionLiftArgument(stripped) match
                        case Some(argument) =>
                            compileExpr(argument, queryMetadata, forceInlined, allowWindowFunction)
                        case None =>
                            val valueType = expressionValueType(term, stripped)
                            val strippedCall = decomposeCall(stripped)
                            val explicitAsExpr = strippedCall.exists(call =>
                                isDslCall(call) && call.name == "asExpr"
                            )
                            if isNoneExpression(stripped) && !hasSqlExpr(valueType) then
                                CompiledExpr('{ SqlExpr.NullLiteral }, ExprKind.Value, origin)
                            else if explicitAsExpr then
                                compileCallExpr(
                                    strippedCall.get,
                                    queryMetadata,
                                    valueType,
                                    allowWindowFunction,
                                    origin
                                )
                            else
                                validateExpressionType(valueType, operation, Some(origin))
                                if isSqlTupleType(valueType) then
                                    compileTupleExpr(stripped, valueType, queryMetadata, origin)
                                else
                                    stripped match
                                        case If(condition, thenBranch, elseBranch) =>
                                            compileIfExpr(condition, thenBranch, elseBranch, queryMetadata, origin)
                                        case Match(selector, cases) =>
                                            compileMatchExpr(selector, cases, queryMetadata, origin)
                                        case _ =>
                                            decomposeCall(stripped) match
                                                case Some(call) if isBigDecimalConversion(call) =>
                                                    compileBigDecimalConversionExpr(
                                                        term,
                                                        valueType,
                                                        call,
                                                        queryMetadata,
                                                        origin
                                                    )
                                                case Some(call) =>
                                                    if referencesEnv(stripped, queryMetadata.env) ||
                                                        isDslCall(call) ||
                                                        containsDslCall(stripped)
                                                    then
                                                        compileCallExpr(
                                                            call,
                                                            queryMetadata,
                                                            valueType,
                                                            allowWindowFunction,
                                                            origin
                                                        )
                                                    else
                                                        convertRuntimeValueExpr(
                                                            stripped,
                                                            valueType,
                                                            operation,
                                                            queryMetadata,
                                                            forceInlined,
                                                            origin
                                                        )
                                                case None =>
                                                    if referencesEnv(stripped, queryMetadata.env) then
                                                        queryError(s"received an unsupported expression for `$operation`")
                                                    else
                                                        convertRuntimeValueExpr(
                                                            stripped,
                                                            valueType,
                                                            operation,
                                                            queryMetadata,
                                                            forceInlined,
                                                            origin
                                                        )

    def compileOrderingExprs(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): List[CompiledOrdering] =
        val stripped = dereference(term)
        val valueType = expressionValueType(term, stripped)
        compileOrderingElementExprs(term, valueType, queryMetadata)

    private def constantDivisionByZeroOrigin(term: Term): Option[ExprOrigin] =
        def loop(current: Term): Option[ExprOrigin] =
            val stripped = strip(current)
            stripped match
                case Apply(Select(receiver, "/"), List(right)) =>
                    if constantNumericValue(right).exists(_.compareTo(BigDecimal(0)) == 0) then
                        Some(originOf(right))
                    else
                        loop(receiver).orElse(loop(right))
                case Apply(fun, arguments) =>
                    loop(fun).orElse(arguments.iterator.flatMap(loop).nextOption())
                case TypeApply(fun, _) =>
                    loop(fun)
                case Select(qualifier, _) =>
                    loop(qualifier)
                case Block(stats, expr) =>
                    stats.iterator
                        .collect:
                            case vd: ValDef =>
                                vd.rhs
                        .flatten
                        .flatMap(loop)
                        .nextOption()
                        .orElse(loop(expr))
                case If(condition, thenBranch, elseBranch) =>
                    loop(condition).orElse(loop(thenBranch)).orElse(loop(elseBranch))
                case Match(selector, cases) =>
                    loop(selector).orElse(
                        cases.iterator.flatMap(caseDef => loop(caseDef.rhs)).nextOption()
                    )
                case _ =>
                    None
        loop(term)

    private def convertRuntimeValueExpr(
        term: Term,
        valueType: TypeRepr,
        operation: String,
        queryMetadata: ExpressionMetadata,
        forceInlined: Boolean,
        origin: ExprOrigin
    ): CompiledExpr =
        constantDivisionByZeroOrigin(term).foreach: divisionOrigin =>
            semanticError(operation, "Division by zero.", divisionOrigin)
        val inlined = forceInlined || queryMetadata.forceInlined
        valueType.asType match
            case '[t] =>
                Expr.summon[AsSqlExpr[t]] match
                    case Some(instance) =>
                        val value = term.asExprOf[t]
                        val expr = '{ $instance.asSqlExpr($value, ${Expr(inlined)}) }
                        if !inlined then
                            queryMetadata.parameterizedLiteralSites.foreach(_ += origin)
                        CompiledExpr(expr, ExprKind.Value, origin)
                    case None =>
                        semanticError(
                            operation,
                            nonSqlValueMessage(Type.show[t], operation),
                            origin
                        )

    protected def compileSubqueryExpr(
        term: Term,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val state = queryMetadata.compileQuery(term)
        if state.size != QuerySize.OneRow then
            semanticError(
                queryMetadata.operation,
                "More than one row returned by a subquery used as an expression.",
                origin
            )
        val query = queryAstExpr(state.ast)
        val expr: Expr[SqlExpr] = '{ SqlExpr.Subquery($query) }
        CompiledExpr(expr, state.outerKind, origin)

    private def unwrapOptionType(tpe: TypeRepr): TypeRepr =
        val current = tpe.widen.dealias
        current match
            case AppliedType(constructor, List(argument))
                if constructor.typeSymbol.fullName == "scala.Option" =>
                unwrapOptionType(argument)
            case _ =>
                current

    private def castSqlType(tpe: TypeRepr): Expr[SqlType] =
        val target = unwrapOptionType(tpe)
        if target =:= TypeRepr.of[String] then '{ SqlType.Varchar(None) }
        else if target =:= TypeRepr.of[Int] then '{ SqlType.Int }
        else if target =:= TypeRepr.of[Long] then '{ SqlType.Long }
        else if target =:= TypeRepr.of[Float] then '{ SqlType.Float }
        else if target =:= TypeRepr.of[Double] then '{ SqlType.Double }
        else if target =:= TypeRepr.of[BigDecimal] then '{ SqlType.Decimal(Some((38, 10))) }
        else if target =:= TypeRepr.of[sqala.metadata.Json] then '{ SqlType.Json }
        else if target =:= TypeRepr.of[java.time.LocalDateTime] then '{ SqlType.Timestamp(None) }
        else if target =:= TypeRepr.of[java.time.OffsetDateTime] then
            '{ SqlType.Timestamp(Some(SqlTimeZoneMode.With)) }
        else queryError(s"unsupported cast target type ${target.show}")

    private def compileCastExpr(
        call: Call,
        resultType: TypeRepr,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operand = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError("expects an operand for `as`"))
        val compiled = compileExpr(operand, queryMetadata)
        val targetType = castSqlType(resultType)
        val expr: Expr[SqlExpr] = '{ SqlExpr.Cast(${compiled.expr}, $targetType) }
        CompiledExpr(expr, combineKind(compiled.kind), origin, List(compiled))

    private def isRawExprCall(term: Term): Boolean =
        decomposeCall(term).exists(_.name == "rawExpr")

    private def extractRepeatedTerms(term: Term): List[Term] =
        strip(term) match
            case Repeated(elements, _) =>
                elements
            case Typed(inner, _) =>
                extractRepeatedTerms(inner)
            case Apply(_, args) =>
                args.flatMap:
                    case Typed(Repeated(elements, _), _) =>
                        elements
                    case Repeated(elements, _) =>
                        elements
                    case argument =>
                        extractRepeatedTerms(argument)
            case _ =>
                Nil

    private def extractRepeatedStrings(term: Term): List[String] =
        extractRepeatedTerms(term).map:
            case Literal(StringConstant(value)) =>
                value
            case other =>
                queryError(s"expects literal string parts in raw expression, found ${other.show}")

    private def compileRawExprExpr(
        rawTerm: Term,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val call = decomposeCall(rawTerm)
            .filter(_.name == "rawExpr")
            .getOrElse(queryError("expects a rawExpr expression"))
        val context = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError("expects rawExpr string parts"))
        val parts = extractRepeatedStrings(context)
        val argsTerm = call.argLists.lift(1).flatMap(_.headOption)
            .orElse(call.argLists.flatten.drop(1).headOption)
        val args = argsTerm.map(extractRepeatedTerms).getOrElse(Nil)
        val compiledArgs = args.map: argument =>
            compileExpr(argument, queryMetadata)
        final case class RawToken(keyword: Option[String], expr: Option[Expr[SqlExpr]])
        val tokens = ListBuffer.empty[RawToken]
        def addWords(word: String): Unit =
            word.trim.split(" ").filter(_.nonEmpty).foreach: keyword =>
                tokens += RawToken(Some(keyword), None)
        if parts.nonEmpty then
            addWords(parts.head)
            parts.tail.zipWithIndex.foreach: (word, index) =>
                if index < compiledArgs.length then
                    tokens += RawToken(None, Some(compiledArgs(index).expr))
                addWords(word)
        def tokenExpr(token: RawToken): Expr[SqlUnsafeCustomToken] =
            token.keyword match
                case Some(keyword) =>
                    '{ SqlUnsafeCustomToken.Keyword(${Expr(keyword)}) }
                case None =>
                    token.expr match
                        case Some(expr) =>
                            '{ SqlUnsafeCustomToken.Expr($expr) }
                        case None =>
                            queryError("invalid raw expression token")
        def listExpr(values: List[RawToken]): Expr[List[SqlUnsafeCustomToken]] =
            values match
                case Nil =>
                    '{ Nil }
                case head :: tail =>
                    val headExpr = tokenExpr(head)
                    val tailExpr = listExpr(tail)
                    '{ $headExpr :: $tailExpr }
        val tokenList = listExpr(tokens.toList)
        val expr: Expr[SqlExpr] = '{ SqlExpr.UnsafeCustom($tokenList) }
        CompiledExpr(expr, combineKind(compiledArgs.map(_.kind)), origin, compiledArgs)

    private def listElementType(tpe: TypeRepr): Option[TypeRepr] =
        val listSymbol = Symbol.requiredClass("scala.collection.immutable.List")
        tpe.widen.dealias.baseType(listSymbol) match
            case AppliedType(constructor, List(element)) if constructor.typeSymbol == listSymbol =>
                Some(element)
            case _ =>
                None

    private def emptyBooleanExpr(value: Int): Expr[SqlExpr] =
        '{
            SqlExpr.Binary(
                SqlExpr.NumberLiteral[Int](1),
                SqlBinaryOperator.Equal,
                SqlExpr.NumberLiteral[Int](${Expr(value)})
            )
        }

    private def combineBooleanExprs(
        values: List[Expr[SqlExpr]],
        operator: SqlBinaryOperator
    ): Expr[SqlExpr] =
        val op: Expr[SqlBinaryOperator] =
            if operator == SqlBinaryOperator.And then '{ SqlBinaryOperator.And }
            else '{ SqlBinaryOperator.Or }
        values match
            case Nil =>
                emptyBooleanExpr(if operator == SqlBinaryOperator.And then 1 else 0)
            case head :: tail =>
                tail.foldLeft(head): (left, right) =>
                    '{ SqlExpr.Binary($left, $op, $right) }

    private def compileExpandedBooleanAggregateExpr(
        valuesTerm: Term,
        param: Symbol,
        body: Term,
        operator: SqlBinaryOperator,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val values = extractRepeatedTerms(valuesTerm)
        val operationName =
            if operator == SqlBinaryOperator.And then "allOf" else "anyOf"
        val bodyMetadata = queryMetadata.copy(operation = operationName)
        val compiled = values.map: value =>
            val substituted = normalizeTerm(body, Map(param -> value))
            compileExpr(substituted, bodyMetadata)
        val sqlExpr = combineBooleanExprs(compiled.map(_.expr), operator)
        val kind =
            if compiled.isEmpty then ExprKind.Value
            else combineKind(compiled.map(_.kind))
        CompiledExpr(sqlExpr, kind, origin, compiled)

    private def compileBooleanAggregateExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val valuesTerm = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError(s"expects values for `${call.name}`"))
        val (params, body) = findLambda(call)
        val param = params.headOption
            .getOrElse(queryError(s"expects a callback for `${call.name}`"))
        val operator =
            if call.name == "allOf" then SqlBinaryOperator.And
            else SqlBinaryOperator.Or
        if referencesEnv(valuesTerm, queryMetadata.env) then
            compileExpandedBooleanAggregateExpr(
                valuesTerm,
                param,
                body,
                operator,
                queryMetadata,
                origin
            )
        else
            val itemType = listElementType(valuesTerm.tpe)
                .getOrElse(queryError(s"expects a List value for `${call.name}`"))
            itemType.asType match
                case '[item] =>
                    val valuesExpr = valuesTerm.asExprOf[scala.collection.immutable.List[item]]
                    val bodyMetadata = queryMetadata.copy(operation = call.name)
                    val placeholder: Expr[item] = '{ (throw new NotImplementedError()): item }
                    val sample = compileExpr(
                        normalizeTerm(body, Map(param -> placeholder.asTerm)),
                        bodyMetadata
                    )
                    val kind =
                        if sample.kind == ExprKind.Value && sample.children.isEmpty then ExprKind.Value
                        else combineKind(sample.kind)
                    val opExpr: Expr[SqlBinaryOperator] =
                        if operator == SqlBinaryOperator.And then '{ SqlBinaryOperator.And }
                        else '{ SqlBinaryOperator.Or }
                    val emptyRight: Expr[Int] =
                        if operator == SqlBinaryOperator.And then '{ 1 } else '{ 0 }
                    def compileItem(item: Expr[item]): Expr[SqlExpr] =
                        val substituted = normalizeTerm(body, Map(param -> item.asTerm))
                        compileExpr(substituted, bodyMetadata).expr
                    val expr: Expr[SqlExpr] = '{
                        val values = $valuesExpr
                        val exprs = values.map: item =>
                            ${ compileItem('item) }
                        if exprs.isEmpty then
                            SqlExpr.Binary(
                                SqlExpr.NumberLiteral[Int](1),
                                SqlBinaryOperator.Equal,
                                SqlExpr.NumberLiteral[Int]($emptyRight)
                            )
                        else
                            exprs.reduceLeft: (left, right) =>
                                SqlExpr.Binary(left, $opExpr, right)
                    }
                    CompiledExpr(expr, kind, origin, List(sample))
                case _ =>
                    queryError(s"expects a List value for `${call.name}`")

    private def compileExistsExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val queryTerm = call.argLists.flatten.headOption
            .getOrElse(queryError("expects a query for `exists`"))
        val state = queryMetadata.compileQuery(queryTerm)
        val query = queryAstExpr(state.ast)
        val expr: Expr[SqlExpr] = '{ SqlExpr.ExistsPredicate($query) }
        CompiledExpr(expr, state.outerKind, origin)

    private def compileGroupingExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val value = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError("expects a value for `grouping`"))
        val terms = tupleElementsOrSelf(value)
        val compiledItems = terms.map(compileExpr(_, queryMetadata.copy(insideAggregate = true)))
        val grouping = queryMetadata.grouping
        compiledItems.foreach: item =>
            val matched = grouping.exists(_.matches(item.origin.normalizedTerm))
            if !matched then
                semanticError(
                    queryMetadata.operation,
                    "Arguments to `grouping` must be grouping expressions of the associated query level.",
                    item.origin
                )
        val nonEmpty = compiledItems match
            case head :: tail =>
                nonEmptyListOf(head.expr, tail.map(_.expr))
            case Nil =>
                queryError("expects at least one expression for `grouping`")
        val sqlExpr: Expr[SqlExpr] = '{ SqlExpr.Grouping($nonEmpty) }
        val innerKinds = compiledItems.flatMap(item => flatKinds(item.kind))
        CompiledExpr(sqlExpr, ExprKind.Agg(innerKinds), origin, compiledItems)

    private def compileTimePartExpr(
        call: Call,
        resultType: TypeRepr,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operand = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError(s"expects an operand for `${call.name}`"))
        val isInterval = unwrapOptionType(resultType) <:< TypeRepr.of[Interval]
        if isInterval then
            val value = strip(operand) match
                case Literal(IntConstant(number)) =>
                    number.toString
                case _ =>
                    queryError(s"`${call.name}` interval constructor expects a literal integer")
            val field: Expr[SqlIntervalField] = call.name match
                case "year" =>
                    '{ SqlIntervalField.Single(SqlTimeUnit.Year) }
                case "month" =>
                    '{ SqlIntervalField.Single(SqlTimeUnit.Month) }
                case "day" =>
                    '{ SqlIntervalField.Single(SqlTimeUnit.Day) }
                case "hour" =>
                    '{ SqlIntervalField.Single(SqlTimeUnit.Hour) }
                case "minute" =>
                    '{ SqlIntervalField.Single(SqlTimeUnit.Minute) }
                case "second" =>
                    '{ SqlIntervalField.Single(SqlTimeUnit.Second) }
                case other =>
                    queryError(s"unsupported interval unit `$other`")
            val expr: Expr[SqlExpr] = '{ SqlExpr.IntervalLiteral(${Expr(value)}, $field) }
            CompiledExpr(expr, ExprKind.Value, origin)
        else
            val unit: Expr[SqlTimeUnit] = call.name match
                case "year" =>
                    '{ SqlTimeUnit.Year }
                case "month" =>
                    '{ SqlTimeUnit.Month }
                case "day" =>
                    '{ SqlTimeUnit.Day }
                case "hour" =>
                    '{ SqlTimeUnit.Hour }
                case "minute" =>
                    '{ SqlTimeUnit.Minute }
                case "second" =>
                    '{ SqlTimeUnit.Second }
                case other =>
                    queryError(s"unsupported extract unit `$other`")
            val compiled = compileExpr(operand, queryMetadata)
            val expr: Expr[SqlExpr] = '{ SqlExpr.ExtractFunc($unit, ${compiled.expr}) }
            CompiledExpr(expr, combineKind(compiled.kind), origin, List(compiled))

    private def extractQuantifiedSubquery(
        term: Term
    ): Option[(Expr[SqlSubqueryQuantifier], Term)] =
        decomposeCall(dereference(term)).flatMap: call =>
            if call.name == "any" || call.name == "all" then
                call.argLists.flatten.headOption.map: queryTerm =>
                    val quantifier: Expr[SqlSubqueryQuantifier] =
                        if call.name == "any" then '{ SqlSubqueryQuantifier.Any }
                        else '{ SqlSubqueryQuantifier.All }
                    (quantifier, queryTerm)
            else None

    private def isBigDecimalConversion(call: Call): Boolean =
        call.symbol.owner.fullName.startsWith("scala.math.BigDecimal") &&
            (call.name match
                case "int2bigDecimal" | "long2bigDecimal" | "double2bigDecimal" |
                     "javaBigDecimal2bigDecimal" => true
                case _ =>
                    false)

    private def compileBigDecimalConversionExpr(
        term: Term,
        valueType: TypeRepr,
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val argument = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError(s"expects one argument for `${call.name}` in `$operation`"))
        val argumentType = argument.tpe.widen
        val argumentIsSql =
            argumentType.asType match
                case '[t] =>
                    Expr.summon[AsSqlExpr[t]].isDefined
        if argumentIsSql then
            compileExpr(argument, queryMetadata)
        else if referencesEnv(argument, queryMetadata.env) then
            val argumentOrigin = originOf(argument)
            requireExpr(argumentType, operation, Some(argumentOrigin))
            semanticError(
                operation,
                nonSqlValueMessage(argumentType.show, operation),
                argumentOrigin
            )
        else
            convertRuntimeValueExpr(term, valueType, operation, queryMetadata, queryMetadata.forceInlined, origin)

    private def containsDslCall(term: Term): Boolean =
        decomposeCall(term).exists(isDslCall) || (term match
            case Ident(_) | Literal(_) | This(_) | Super(_, _) | New(_) =>
                false
            case Select(qualifier, _) =>
                containsDslCall(qualifier)
            case Apply(fun, args) =>
                containsDslCall(fun) || args.exists(containsDslCall)
            case TypeApply(fun, _) =>
                containsDslCall(fun)
            case Typed(inner, _) =>
                containsDslCall(inner)
            case Inlined(_, bindings, body) =>
                bindings.exists:
                    case vd: ValDef =>
                        vd.rhs.exists(containsDslCall)
                    case _ =>
                        false
                || containsDslCall(body)
            case Block(stats, body) =>
                stats.exists:
                    case vd: ValDef =>
                        vd.rhs.exists(containsDslCall)
                    case _ =>
                        false
                || containsDslCall(body)
            case If(condition, thenBranch, elseBranch) =>
                containsDslCall(condition) ||
                    containsDslCall(thenBranch) ||
                    containsDslCall(elseBranch)
            case Match(selector, cases) =>
                containsDslCall(selector) || cases.exists: caseDef =>
                    caseDef.guard.exists(containsDslCall) ||
                        containsDslCall(caseDef.rhs)
            case NamedArg(_, value) =>
                containsDslCall(value)
            case Repeated(elements, _) =>
                elements.exists(containsDslCall)
            case Assign(lhs, rhs) =>
                containsDslCall(lhs) || containsDslCall(rhs)
            case Return(expr, _) =>
                containsDslCall(expr)
            case _ =>
                false)

    private def referencesEnv(
        term: Term,
        env: Map[Symbol, RowTree[ScalarExpr]]
    ): Boolean =
        term match
            case Ident(name) =>
                env.contains(term.symbol) || env.exists((symbol, _) => symbol.name == name)
            case Select(qualifier, _) =>
                referencesEnv(qualifier, env)
            case Apply(fun, args) =>
                referencesEnv(fun, env) || args.exists(referencesEnv(_, env))
            case TypeApply(fun, _) =>
                referencesEnv(fun, env)
            case Typed(inner, _) =>
                referencesEnv(inner, env)
            case Inlined(_, bindings, body) =>
                bindings.exists:
                    case vd: ValDef =>
                        vd.rhs.exists(referencesEnv(_, env))
                    case _ =>
                        false
                || referencesEnv(body, env)
            case Block(stats, body) =>
                stats.exists:
                    case vd: ValDef =>
                        vd.rhs.exists(referencesEnv(_, env))
                    case _ =>
                        true
                || referencesEnv(body, env)
            case If(condition, thenBranch, elseBranch) =>
                referencesEnv(condition, env) ||
                    referencesEnv(thenBranch, env) ||
                    referencesEnv(elseBranch, env)
            case Match(selector, cases) =>
                referencesEnv(selector, env) || cases.exists:
                    caseDef =>
                        caseDef.guard.exists(referencesEnv(_, env)) ||
                            referencesEnv(caseDef.rhs, env)
            case Literal(_) =>
                false
            case NamedArg(_, value) =>
                referencesEnv(value, env)
            case Repeated(elements, _) =>
                elements.exists(referencesEnv(_, env))
            case This(_) | Super(_, _) | New(_) =>
                false
            case Assign(lhs, rhs) =>
                referencesEnv(lhs, env) || referencesEnv(rhs, env)
            case Return(expr, _) =>
                referencesEnv(expr, env)
            case Closure(meth, _) =>
                referencesEnv(meth, env)
            case While(condition, body) =>
                referencesEnv(condition, env) || referencesEnv(body, env)
            case Try(body, cases, finalizer) =>
                referencesEnv(body, env) ||
                    cases.exists(caseDef =>
                        caseDef.guard.exists(referencesEnv(_, env)) ||
                            referencesEnv(caseDef.rhs, env)
                    ) ||
                    finalizer.exists(referencesEnv(_, env))
            case _ =>
                true

    private def compileIfExpr(
        condition: Term,
        thenBranch: Term,
        elseBranch: Term,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val conditionCompiled = compileExpr(condition, queryMetadata)
        val thenCompiled = compileExpr(thenBranch, queryMetadata)
        val elseCompiled = compileExpr(elseBranch, queryMetadata)
        val branch: Expr[SqlCaseBranch] =
            '{ SqlCaseBranch(${conditionCompiled.expr}, ${thenCompiled.expr}) }
        val branches = nonEmptyListOf(branch, Nil)
        val expr: Expr[SqlExpr] =
            '{ SqlExpr.Case($branches, Some(${elseCompiled.expr})) }
        CompiledExpr(
            expr,
            combineKind(List(conditionCompiled.kind, thenCompiled.kind, elseCompiled.kind)),
            origin,
            List(conditionCompiled, thenCompiled, elseCompiled)
        )

    private def compileMatchExpr(
        selector: Term,
        cases: List[CaseDef],
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        compileSqlMatchExpr(selector, cases, queryMetadata, origin)

    private def compileSqlMatchExpr(
        selector: Term,
        cases: List[CaseDef],
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val selectorCompiled = compileExpr(selector, queryMetadata)
        val selectorExpr = selectorCompiled.expr
        val allCompiled = ListBuffer.empty[CompiledExpr]
        allCompiled += selectorCompiled
        val searched = cases.exists(_.guard.isDefined)
        val branches = ListBuffer.empty[Expr[SqlCaseBranch]]
        var defaultBranch: Option[Expr[SqlExpr]] = None

        def compileBody(body: Term, bind: Option[Symbol]): Expr[SqlExpr] =
            val boundTerm = bind match
                case Some(symbol) =>
                    normalizeTerm(body, Map(symbol -> selector))
                case None =>
                    body
            val compiled = compileExpr(boundTerm, queryMetadata)
            allCompiled += compiled
            compiled.expr

        def isCatchAll(pattern: Tree): Option[Option[Symbol]] =
            pattern match
                case Wildcard() =>
                    Some(None)
                case Bind(_, Wildcard()) =>
                    Some(if pattern.symbol.exists then Some(pattern.symbol) else None)
                case _ =>
                    None

        def compileSearchedCondition(
            pattern: Term,
            guard: Option[Term]
        ): Expr[SqlExpr] =
            val patternCompiled = compileExpr(pattern, queryMetadata)
            allCompiled += patternCompiled
            val matchCondition: Expr[SqlExpr] = '{
                SqlExpr.Binary(
                    $selectorExpr,
                    SqlBinaryOperator.Equal,
                    ${patternCompiled.expr}
                )
            }
            guard match
                case Some(guardTerm) =>
                    val guardCompiled = compileExpr(guardTerm, queryMetadata)
                    allCompiled += guardCompiled
                    '{
                        SqlExpr.Binary(
                            $matchCondition,
                            SqlBinaryOperator.And,
                            ${guardCompiled.expr}
                        )
                    }
                case None =>
                    matchCondition

        def addPattern(
            pattern: Tree,
            guard: Option[Term],
            body: Term
        ): Unit =
            isCatchAll(pattern) match
                case Some(bind) =>
                    guard match
                        case None =>
                            if defaultBranch.isEmpty then
                                defaultBranch = Some(compileBody(body, bind))
                        case Some(guardTerm) =>
                            val boundGuard = bind match
                                case Some(symbol) =>
                                    normalizeTerm(guardTerm, Map(symbol -> selector))
                                case None =>
                                    guardTerm
                            val guardCompiled = compileExpr(boundGuard, queryMetadata)
                            allCompiled += guardCompiled
                            val thenExpr = compileBody(body, bind)
                            val branch: Expr[SqlCaseBranch] =
                                '{ SqlCaseBranch(${guardCompiled.expr}, $thenExpr) }
                            branches += branch
                case None =>
                    pattern match
                        case Alternatives(patterns) =>
                            patterns.foreach(addPattern(_, guard, body))
                        case literal: Literal =>
                            val thenExpr = compileBody(body, None)
                            if searched then
                                val condition = compileSearchedCondition(literal, guard)
                                val branch: Expr[SqlCaseBranch] =
                                    '{ SqlCaseBranch($condition, $thenExpr) }
                                branches += branch
                            else
                                val patternCompiled = compileExpr(literal, queryMetadata)
                                allCompiled += patternCompiled
                                val branch: Expr[SqlCaseBranch] =
                                    '{ SqlCaseBranch(${patternCompiled.expr}, $thenExpr) }
                                branches += branch
                        case _ =>
                            queryError(s"unsupported match pattern in `${queryMetadata.operation}`")

        cases.foreach:
            caseDef =>
                addPattern(caseDef.pattern, caseDef.guard, caseDef.rhs)

        val branchList = branches.toList
        val expr =
            if branchList.isEmpty then
                defaultBranch.getOrElse(
                    queryError(s"match expression has no branches in `${queryMetadata.operation}`")
                )
            else
                val nonEmptyBranches = nonEmptyListOf(branchList.head, branchList.tail)
                if searched then
                    '{ SqlExpr.Case($nonEmptyBranches, ${optionOf(defaultBranch)}) }
                else
                    '{ SqlExpr.SimpleCase($selectorExpr, $nonEmptyBranches, ${optionOf(defaultBranch)}) }
        val compiledChildren = allCompiled.toList
        val kind =
            if compiledChildren.isEmpty then ExprKind.Value
            else combineKind(compiledChildren.map(_.kind))
        CompiledExpr(expr, kind, origin, compiledChildren)

    private def compileTupleExpr(
        term: Term,
        valueType: TypeRepr,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val elementTypes = tupleTypeElements(valueType)
            .getOrElse(queryError(s"expects a tuple expression for `$operation`"))
        if elementTypes.isEmpty then
            queryError(s"empty tuples cannot be used as SQL expressions for `$operation`")
        val elements = extractDirectTupleTerms(term, elementTypes.length, operation)
        val compiled = elementTypes.zip(elements).map:
            (_, element) =>
                compileExpr(element, queryMetadata)
        val tuple =
            compiled match
                case head :: tail =>
                    val tailExpr = listOf(tail.map(_.expr))
                    '{ new NonEmptyList[SqlExpr](${head.expr}, $tailExpr) }
                case Nil =>
                    queryError(s"empty tuples cannot be used as SQL expressions for `$operation`")
        val expr: Expr[SqlExpr] = '{ SqlExpr.Tuple($tuple) }
        CompiledExpr(
            expr,
            combineKind(compiled.map(_.kind)),
            origin,
            compiled
        )

    private def functionAnnotation(symbol: Symbol): Option[FunctionAnnotation] =
        symbol.annotations.iterator.flatMap:
            annotation =>
                val annotationName = annotation.tpe.typeSymbol.name
                val args = annotationArgumentTerms(annotation)
                annotationName match
                    case "scalarFunction" =>
                        args match
                            case name :: rest =>
                                annotationString(name).map:
                                    sqlName =>
                                        val withBracket =
                                            rest.headOption.flatMap(annotationBoolean).getOrElse(true)
                                        FunctionAnnotation(FunctionKind.Scalar, sqlName, withBracket)
                            case Nil =>
                                None
                    case "aggFunction" =>
                        args.headOption.flatMap(annotationString).map:
                            sqlName =>
                                FunctionAnnotation(FunctionKind.Aggregate, sqlName, true)
                    case "windowFunction" =>
                        args.headOption.flatMap(annotationString).map:
                            sqlName =>
                                FunctionAnnotation(FunctionKind.Window, sqlName, true)
                    case "rowPatternFunction" =>
                        args match
                            case name :: rest =>
                                annotationString(name).map:
                                    sqlName =>
                                        val defineAllowed =
                                            rest.headOption.flatMap(annotationBoolean).getOrElse(true)
                                        FunctionAnnotation(FunctionKind.RowPattern(defineAllowed), sqlName, true)
                            case Nil =>
                                None
                    case _ =>
                        None
        .nextOption()

    private def matchPhaseAnnotation(symbol: Symbol): Option[String] =
        symbol.annotations.iterator.flatMap: annotation =>
            if annotation.tpe.typeSymbol.name == "matchPhase" then
                annotationArgumentTerms(annotation).headOption.flatMap(annotationString)
            else None
        .nextOption()

    private def compileFunctionArguments(
        call: Call,
        queryMetadata: ExpressionMetadata
    ): FunctionArguments =
        val args = ListBuffer.empty[CompiledExpr]
        val sortBy = ListBuffer.empty[CompiledOrdering]
        val withinGroup = ListBuffer.empty[CompiledOrdering]
        explicitCallArgumentsWithNames(call).foreach:
            (name, term) =>
                name match
                    case Some("sortBy") =>
                        sortBy ++= compileOrderingExprs(term, queryMetadata)
                    case Some("withinGroup") =>
                        withinGroup ++= compileOrderingExprs(term, queryMetadata)
                    case _ =>
                        args += compileExpr(term, queryMetadata)
        FunctionArguments(args.toList, sortBy.toList, withinGroup.toList)

    private def functionQuantifier(call: Call): Option[SqlQuantifier] =
        if call.name.endsWith("Distinct") then Some(SqlQuantifier.Distinct)
        else None

    private def quantifierToExpr(
        quantifier: Option[SqlQuantifier]
    ): Expr[Option[SqlQuantifier]] =
        quantifier match
            case Some(SqlQuantifier.Distinct) =>
                '{ Some(SqlQuantifier.Distinct) }
            case Some(other) =>
                queryError(s"unsupported aggregate quantifier `${other.toString}`")
            case None =>
                '{ None }

    private def compileGeneralFuncExpr(
        name: String,
        quantifier: Option[SqlQuantifier],
        arguments: FunctionArguments
    ): Expr[SqlExpr.GeneralFunc] =
        val quantifierExpr = quantifierToExpr(quantifier)
        val argsExpr = listOf(arguments.args.map(_.expr))
        val orderByExpr = listOf(arguments.sortBy.map(_.item))
        val withinGroupExpr = listOf(arguments.withinGroup.map(_.item))
        '{
            SqlExpr.GeneralFunc(
                $quantifierExpr,
                ${Expr(name)},
                $argsExpr,
                $orderByExpr,
                $withinGroupExpr,
                None
            )
        }

    private def argumentExpressions(arguments: FunctionArguments): List[CompiledExpr] =
        arguments.args ++
            arguments.sortBy.map(_.expr) ++
            arguments.withinGroup.map(_.expr)

    private def argumentKind(arguments: FunctionArguments): ExprKind =
        combineKind(argumentExpressions(arguments).map(_.kind))

    private def isAggregateFilterCall(call: Call): Boolean =
        isDslCall(call) && call.name == "filter" && call.receiver.isEmpty

    private def isAggregateTarget(term: Term): Boolean =
        val stripped = dereference(term)
        decomposeCall(stripped).exists: call =>
            if isAggregateFilterCall(call) then
                call.argLists.headOption.flatMap(_.headOption).exists(isAggregateTarget)
            else
                functionAnnotation(call.symbol).exists(_.kind == FunctionKind.Aggregate)

    private def failOnKind(
        compiled: CompiledExpr,
        queryMetadata: ExpressionMetadata,
        predicate: ExprKind => Boolean,
        message: String
    ): Unit =
        if predicate(compiled.kind) then
            val site = findKindSite(compiled, predicate).getOrElse(compiled)
            semanticError(queryMetadata.operation, message, site.origin)

    private def failOnKindIn(
        compiledArgs: List[CompiledExpr],
        argKind: ExprKind,
        queryMetadata: ExpressionMetadata,
        fallbackOrigin: ExprOrigin,
        check: ExprKind => Boolean,
        sitePredicate: ExprKind => Boolean,
        message: String
    ): Unit =
        if check(argKind) then
            val site = findKindSiteIn(compiledArgs, sitePredicate)
                .getOrElse(CompiledExpr('{ SqlExpr.NullLiteral }, argKind, fallbackOrigin))
            semanticError(queryMetadata.operation, message, site.origin)

    private def validateAggregateArguments(
        compiledArgs: List[CompiledExpr],
        argKind: ExprKind,
        queryMetadata: ExpressionMetadata,
        fallbackOrigin: ExprOrigin
    ): Unit =
        failOnKindIn(
            compiledArgs,
            argKind,
            queryMetadata,
            fallbackOrigin,
            kind => hasWindow(kind),
            kind => hasWindow(kind),
            "Aggregate function calls cannot contain window function calls."
        )
        failOnKindIn(
            compiledArgs,
            argKind,
            queryMetadata,
            fallbackOrigin,
            kind => hasUngroupedKinds(excludeCurrentLevelColumn(flatKinds(kind), queryMetadata.level)),
            kind => hasUngroupedColumn(excludeCurrentLevelKind(kind, queryMetadata.level)),
            "Aggregate functions cannot reference ungrouped columns from an outer query."
        )

    private def validateJsonAggregateCall(
        compiledArgs: List[CompiledExpr],
        argKind: ExprKind,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): Unit =
        validateAggregateArguments(compiledArgs, argKind, queryMetadata, origin)
        failOnKindIn(
            compiledArgs,
            argKind,
            queryMetadata,
            origin,
            kind => aggNested(ExprKind.Agg(flatKinds(kind))),
            kind => hasAgg(kind),
            "Aggregate function calls cannot be nested."
        )

    private def compileAggregateExpr(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val origin = originOf(term)
        validateExpressionType(normalizeValueType(term.tpe.widen), operation, Some(origin))
        val stripped = dereference(term)
        val call = decomposeCall(stripped)
            .getOrElse(queryError(s"expects an aggregate function expression for `$operation`"))
        if isAggregateFilterCall(call) then
            compileAggregateFilterExpr(call, queryMetadata, origin)
        else
            functionAnnotation(call.symbol) match
                case Some(annotation) if annotation.kind == FunctionKind.Aggregate =>
                    compileAggregateFunctionExpr(call, annotation, queryMetadata, origin)
                case _ =>
                    queryError(s"expects an aggregate function expression for `$operation`")

    private def compileAggregateFilterExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val receiver = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError(s"expects an aggregate expression receiver for `filter` in `$operation`"))
        val condition = call.argLists.lift(2).flatMap(_.headOption)
            .getOrElse(queryError(s"expects a condition argument for `filter` in `$operation`"))
        if !isAggregateTarget(receiver) then
            semanticError(
                operation,
                "`filter` specified, but this expression is not an aggregate function.",
                originOf(receiver)
            )
        val aggregate = compileAggregateExpr(receiver, queryMetadata)
        val conditionCompiled = compileExpr(condition, queryMetadata)
        failOnKind(
            conditionCompiled,
            queryMetadata,
            kind => hasAgg(kind),
            "Aggregate functions are not allowed in `filter`."
        )
        failOnKind(
            conditionCompiled,
            queryMetadata,
            kind => hasWindow(kind),
            "Window functions are not allowed in `filter`."
        )
        failOnKind(
            conditionCompiled,
            queryMetadata,
            kind => hasUngroupedColumn(kind),
            "Ungrouped column references are not allowed in `filter`."
        )
        val receiverInner = aggregate.kind match
            case ExprKind.Agg(inner) =>
                inner
            case other =>
                flatKinds(other)
        val resultInner = flatKinds(combineKind(receiverInner :+ conditionCompiled.kind))
        val expr: Expr[SqlExpr] = '{
            val base = ${aggregate.expr}
            val cond = ${conditionCompiled.expr}
            base match
                case func: SqlExpr.CountAsteriskFunc =>
                    func.copy(filter = QueryCompiler.andCondition(func.filter, cond))
                case func: SqlExpr.GeneralFunc =>
                    func.copy(filter = QueryCompiler.andCondition(func.filter, cond))
                case func: SqlExpr.ListAggFunc =>
                    func.copy(filter = QueryCompiler.andCondition(func.filter, cond))
                case func: SqlExpr.JsonObjectAggFunc =>
                    func.copy(filter = QueryCompiler.andCondition(func.filter, cond))
                case func: SqlExpr.JsonArrayAggFunc =>
                    func.copy(filter = QueryCompiler.andCondition(func.filter, cond))
                case other =>
                    other
        }
        CompiledExpr(
            expr,
            ExprKind.Agg(resultInner),
            origin,
            List(aggregate, conditionCompiled)
        )

    private def compileAggregateFunctionExpr(
        call: Call,
        annotation: FunctionAnnotation,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        if annotation.name == "JSON_OBJECTAGG" then
            compileJsonObjectAggregate(call, queryMetadata, origin)
        else if annotation.name == "JSON_ARRAYAGG" then
            compileJsonArrayAggregate(call, queryMetadata, origin)
        else if annotation.name == "COUNT" && explicitCallArgumentsWithNames(call).isEmpty then
            val func: Expr[SqlExpr.CountAsteriskFunc] =
                '{ SqlExpr.CountAsteriskFunc(None, None) }
            val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
            CompiledExpr(expr, ExprKind.Agg(Nil), origin)
        else
            val argumentMetadata = queryMetadata.copy(insideAggregate = true)
            val arguments = compileFunctionArguments(call, argumentMetadata)
            validatePercentileArgument(annotation, arguments, queryMetadata)
            val argKind = argumentKind(arguments)
            val compiledArgs = argumentExpressions(arguments)
            validateAggregateArguments(compiledArgs, argKind, queryMetadata, origin)
            val quantifier = functionQuantifier(call)
            val expr: Expr[SqlExpr] = annotation.name match
                case "LISTAGG" =>
                    arguments.args match
                        case List(argument, separator) =>
                            val quantifierExpr = quantifierToExpr(quantifier)
                            val ordering = arguments.withinGroup ++ arguments.sortBy
                            val withinGroupExpr = listOf(ordering.map(_.item))
                            val func: Expr[SqlExpr.ListAggFunc] = '{
                                SqlExpr.ListAggFunc(
                                    $quantifierExpr,
                                    ${argument.expr},
                                    ${separator.expr},
                                    None,
                                    $withinGroupExpr,
                                    None
                                )
                            }
                            '{ $func: SqlExpr }
                        case _ =>
                            queryError(s"expects two value arguments for `${call.name}` in `$operation`")
                case _ =>
                    val func = compileGeneralFuncExpr(annotation.name, quantifier, arguments)
                    '{ $func: SqlExpr }
            CompiledExpr(expr, ExprKind.Agg(flatKinds(argKind)), origin, compiledArgs)

    private def validatePercentileArgument(
        annotation: FunctionAnnotation,
        arguments: FunctionArguments,
        queryMetadata: ExpressionMetadata
    ): Unit =
        if annotation.name == "PERCENTILE_CONT" || annotation.name == "PERCENTILE_DISC" then
            arguments.args.headOption.foreach: argument =>
                constantNumericValue(argument.origin.rawTerm).foreach: value =>
                    if value.compareTo(BigDecimal(0)) < 0 ||
                        value.compareTo(BigDecimal(1)) > 0
                    then
                        semanticError(
                            queryMetadata.operation,
                            "Percentile value must be between 0 and 1.",
                            argument.origin
                        )

    private def validateCanInWindow(
        compiled: List[CompiledExpr],
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): Unit =
        val kind = combineKind(compiled.map(_.kind))
        failOnKindIn(
            compiled,
            kind,
            queryMetadata,
            origin,
            kind => hasWindow(kind),
            kind => hasWindow(kind),
            "Window function calls cannot be nested."
        )
        failOnKindIn(
            compiled,
            kind,
            queryMetadata,
            origin,
            kind => hasUngroupedColumn(kind),
            kind => hasUngroupedColumn(kind),
            "Window function calls cannot contain ungrouped column references."
        )

    private def compileAnnotatedFunctionExpr(
        call: Call,
        annotation: FunctionAnnotation,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        if annotation.kind == FunctionKind.Scalar && !annotation.withBracket then
            if explicitCallArgumentsWithNames(call).nonEmpty then
                queryError(s"function `${call.name}` does not accept arguments in `$operation`")
            val func: Expr[SqlExpr.IdentFunc] =
                '{ SqlExpr.IdentFunc(${Expr(annotation.name)}) }
            val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
            CompiledExpr(expr, combineKind(Nil), origin)
        else
            val arguments = compileFunctionArguments(call, queryMetadata)
            val quantifier = functionQuantifier(call)
            annotation.kind match
                case FunctionKind.Scalar =>
                    val expr: Expr[SqlExpr] = annotation.name match
                        case "SUBSTRING" =>
                            compileSubstringFuncExpr(call, arguments.args, operation)
                        case "OVERLAY" =>
                            compileOverlayFuncExpr(call, arguments.args, operation)
                        case "POSITION" =>
                            compilePositionFuncExpr(call, arguments.args, operation)
                        case _ =>
                            val func = compileGeneralFuncExpr(annotation.name, quantifier, arguments)
                            '{ $func: SqlExpr }
                    CompiledExpr(
                        expr,
                        argumentKind(arguments),
                        origin,
                        argumentExpressions(arguments)
                    )
                case FunctionKind.Window =>
                    val compiledArgs = argumentExpressions(arguments)
                    validateCanInWindow(compiledArgs, queryMetadata, origin)
                    val expr = compileWindowFuncExpr(call, annotation, arguments, quantifier)
                    CompiledExpr(
                        expr,
                        ExprKind.Window(flatKinds(argumentKind(arguments))),
                        origin,
                        compiledArgs
                    )
                case FunctionKind.RowPattern(defineAllowed) =>
                    queryMetadata.recognizePhase match
                        case None =>
                            semanticError(
                                operation,
                                s"Function `${call.name}` can only be used in matchRecognize define or measures.",
                                origin
                            )
                        case Some(RecognizePhase.Define) if !defineAllowed =>
                            semanticError(
                                operation,
                                s"Function `${call.name}` can only be used in matchRecognize measures.",
                                origin
                            )
                        case _ =>
                            ()
                    val compiledArgs = argumentExpressions(arguments)
                    val argKind = argumentKind(arguments)
                    failOnKindIn(
                        compiledArgs,
                        argKind,
                        queryMetadata,
                        origin,
                        kind => hasWindow(kind),
                        kind => hasWindow(kind),
                        "Row pattern functions cannot contain window function calls."
                    )
                    failOnKindIn(
                        compiledArgs,
                        argKind,
                        queryMetadata,
                        origin,
                        kind => aggNested(ExprKind.Agg(flatKinds(kind))),
                        kind => hasAgg(kind),
                        "Aggregate function calls cannot be nested."
                    )
                    val func = compileGeneralFuncExpr(annotation.name, None, arguments)
                    val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
                    CompiledExpr(
                        expr,
                        ExprKind.Agg(flatKinds(argKind)),
                        origin,
                        compiledArgs
                    )
                case FunctionKind.Aggregate =>
                    validateAggregateArguments(
                        argumentExpressions(arguments),
                        argumentKind(arguments),
                        queryMetadata,
                        origin
                    )
                    val func = compileGeneralFuncExpr(annotation.name, quantifier, arguments)
                    val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
                    CompiledExpr(
                        expr,
                        ExprKind.Agg(flatKinds(argumentKind(arguments))),
                        origin,
                        argumentExpressions(arguments)
                    )

    private def windowNullsMode(call: Call): Expr[Option[SqlWindowNullsMode]] =
        if call.name.endsWith("IgnoreNulls") then
            '{ Some(SqlWindowNullsMode.Ignore) }
        else
            '{ None }

    private def compileWindowFuncExpr(
        call: Call,
        annotation: FunctionAnnotation,
        arguments: FunctionArguments,
        quantifier: Option[SqlQuantifier]
    ): Expr[SqlExpr] =
        annotation.name match
            case "FIRST_VALUE" | "LAST_VALUE" | "LAG" | "LEAD" =>
                val nullsModeExpr = windowNullsMode(call)
                val argsExpr = listOf(arguments.args.map(_.expr))
                val func: Expr[SqlExpr.NullsTreatmentFunc] = '{
                    SqlExpr.NullsTreatmentFunc(
                        ${Expr(annotation.name)},
                        $argsExpr,
                        $nullsModeExpr
                    )
                }
                '{ $func: SqlExpr }
            case "NTH_VALUE" =>
                arguments.args match
                    case List(expr, row) =>
                        val fromModeExpr: Expr[Option[SqlNthValueFromMode]] =
                            if call.name.contains("FromLast") then
                                '{ Some(SqlNthValueFromMode.Last) }
                            else
                                '{ None }
                        val nullsModeExpr = windowNullsMode(call)
                        val func: Expr[SqlExpr.NthValueFunc] = '{
                            SqlExpr.NthValueFunc(
                                ${expr.expr},
                                ${row.expr},
                                $fromModeExpr,
                                $nullsModeExpr
                            )
                        }
                        '{ $func: SqlExpr }
                    case _ =>
                        queryError(s"expects two arguments for `${call.name}`")
            case _ =>
                val func = compileGeneralFuncExpr(annotation.name, quantifier, arguments)
                '{ $func: SqlExpr }

    private def compileSubstringFuncExpr(
        call: Call,
        args: List[CompiledExpr],
        operation: String
    ): Expr[SqlExpr] =
        val func: Expr[SqlExpr.SubstringFunc] =
            args match
                case List(expr, from) =>
                    '{ SqlExpr.SubstringFunc(${expr.expr}, ${from.expr}, None) }
                case List(expr, from, forExpr) =>
                    '{ SqlExpr.SubstringFunc(${expr.expr}, ${from.expr}, Some(${forExpr.expr})) }
                case _ =>
                    queryError(s"expects two or three arguments for `${call.name}` in `$operation`")
        '{ $func: SqlExpr }

    private def compileOverlayFuncExpr(
        call: Call,
        args: List[CompiledExpr],
        operation: String
    ): Expr[SqlExpr] =
        val func: Expr[SqlExpr.OverlayFunc] =
            args match
                case List(expr, placing, from) =>
                    '{ SqlExpr.OverlayFunc(${expr.expr}, ${placing.expr}, ${from.expr}, None) }
                case List(expr, placing, from, forExpr) =>
                    '{ SqlExpr.OverlayFunc(${expr.expr}, ${placing.expr}, ${from.expr}, Some(${forExpr.expr})) }
                case _ =>
                    queryError(s"expects three or four arguments for `${call.name}` in `$operation`")
        '{ $func: SqlExpr }

    private def compilePositionFuncExpr(
        call: Call,
        args: List[CompiledExpr],
        operation: String
    ): Expr[SqlExpr] =
        val func: Expr[SqlExpr.PositionFunc] =
            args match
                case List(expr, inExpr) =>
                    '{ SqlExpr.PositionFunc(${expr.expr}, ${inExpr.expr}) }
                case _ =>
                    queryError(s"expects two arguments for `${call.name}` in `$operation`")
        '{ $func: SqlExpr }

    private def compileCallExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        resultType: TypeRepr,
        allowWindowFunction: Boolean,
        origin: ExprOrigin
    ): CompiledExpr =
        call.name match
            case "asExpr" =>
                val queryTerm = call.receiver
                    .getOrElse(queryError("expects a query receiver for `asExpr`"))
                compileSubqueryExpr(queryTerm, queryMetadata, origin)
            case "exists" =>
                compileExistsExpr(call, queryMetadata, origin)
            case "allOf" | "anyOf" =>
                compileBooleanAggregateExpr(call, queryMetadata, origin)
            case "asInlinedExpr" =>
                val operand = call.argLists.headOption.flatMap(_.headOption)
                    .getOrElse(queryError("expects an operand for `asInlinedExpr`"))
                compileExpr(operand, queryMetadata, forceInlined = true)
            case "as" =>
                call.receiver match
                    case Some(rawTerm) if isRawExprCall(rawTerm) =>
                        compileRawExprExpr(rawTerm, queryMetadata, origin)
                    case None =>
                        compileCastExpr(call, resultType, queryMetadata, origin)
                    case Some(_) =>
                        queryError("unsupported `as` expression")
            case "map" | "flatMap" if isOptionCall(call) =>
                compileOptionMapExpr(call, queryMetadata, allowWindowFunction)
            case "flatten" if isOptionCall(call) =>
                compileOptionFlattenExpr(call, queryMetadata, allowWindowFunction)
            case "isEmpty" | "isDefined" | "nonEmpty" =>
                val receiver = call.receiver
                    .getOrElse(queryError(s"expects a receiver for `${call.name}` in `${queryMetadata.operation}`"))
                val receiverType = receiver.tpe.widen.dealias
                if receiverType <:< TypeRepr.of[Option[Any]] then
                    val compiled = compileExpr(receiver, queryMetadata)
                    val withNot = call.name != "isEmpty"
                    val expr: Expr[SqlExpr] = '{
                        SqlExpr.Binary(
                            ${compiled.expr},
                            SqlBinaryOperator.Is(${Expr(withNot)}),
                            SqlExpr.NullLiteral
                        )
                    }
                    CompiledExpr(
                        expr,
                        combineKind(List(compiled.kind, ExprKind.Value)),
                        origin,
                        List(compiled)
                    )
                else
                    queryError(s"`${call.name}` cannot be used as a SQL expression for `${queryMetadata.operation}`")
            case "getOrElse" =>
                compileOptionGetOrElseExpr(call, queryMetadata, origin)
            case "nullIf" =>
                compileNullIfExpr(call, queryMetadata, origin)
            case "over" =>
                compileWindowOverExpr(call, queryMetadata, origin)
            case "grouping" =>
                compileGroupingExpr(call, queryMetadata, origin)
            case "year" | "month" | "day" | "hour" | "minute" | "second" =>
                compileTimePartExpr(call, resultType, queryMetadata, origin)
            case "jsonSerialize" =>
                compileJsonSerializeExpr(call, queryMetadata, origin)
            case "json" =>
                compileJsonParseExpr(call, queryMetadata, origin)
            case "jsonValue" if isJsonValueDirectCall(call) =>
                compileJsonValueExpr(call, None, TypeRepr.of[String], queryMetadata, origin)
            case "apply" if jsonValuePartType(call).nonEmpty =>
                val valueType = jsonValuePartType(call).get
                compileJsonValueExpr(call, Some(valueType), valueType, queryMetadata, origin)
            case "jsonQuery" =>
                compileJsonQueryExpr(call, queryMetadata, origin)
            case "jsonExists" =>
                compileJsonExistsExpr(call, queryMetadata, origin)
            case "jsonObject" =>
                compileJsonObjectExpr(call, queryMetadata, origin)
            case "jsonArray" =>
                compileJsonArrayExpr(call, queryMetadata, origin)
            case "isJson" =>
                compileJsonTestExpr(call, None, queryMetadata, origin)
            case "isJsonObject" =>
                compileJsonTestExpr(call, Some(SqlJsonNodeType.Object), queryMetadata, origin)
            case "isJsonArray" =>
                compileJsonTestExpr(call, Some(SqlJsonNodeType.Array), queryMetadata, origin)
            case "isJsonScalar" =>
                compileJsonTestExpr(call, Some(SqlJsonNodeType.Scalar), queryMetadata, origin)
            case _ =>
                matchPhaseAnnotation(call.symbol) match
                    case Some(phase) =>
                        compileMatchPhaseExpr(call, phase, queryMetadata, origin)
                    case None =>
                        if isAggregateFilterCall(call) then
                            compileAggregateFilterExpr(call, queryMetadata, origin)
                        else
                            functionAnnotation(call.symbol) match
                                case Some(annotation) if annotation.kind == FunctionKind.Aggregate =>
                                    compileAggregateFunctionExpr(call, annotation, queryMetadata, origin)
                                case Some(annotation) if annotation.kind == FunctionKind.Window && !allowWindowFunction =>
                                    semanticError(
                                        queryMetadata.operation,
                                        "Window function requires an `over` call.",
                                        origin
                                    )
                                case Some(annotation) =>
                                    compileAnnotatedFunctionExpr(call, annotation, queryMetadata, origin)
                                case None =>
                                    compileOperatorCallExpr(call, queryMetadata, origin)

    private val jsonBehaviorHelperNames: Set[String] = Set(
        "unsetOnEmpty",
        "errorOnEmpty",
        "nullOnEmpty",
        "emptyObjectOnEmpty",
        "emptyArrayOnEmpty",
        "defaultOnEmpty",
        "unsetOnError",
        "errorOnError",
        "nullOnError",
        "emptyObjectOnError",
        "emptyArrayOnError",
        "emptyOnError",
        "trueOnError",
        "falseOnError",
        "unknownOnError",
        "defaultOnError",
        "nullOnNull",
        "absentOnNull"
    )

    protected final case class JsonCompiledPassing(
        item: Expr[SqlJsonPassingItem],
        compiled: CompiledExpr
    )

    private def jsonBehaviorRawName(term: Term): Option[String] =
        val stripped = unwrapNamedArg(term)
        val callName = decomposeCall(stripped).flatMap: call =>
            if isDslCall(call) || jsonBehaviorHelperNames.contains(call.name) then
                Some(call.name)
            else None
        val symbolName =
            try
                Option(stripped.symbol.name).filter(_.nonEmpty)
            catch
                case _: Throwable =>
                    None
        callName.orElse(symbolName).map: name =>
            if name == "Unset" then
                val normalized = stripped.tpe.widen.dealias
                if normalized <:< TypeRepr.of[sqala.static.dsl.JsonOnError] then "unsetOnError"
                else "unsetOnEmpty"
            else name

    protected def requireStringExpression(
        term: Term,
        metadata: ExpressionMetadata,
        subject: String
    ): Unit =
        val tpe = normalizeValueType(term.tpe.widen)
        if !(tpe <:< TypeRepr.of[String]) then
            semanticError(
                metadata.operation,
                s"$subject must be a string expression.",
                originOf(term)
            )

    private def compileJsonPathExpr(
        term: Term,
        metadata: ExpressionMetadata,
        subject: String
    ): Expr[SqlExpr] =
        requireStringExpression(term, metadata, subject)
        val compiled = compileExpr(term, metadata, forceInlined = true)
        if flatKinds(compiled.kind).exists(_ != ExprKind.Value) then
            semanticError(
                metadata.operation,
                s"$subject must be a constant string expression.",
                originOf(term)
            )
        compiled.expr

    protected def compileJsonPassingPairs(
        term: Term,
        metadata: ExpressionMetadata,
        validate: Boolean
    ): List[JsonCompiledPassing] =
        def compilePair(pairTerm: Term): JsonCompiledPassing =
            val stripped = unwrapNamedArg(pairTerm)
            val elements = directTupleTerms(stripped, 2)
                .getOrElse:
                    semanticError(
                        metadata.operation,
                        "`passing` expects an expression and an alias pair.",
                        originOf(stripped)
                    )
            elements match
                case List(valueTerm, aliasTerm) =>
                    val compiled = compileExpr(valueTerm, metadata)
                    if validate then
                        validateSimpleClause(compiled, metadata)
                    val alias = literalString(aliasTerm).getOrElse:
                        semanticError(
                            metadata.operation,
                            "`passing` alias must be a string literal.",
                            originOf(aliasTerm)
                        )
                    val item: Expr[SqlJsonPassingItem] =
                        '{ SqlJsonPassingItem(${ compiled.expr }, ${ Expr(alias) }) }
                    JsonCompiledPassing(item, compiled)
                case _ =>
                    semanticError(
                        metadata.operation,
                        "`passing` expects an expression and an alias pair.",
                        originOf(stripped)
                    )

        val stripped = unwrapNamedArg(term)
        val pairElements = directTupleTerms(stripped, 2)
        val isSinglePair = pairElements.exists: elements =>
            val secondType = normalizeValueType(elements(1).tpe.widen)
            secondType <:< TypeRepr.of[String]
        if isSinglePair then List(compilePair(stripped))
        else
            val tpe = normalizeValueType(stripped.tpe.widen)
            tupleTypeElements(tpe) match
                case Some(elementTypes) if elementTypes.nonEmpty =>
                    val elements = directTupleTerms(stripped, elementTypes.length)
                        .getOrElse:
                            semanticError(
                                metadata.operation,
                                "`passing` expects direct tuple pairs.",
                                originOf(stripped)
                            )
                    elements.map(compilePair)
                case _ =>
                    semanticError(
                        metadata.operation,
                        "`passing` expects an expression and an alias pair.",
                        originOf(stripped)
                    )

    private def compileJsonPassing(
        term: Option[Term],
        metadata: ExpressionMetadata
    ): List[JsonCompiledPassing] =
        term match
            case None =>
                Nil
            case Some(value) if avoidDefaultArgument(value) =>
                Nil
            case Some(value) if isEmptyTupleTerm(value) =>
                Nil
            case Some(value) =>
                compileJsonPassingPairs(value, metadata, validate = false)

    private def compileJsonNullConstructor(
        term: Option[Term],
        metadata: ExpressionMetadata
    ): Expr[Option[SqlJsonNullConstructor]] =
        jsonOptionalBehavior(
            term,
            ignore = value =>
                avoidDefaultArgument(value) || isNoneExpression(unwrapNamedArg(value)),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, _) => jsonNullConstructorBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "The `onNull` clause accepts `nullOnNull` or `absentOnNull`.",
                    originOf(value)
                )
        )

    private def compileJsonWrapper(
        term: Option[Term],
        metadata: ExpressionMetadata
    ): Expr[Option[SqlJsonQueryWrapperBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value =>
                avoidDefaultArgument(value) || isNoneExpression(unwrapNamedArg(value)),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, _) => jsonWrapperBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "Unsupported `wrapper` option for `jsonQuery`.",
                    originOf(value)
                )
        )

    private def compileJsonQuotes(
        term: Option[Term],
        metadata: ExpressionMetadata
    ): Expr[Option[SqlJsonQueryQuotesBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value =>
                avoidDefaultArgument(value) || isNoneExpression(unwrapNamedArg(value)),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, _) => jsonQuotesBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "Unsupported `quotes` option for `jsonQuery`.",
                    originOf(value)
                )
        )

    protected def compileJsonDefaultArgument(
        argument: Term,
        expectedType: Option[TypeRepr],
        helper: String,
        resultName: String,
        metadata: ExpressionMetadata,
        isValueOnly: ExprKind => Boolean
    ): CompiledExpr =
        expectedType.foreach: expected =>
            val actual = normalizeValueType(argument.tpe.widen)
            if !(actual =:= expected) then
                semanticError(
                    metadata.operation,
                    s"The `$helper` value must have the same type as the `$resultName` result.",
                    originOf(argument)
                )
        val compiled = compileExpr(argument, metadata, forceInlined = true)
        if !isValueOnly(compiled.kind) then
            semanticError(
                metadata.operation,
                "`defaultOnEmpty` and `defaultOnError` accept only value expressions.",
                originOf(argument)
            )
        compiled

    private def compileJsonDefaultValue(
        term: Term,
        expectedType: Option[TypeRepr],
        functionName: String,
        metadata: ExpressionMetadata
    ): (Expr[SqlExpr], CompiledExpr) =
        val helper = jsonBehaviorRawName(term).getOrElse("defaultOnEmpty")
        val argument = defaultArgument(term, helper)
        val compiled = compileJsonDefaultArgument(
            argument,
            expectedType,
            helper,
            functionName,
            metadata,
            kind => flatKinds(kind).forall(_ == ExprKind.Value)
        )
        (compiled.expr, compiled)

    private def compileJsonValueOnEmpty(
        term: Option[Term],
        expectedType: TypeRepr,
        metadata: ExpressionMetadata
    ): (Expr[Option[SqlJsonValueEmptyBehavior]], List[CompiledExpr]) =
        jsonOptionalBehaviorWithChildren(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, value) =>
                if name == "defaultOnEmpty" then
                    val (defaultValue, compiled) =
                        compileJsonDefaultValue(value, Some(expectedType), "jsonValue", metadata)
                    Some((
                        '{ Some(SqlJsonValueEmptyBehavior.Default($defaultValue)) },
                        List(compiled)
                    ))
                else
                    jsonValueEmptyBehavior(name).map(expr => (expr, Nil)),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "The `jsonValue` `onEmpty` clause accepts `errorOnEmpty`, `nullOnEmpty`, or `defaultOnEmpty`.",
                    originOf(value)
                )
        )

    private def compileJsonValueOnError(
        term: Option[Term],
        expectedType: TypeRepr,
        metadata: ExpressionMetadata
    ): (Expr[Option[SqlJsonValueErrorBehavior]], List[CompiledExpr]) =
        jsonOptionalBehaviorWithChildren(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, value) =>
                if name == "defaultOnError" then
                    val (defaultValue, compiled) =
                        compileJsonDefaultValue(value, Some(expectedType), "jsonValue", metadata)
                    Some((
                        '{ Some(SqlJsonValueErrorBehavior.Default($defaultValue)) },
                        List(compiled)
                    ))
                else
                    jsonValueErrorBehavior(name).map(expr => (expr, Nil)),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "The `jsonValue` `onError` clause accepts `errorOnError`, `nullOnError`, or `defaultOnError`.",
                    originOf(value)
                )
        )

    private def compileJsonQueryOnEmpty(
        term: Option[Term],
        metadata: ExpressionMetadata
    ): (Expr[Option[SqlJsonQueryEmptyBehavior]], List[CompiledExpr]) =
        jsonOptionalBehaviorWithChildren(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, value) =>
                if name == "defaultOnEmpty" then
                    val (defaultValue, compiled) =
                        compileJsonDefaultValue(value, None, "jsonQuery", metadata)
                    Some((
                        '{ Some(SqlJsonQueryEmptyBehavior.Default($defaultValue)) },
                        List(compiled)
                    ))
                else
                    jsonQueryEmptyBehavior(name).map(expr => (expr, Nil)),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "The `jsonQuery` `onEmpty` clause accepts `errorOnEmpty`, `nullOnEmpty`, `emptyObjectOnEmpty`, `emptyArrayOnEmpty`, or `defaultOnEmpty`.",
                    originOf(value)
                )
        )

    private def compileJsonQueryOnError(
        term: Option[Term],
        metadata: ExpressionMetadata
    ): (Expr[Option[SqlJsonQueryErrorBehavior]], List[CompiledExpr]) =
        jsonOptionalBehaviorWithChildren(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, value) =>
                if name == "defaultOnError" then
                    val (defaultValue, compiled) =
                        compileJsonDefaultValue(value, None, "jsonQuery", metadata)
                    Some((
                        '{ Some(SqlJsonQueryErrorBehavior.Default($defaultValue)) },
                        List(compiled)
                    ))
                else
                    jsonQueryErrorBehavior(name).map(expr => (expr, Nil)),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "The `jsonQuery` `onError` clause accepts `errorOnError`, `nullOnError`, `emptyObjectOnError`, `emptyArrayOnError`, or `defaultOnError`.",
                    originOf(value)
                )
        )

    private def compileJsonExistsOnError(
        term: Option[Term],
        metadata: ExpressionMetadata
    ): Expr[Option[SqlJsonExistsErrorBehavior]] =
        jsonOptionalBehavior(
            term,
            ignore = value => avoidDefaultArgument(value),
            nameOf = value => jsonBehaviorRawName(value).getOrElse(""),
            parse = (name, _) => jsonExistsErrorBehavior(name),
            onInvalid = (value, _) =>
                semanticError(
                    metadata.operation,
                    "The `jsonExists` `onError` clause accepts `errorOnError`, `trueOnError`, `falseOnError`, or `unknownOnError`.",
                    originOf(value)
                )
        )

    private def jsonValuePartType(call: Call): Option[TypeRepr] =
        if call.name != "apply" then None
        else
            val partSymbol = Symbol.requiredClass("sqala.static.dsl.JsonValuePart")
            call.receiver.flatMap: receiver =>
                receiver.tpe.widen.dealias.baseType(partSymbol) match
                    case AppliedType(_, List(valueType)) =>
                        Some(valueType)
                    case _ =>
                        None

    private def isJsonValueDirectCall(call: Call): Boolean =
        val args = callArguments(call)
        args.contains("x") && args.contains("path")

    private def compileJsonObjectAggregate(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val pairTerm = args.getOrElse("pair", queryError("`jsonObjectAgg` requires a key/value pair"))
        val pairTerms = directTupleTerms(unwrapNamedArg(pairTerm), 2)
            .getOrElse:
                semanticError(
                    queryMetadata.operation,
                    "`jsonObjectAgg` requires a key/value pair.",
                    originOf(pairTerm)
                )
        val argumentMetadata = queryMetadata.copy(insideAggregate = true)
        val (keyTerm, valueTerm) = pairTerms match
            case List(key, value) =>
                (key, value)
            case _ =>
                semanticError(
                    queryMetadata.operation,
                    "`jsonObjectAgg` requires a key/value pair.",
                    originOf(pairTerm)
                )
        val keyCompiled = compileExpr(keyTerm, argumentMetadata)
        val valueCompiled = compileExpr(valueTerm, argumentMetadata)
        val argKind = combineKind(List(keyCompiled.kind, valueCompiled.kind))
        val compiledArgs = List(keyCompiled, valueCompiled)
        validateJsonAggregateCall(compiledArgs, argKind, queryMetadata, origin)
        val onNullExpr = compileJsonNullConstructor(args.get("onNull"), queryMetadata)
        val item: Expr[SqlJsonObjectItem] =
            '{ SqlJsonObjectItem(${ keyCompiled.expr }, ${ valueCompiled.expr }) }
        val func: Expr[SqlExpr.JsonObjectAggFunc] = '{
            SqlExpr.JsonObjectAggFunc($item, $onNullExpr, None, None, None)
        }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        CompiledExpr(expr, ExprKind.Agg(flatKinds(argKind)), origin, compiledArgs)

    private def compileJsonArrayAggregate(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val xTerm = args.getOrElse("x", queryError("`jsonArrayAgg` requires an expression"))
        val sortTerm = args.getOrElse("sortBy", queryError("`jsonArrayAgg` requires a sort specification"))
        val argumentMetadata = queryMetadata.copy(insideAggregate = true)
        val xCompiled = compileExpr(xTerm, argumentMetadata)
        val sortCompiled = compileOrderingExprs(sortTerm, argumentMetadata)
        val sortExpressions = sortCompiled.map(_.expr)
        val argKind = combineKind(xCompiled.kind :: sortExpressions.map(_.kind))
        val compiledArgs = xCompiled :: sortExpressions
        validateJsonAggregateCall(compiledArgs, argKind, queryMetadata, origin)
        val onNullExpr = compileJsonNullConstructor(args.get("onNull"), queryMetadata)
        val orderByExpr = listOf(sortCompiled.map(_.item))
        val item: Expr[SqlJsonArrayItem] =
            '{ SqlJsonArrayItem(${ xCompiled.expr }, None) }
        val func: Expr[SqlExpr.JsonArrayAggFunc] = '{
            SqlExpr.JsonArrayAggFunc($item, $orderByExpr, $onNullExpr, None, None)
        }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        CompiledExpr(expr, ExprKind.Agg(flatKinds(argKind)), origin, compiledArgs)

    private def compileJsonSerializeExpr(
        call: Call,
        metadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val xTerm = args.getOrElse("x", queryError("`jsonSerialize` requires an expression"))
        val compiled = compileExpr(xTerm, metadata)
        val func: Expr[SqlExpr.JsonSerializeFunc] =
            '{ SqlExpr.JsonSerializeFunc(${ compiled.expr }, None) }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        CompiledExpr(expr, combineKind(List(compiled.kind)), origin, List(compiled))

    private def compileJsonParseExpr(
        call: Call,
        metadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val xTerm = args.getOrElse("x", queryError("`json` requires an expression"))
        val compiled = compileExpr(xTerm, metadata)
        val func: Expr[SqlExpr.JsonParseFunc] =
            '{ SqlExpr.JsonParseFunc(${ compiled.expr }, None, None) }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        CompiledExpr(expr, combineKind(List(compiled.kind)), origin, List(compiled))

    private def compileJsonValueExpr(
        call: Call,
        explicitType: Option[TypeRepr],
        expectedType: TypeRepr,
        metadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val xTerm = args.getOrElse("x", queryError("`jsonValue` requires a JSON expression"))
        val pathTerm = args.getOrElse("path", queryError("`jsonValue` requires a path"))
        val xCompiled = compileExpr(xTerm, metadata)
        val pathExpr = compileJsonPathExpr(pathTerm, metadata, "`jsonValue` path")
        val passing = compileJsonPassing(args.get("passing"), metadata)
        val (onEmptyExpr, onEmptyChildren) =
            compileJsonValueOnEmpty(args.get("onEmpty"), expectedType, metadata)
        val (onErrorExpr, onErrorChildren) =
            compileJsonValueOnError(args.get("onError"), expectedType, metadata)
        val outputExpr: Expr[Option[SqlJsonOutput]] =
            explicitType match
                case Some(valueType) =>
                    valueType.asType match
                        case '[value] =>
                            val instance = Expr.summon[AsSqlExpr[value]].getOrElse(
                                queryError(
                                    s"`jsonValue` type ${Type.show[value]} cannot be converted to a SQL value"
                                )
                            )
                            val sqlTypeExpr: Expr[SqlType] = '{ $instance.sqlType }
                            '{ Some(SqlJsonOutput($sqlTypeExpr, None)) }
                case None =>
                    '{ None }
        val passingList = listOf(passing.map(_.item))
        val func: Expr[SqlExpr.JsonValueFunc] = '{
            SqlExpr.JsonValueFunc(
                ${ xCompiled.expr },
                $pathExpr,
                $passingList,
                $outputExpr,
                $onEmptyExpr,
                $onErrorExpr
            )
        }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        val compiled = xCompiled :: (passing.map(_.compiled) ++ onEmptyChildren ++ onErrorChildren)
        CompiledExpr(expr, combineKind(compiled.map(_.kind)), origin, compiled)

    private def compileJsonQueryExpr(
        call: Call,
        metadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val xTerm = args.getOrElse("x", queryError("`jsonQuery` requires a JSON expression"))
        val pathTerm = args.getOrElse("path", queryError("`jsonQuery` requires a path"))
        val xCompiled = compileExpr(xTerm, metadata)
        val pathExpr = compileJsonPathExpr(pathTerm, metadata, "`jsonQuery` path")
        val passing = compileJsonPassing(args.get("passing"), metadata)
        val wrapperExpr = compileJsonWrapper(args.get("wrapper"), metadata)
        val quotesExpr = compileJsonQuotes(args.get("quotes"), metadata)
        val (onEmptyExpr, onEmptyChildren) =
            compileJsonQueryOnEmpty(args.get("onEmpty"), metadata)
        val (onErrorExpr, onErrorChildren) =
            compileJsonQueryOnError(args.get("onError"), metadata)
        val passingList = listOf(passing.map(_.item))
        val func: Expr[SqlExpr.JsonQueryFunc] = '{
            SqlExpr.JsonQueryFunc(
                ${ xCompiled.expr },
                $pathExpr,
                $passingList,
                None,
                $wrapperExpr,
                $quotesExpr,
                $onEmptyExpr,
                $onErrorExpr
            )
        }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        val compiled = xCompiled :: (passing.map(_.compiled) ++ onEmptyChildren ++ onErrorChildren)
        CompiledExpr(expr, combineKind(compiled.map(_.kind)), origin, compiled)

    private def compileJsonExistsExpr(
        call: Call,
        metadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val xTerm = args.getOrElse("x", queryError("`jsonExists` requires a JSON expression"))
        val pathTerm = args.getOrElse("path", queryError("`jsonExists` requires a path"))
        val xCompiled = compileExpr(xTerm, metadata)
        val pathExpr = compileJsonPathExpr(pathTerm, metadata, "`jsonExists` path")
        val passing = compileJsonPassing(args.get("passing"), metadata)
        val onErrorExpr = compileJsonExistsOnError(args.get("onError"), metadata)
        val passingList = listOf(passing.map(_.item))
        val func: Expr[SqlExpr.JsonExistsFunc] = '{
            SqlExpr.JsonExistsFunc(
                ${ xCompiled.expr },
                $pathExpr,
                $passingList,
                $onErrorExpr
            )
        }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        val compiled = xCompiled :: passing.map(_.compiled)
        CompiledExpr(expr, combineKind(compiled.map(_.kind)), origin, compiled)

    private def compileJsonObjectPairs(
        term: Term,
        metadata: ExpressionMetadata
    ): List[(Expr[SqlExpr], Expr[SqlExpr], CompiledExpr, CompiledExpr)] =
        val normalized = normalizeValueType(term.tpe.widen)
        val elementTypes = tupleTypeElements(normalized)
            .getOrElse(queryError("`jsonObject` requires tuple key/value pairs"))
        val elements = directTupleTerms(term, elementTypes.length)
            .getOrElse:
                semanticError(
                    metadata.operation,
                    "`jsonObject` requires direct tuple key/value pairs.",
                    originOf(term)
                )
        val pairTerms =
            if elementTypes.length == 2 && tupleTypeElements(elementTypes.head).isEmpty then
                List(elements)
            else
                elements.map: element =>
                    directTupleTerms(element, 2).getOrElse:
                        semanticError(
                            metadata.operation,
                            "`jsonObject` requires tuple key/value pairs.",
                            originOf(element)
                        )
        pairTerms.map: pair =>
            pair match
                case List(keyTerm, valueTerm) =>
                    val keyCompiled = compileExpr(keyTerm, metadata)
                    val valueCompiled = compileExpr(valueTerm, metadata)
                    (keyCompiled.expr, valueCompiled.expr, keyCompiled, valueCompiled)
                case _ =>
                    semanticError(
                        metadata.operation,
                        "`jsonObject` requires tuple key/value pairs.",
                        originOf(term)
                    )

    private def compileJsonObjectExpr(
        call: Call,
        metadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val itemsTerm = args.getOrElse("items", queryError("`jsonObject` requires key/value pairs"))
        val pairs = compileJsonObjectPairs(itemsTerm, metadata)
        val onNullExpr = compileJsonNullConstructor(args.get("onNull"), metadata)
        val itemExprs = pairs.map: (key, value, _, _) =>
            val item: Expr[SqlJsonObjectItem] = '{ SqlJsonObjectItem($key, $value) }
            item
        val itemsList = listOf(itemExprs)
        val func: Expr[SqlExpr.JsonObjectFunc] = '{
            SqlExpr.JsonObjectFunc($itemsList, $onNullExpr, None, None)
        }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        val compiled = pairs.flatMap((_, _, key, value) => List(key, value))
        CompiledExpr(expr, combineKind(compiled.map(_.kind)), origin, compiled)

    private def compileJsonArrayExpr(
        call: Call,
        metadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val args = callArguments(call)
        val itemsTerm = args.getOrElse("items", queryError("`jsonArray` requires an expression"))
        val normalized = normalizeValueType(itemsTerm.tpe.widen)
        val elementTerms = tupleTypeElements(normalized) match
            case Some(types) if types.nonEmpty =>
                directTupleTerms(itemsTerm, types.length).getOrElse:
                    semanticError(
                        metadata.operation,
                        "`jsonArray` requires direct tuple elements.",
                        originOf(itemsTerm)
                    )
            case _ =>
                List(itemsTerm)
        val compiledItems = elementTerms.map(term => compileExpr(term, metadata))
        val itemExprs = compiledItems.map: compiled =>
            val item: Expr[SqlJsonArrayItem] = '{ SqlJsonArrayItem(${ compiled.expr }, None) }
            item
        val itemsList = listOf(itemExprs)
        val onNullExpr = compileJsonNullConstructor(args.get("onNull"), metadata)
        val func: Expr[SqlExpr.JsonArrayFunc] = '{
            SqlExpr.JsonArrayFunc($itemsList, $onNullExpr, None)
        }
        val expr: Expr[SqlExpr] = '{ $func: SqlExpr }
        CompiledExpr(expr, combineKind(compiledItems.map(_.kind)), origin, compiledItems)

    private def compileJsonTestExpr(
        call: Call,
        nodeType: Option[SqlJsonNodeType],
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operand = unaryOperand(call)
        val compiled = compileExpr(operand, queryMetadata)
        val nodeExpr: Expr[Option[SqlJsonNodeType]] =
            nodeType match
                case Some(SqlJsonNodeType.Object) =>
                    '{ Some(SqlJsonNodeType.Object) }
                case Some(SqlJsonNodeType.Array) =>
                    '{ Some(SqlJsonNodeType.Array) }
                case Some(SqlJsonNodeType.Scalar) =>
                    '{ Some(SqlJsonNodeType.Scalar) }
                case Some(SqlJsonNodeType.Value) =>
                    '{ Some(SqlJsonNodeType.Value) }
                case None =>
                    '{ None }
        val expr: Expr[SqlExpr] = '{
            SqlExpr.JsonTest(${ compiled.expr }, $nodeExpr, None, false)
        }
        CompiledExpr(
            expr,
            combineKind(List(compiled.kind, ExprKind.Value)),
            origin,
            List(compiled)
        )

    private def compileMatchPhaseExpr(
        call: Call,
        phase: String,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        if !queryMetadata.recognizePhase.contains(RecognizePhase.Measures) then
            semanticError(
                operation,
                s"Match phase `${phase}` can only be used in matchRecognize measures.",
                origin
            )
        explicitCallArguments(call) match
            case List(argument) =>
                val compiled = compileExpr(argument, queryMetadata)
                val phaseExpr: Expr[SqlMatchPhase] =
                    phase match
                        case "FINAL" =>
                            '{ SqlMatchPhase.Final }
                        case "RUNNING" =>
                            '{ SqlMatchPhase.Running }
                        case other =>
                            queryError(s"unsupported match phase `$other`")
                val expr: Expr[SqlExpr] =
                    '{ SqlExpr.MatchPhase($phaseExpr, ${compiled.expr}) }
                CompiledExpr(expr, compiled.kind, origin, List(compiled))
            case _ =>
                queryError(s"expects exactly one argument for `${call.name}` in `$operation`")

    private def isOptionCall(call: Call): Boolean =
        call.receiver.exists: receiver =>
            receiver.tpe.widen.dealias <:< TypeRepr.of[Option[Any]]

    private def compileOptionMapExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        allowWindowFunction: Boolean
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val receiver = call.receiver
            .getOrElse(queryError(s"expects an Option receiver for `${call.name}` in `$operation`"))
        val (params, body) = findLambda(call)
        validateCallbackArity(1, params)
        val param = params.head
        val receiverTerm = dereference(receiver)
        val (boundEnv, canonicalReceiver) =
            resolveRow(receiverTerm, queryMetadata.env) match
                case Some(row @ RowTree.Struct(_)) =>
                    (queryMetadata.env + (param -> row), Some(canonicalizeTerm(receiverTerm)))
                case Some(row @ RowTree.TupleValue(_)) =>
                    (queryMetadata.env + (param -> row), Some(canonicalizeTerm(receiverTerm)))
                case Some(row @ RowTree.Leaf(_)) =>
                    (queryMetadata.env + (param -> row), None)
                case None =>
                    val compiledReceiver = compileExpr(
                        receiver,
                        queryMetadata,
                        allowWindowFunction = allowWindowFunction
                    )
                    val scalar = ScalarExpr(
                        expr = compiledReceiver.expr,
                        valueType = unwrapOptionType(receiver.tpe.widen.dealias),
                        kind = compiledReceiver.kind,
                        origin = Some(compiledReceiver.origin)
                    )
                    (queryMetadata.env + (param -> RowTree.Leaf(scalar)), None)
        val bodyMetadata = queryMetadata.copy(env = boundEnv)
        canonicalReceiver match
            case Some(canonical) =>
                withCallbackParamCanonical(param, canonical):
                    compileExpr(
                        body,
                        bodyMetadata,
                        allowWindowFunction = allowWindowFunction
                    )
            case None =>
                compileExpr(
                    body,
                    bodyMetadata,
                    allowWindowFunction = allowWindowFunction
                )

    private def compileOptionFlattenExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        allowWindowFunction: Boolean
    ): CompiledExpr =
        val receiver = call.receiver
            .getOrElse(queryError(s"expects an Option receiver for `flatten` in `${queryMetadata.operation}`"))
        compileExpr(receiver, queryMetadata, allowWindowFunction = allowWindowFunction)

    private def compileOptionGetOrElseExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val receiver = call.receiver
            .getOrElse(queryError(s"expects an Option receiver for `getOrElse` in `$operation`"))
        if !(receiver.tpe.widen.dealias <:< TypeRepr.of[Option[Any]]) then
            queryError(s"`getOrElse` can only be used on Option values in `$operation`")
        val defaultArgument = explicitCallArguments(call).headOption
            .getOrElse(queryError(s"expects a default value for `getOrElse` in `$operation`"))
        val receiverCompiled = compileExpr(receiver, queryMetadata)
        val defaultCompiled = compileExpr(defaultArgument, queryMetadata)
        val items = nonEmptyListOf(receiverCompiled.expr, List(defaultCompiled.expr))
        val expr: Expr[SqlExpr] = '{ SqlExpr.Coalesce($items) }
        CompiledExpr(
            expr,
            combineKind(List(receiverCompiled.kind, defaultCompiled.kind)),
            origin,
            List(receiverCompiled, defaultCompiled)
        )

    private def compileNullIfExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val arguments = explicitCallArguments(call)
        val value = arguments.headOption
            .getOrElse(queryError(s"expects a value for `nullIf` in `$operation`"))
        val test = arguments.lift(1)
            .getOrElse(queryError(s"expects a test value for `nullIf` in `$operation`"))
        val valueCompiled = compileExpr(value, queryMetadata)
        val testCompiled = compileExpr(test, queryMetadata)
        val expr: Expr[SqlExpr] = '{ SqlExpr.NullIf(${valueCompiled.expr}, ${testCompiled.expr}) }
        CompiledExpr(
            expr,
            combineKind(List(valueCompiled.kind, testCompiled.kind)),
            origin,
            List(valueCompiled, testCompiled)
        )

    private final case class WindowSpecResult(
        sql: Expr[SqlWindow],
        compiled: List[CompiledExpr],
        kind: ExprKind,
        orderingCount: Int
    )

    private def compileWindowOverExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val functionTerm = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError("expects a window function for `over`"))
        val functionCall = decomposeCall(dereference(functionTerm))
        val isWindowTarget = functionCall.flatMap(call => functionAnnotation(call.symbol))
            .exists(_.kind == FunctionKind.Window)
        val isAggregate = isAggregateTarget(functionTerm)
        if !isWindowTarget && !isAggregate then
            semanticError(
                operation,
                "`over` specified, but this expression is not a window function or an aggregate function.",
                origin
            )
        val functionCompiled = compileExpr(
            functionTerm,
            queryMetadata,
            allowWindowFunction = true
        )
        val innerKinds = functionCompiled.kind match
            case ExprKind.Agg(inner) =>
                inner
            case ExprKind.Window(inner) =>
                inner
            case other =>
                flatKinds(other)
        val specTerm = call.argLists.lift(1).flatMap(_.headOption)
        val spec = specTerm match
            case Some(spec) =>
                compileWindowSpecExpr(spec, queryMetadata)
            case None =>
                WindowSpecResult(
                    '{ SqlWindow.Inlined(None, Nil, Nil, None) },
                    Nil,
                    combineKind(Nil),
                    0
                )
        if spec.compiled.nonEmpty then
            validateCanInWindow(spec.compiled, queryMetadata, origin)
        val combinedInner = flatKinds(combineKind(innerKinds ++ flatKinds(spec.kind)))
        val expr: Expr[SqlExpr] =
            '{ SqlExpr.Window(${functionCompiled.expr}, ${spec.sql}) }
        CompiledExpr(
            expr,
            ExprKind.Window(combinedInner),
            origin,
            functionCompiled :: spec.compiled
        )

    private def boundName(term: Term): Option[String] =
        decomposeCall(dereference(term)).flatMap: call =>
            call.name match
                case "unboundedPreceding" =>
                    Some("`unboundedPreceding`")
                case "preceding" =>
                    Some("`preceding`")
                case "currentRow" =>
                    Some("`currentRow`")
                case "following" =>
                    Some("`following`")
                case "unboundedFollowing" =>
                    Some("`unboundedFollowing`")
                case _ =>
                    None

    private def boundRank(term: Term): Option[Int] =
        decomposeCall(dereference(term)).flatMap: call =>
            call.name match
                case "unboundedPreceding" =>
                    Some(1)
                case "preceding" =>
                    Some(2)
                case "currentRow" =>
                    Some(3)
                case "following" =>
                    Some(4)
                case "unboundedFollowing" =>
                    Some(5)
                case _ =>
                    None

    private def boundIsOffset(term: Term): Boolean =
        decomposeCall(dereference(term)).exists: call =>
            call.name == "preceding" || call.name == "following"

    private def validateFrameBounds(
        startBound: Term,
        endBound: Option[Term],
        queryMetadata: ExpressionMetadata
    ): Unit =
        for
            startRank <- boundRank(startBound)
            startName <- boundName(startBound)
        do
            val endRank = endBound.flatMap(boundRank).getOrElse(3)
            val endName = endBound.flatMap(boundName).getOrElse("`currentRow`")
            val startOrigin = originOf(startBound)
            val endOrigin = endBound.map(originOf).getOrElse(startOrigin)
            if startRank > endRank then
                semanticError(
                    queryMetadata.operation,
                    s"Frame starting from $startName cannot end at $endName.",
                    endOrigin
                )
            else if startRank == 5 then
                semanticError(
                    queryMetadata.operation,
                    "A frame cannot start from `unboundedFollowing`.",
                    startOrigin
                )
            else if endRank == 1 then
                semanticError(
                    queryMetadata.operation,
                    "A frame cannot end at `unboundedPreceding`.",
                    endOrigin
                )

    private def compileWindowSpecExpr(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): WindowSpecResult =
        val specOrigin = originOf(term)
        val partitions = ListBuffer.empty[Term]
        val orderings = ListBuffer.empty[CompiledOrdering]
        var frameUnit: Option[SqlWindowFrameUnit] = None
        var startBound: Option[Term] = None
        var endBound: Option[Term] = None
        var between = false
        var excludeMode: Option[SqlWindowFrameExcludeMode] = None

        def visit(current: Term): Unit =
            val call = decomposeCall(dereference(current))
                .getOrElse(queryError("received an unsupported window specification"))
            def applyExclude(mode: SqlWindowFrameExcludeMode): Unit =
                val receiver = call.receiver
                    .getOrElse(queryError(s"expects a window specification receiver for `${call.name}`"))
                visit(receiver)
                if excludeMode.nonEmpty then
                    semanticError(
                        queryMetadata.operation,
                        "`excludeCurrentRow`, `excludeTies`, or `excludeGroup` can only be specified once.",
                        originOf(current)
                    )
                excludeMode = Some(mode)
            call.name match
                case "partitionBy" =>
                    val value = call.argLists.headOption.flatMap(_.headOption)
                        .getOrElse(queryError("expects a partition expression for `partitionBy`"))
                    partitions ++= tupleElementsOrSelf(value)
                case "sortBy" =>
                    call.receiver.foreach(visit)
                    val value = call.argLists.headOption.flatMap(_.headOption)
                        .getOrElse(queryError("expects an ordering expression for `sortBy`"))
                    orderings ++= compileOrderingExprs(value, queryMetadata)
                case "rows" | "rowsBetween" | "range" | "rangeBetween" |
                     "groups" | "groupsBetween" =>
                    val receiver = call.receiver
                        .getOrElse(queryError(s"expects a window specification receiver for `${call.name}`"))
                    visit(receiver)
                    if frameUnit.nonEmpty then
                        semanticError(
                            queryMetadata.operation,
                            "`rows`, `range`, or `groups` can only be specified once.",
                            originOf(current)
                        )
                    val arguments = call.argLists.headOption.getOrElse(Nil)
                    val unit =
                        if call.name.startsWith("rows") then SqlWindowFrameUnit.Rows
                        else if call.name.startsWith("range") then SqlWindowFrameUnit.Range
                        else SqlWindowFrameUnit.Groups
                    frameUnit = Some(unit)
                    between = call.name.endsWith("Between")
                    startBound = arguments.headOption
                    endBound = arguments.lift(1)
                    if startBound.isEmpty || (between && endBound.isEmpty) then
                        queryError(s"invalid frame arguments for `${call.name}`")
                case "excludeCurrentRow" =>
                    applyExclude(SqlWindowFrameExcludeMode.CurrentRow)
                case "excludeTies" =>
                    applyExclude(SqlWindowFrameExcludeMode.Ties)
                case "excludeGroup" =>
                    applyExclude(SqlWindowFrameExcludeMode.Group)
                case other =>
                    queryError(s"received an unsupported window modifier `$other`")

        visit(term)

        val partitionCompiled = partitions.toList.map(compileExpr(_, queryMetadata))
        val orderingCompiled = orderings.toList
        val startBoundTerm = startBound
        val endBoundTerm = endBound
        startBoundTerm.foreach: start =>
            validateFrameBounds(start, if between then endBoundTerm else None, queryMetadata)
        if frameUnit.nonEmpty then
            val unit = frameUnit.get
            val hasOffset = startBoundTerm.exists(boundIsOffset) ||
                endBoundTerm.exists(boundIsOffset)
            if unit == SqlWindowFrameUnit.Range && hasOffset && orderingCompiled.length != 1 then
                semanticError(
                    queryMetadata.operation,
                    "`range`/`rangeBetween` with offset bounds require exactly one `sortBy` column.",
                    specOrigin
                )
            if unit == SqlWindowFrameUnit.Groups && orderingCompiled.isEmpty then
                semanticError(
                    queryMetadata.operation,
                    "`groups`/`groupsBetween` require at least one `sortBy` column.",
                    specOrigin
                )

        val partitionExprs = partitionCompiled.map(_.expr)
        val partitionList = listOf(partitionExprs)
        val orderingList = listOf(orderingCompiled.map(_.item))
        val excludeExpr: Expr[Option[SqlWindowFrameExcludeMode]] =
            excludeMode match
                case Some(SqlWindowFrameExcludeMode.CurrentRow) =>
                    '{ Some(SqlWindowFrameExcludeMode.CurrentRow) }
                case Some(SqlWindowFrameExcludeMode.Ties) =>
                    '{ Some(SqlWindowFrameExcludeMode.Ties) }
                case Some(SqlWindowFrameExcludeMode.Group) =>
                    '{ Some(SqlWindowFrameExcludeMode.Group) }
                case Some(_) =>
                    '{ Some(SqlWindowFrameExcludeMode.NoOthers) }
                case None =>
                    '{ None }
        val frameExpr: Expr[Option[SqlWindowFrame]] =
            frameUnit match
                case Some(unit) =>
                    val unitExpr: Expr[SqlWindowFrameUnit] = unit match
                        case SqlWindowFrameUnit.Rows =>
                            '{ SqlWindowFrameUnit.Rows }
                        case SqlWindowFrameUnit.Range =>
                            '{ SqlWindowFrameUnit.Range }
                        case SqlWindowFrameUnit.Groups =>
                            '{ SqlWindowFrameUnit.Groups }
                    val (startExpr, _) =
                        compileWindowFrameBound(startBound.get, queryMetadata)
                    if between then
                        val (endExpr, _) =
                            compileWindowFrameBound(endBound.get, queryMetadata)
                        '{ Some(SqlWindowFrame.Between(Nil, $unitExpr, $startExpr, $endExpr, $excludeExpr, None)) }
                    else
                        '{ Some(SqlWindowFrame.Start(Nil, $unitExpr, $startExpr, $excludeExpr, None)) }
                case None =>
                    if excludeMode.nonEmpty then
                        semanticError(
                            queryMetadata.operation,
                            "`excludeCurrentRow`, `excludeTies`, and `excludeGroup` require `rows`, `range`, or `groups`.",
                            specOrigin
                        )
                    '{ None }
        val sql: Expr[SqlWindow] =
            '{ SqlWindow.Inlined(None, $partitionList, $orderingList, $frameExpr) }
        val kind = combineKind(
            partitionCompiled.map(_.kind) ++
                orderingCompiled.map(_.expr.kind)
        )
        WindowSpecResult(
            sql,
            partitionCompiled ++ orderingCompiled.map(_.expr),
            kind,
            orderingCompiled.length
        )

    private def compileWindowFrameBound(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): (Expr[SqlWindowFrameBound], Option[CompiledExpr]) =
        val call = decomposeCall(dereference(term))
            .getOrElse(queryError("received an unsupported frame bound"))
        call.name match
            case "currentRow" =>
                ('{ SqlWindowFrameBound.CurrentRow }, None)
            case "unboundedPreceding" =>
                ('{ SqlWindowFrameBound.UnboundedPreceding }, None)
            case "unboundedFollowing" =>
                ('{ SqlWindowFrameBound.UnboundedFollowing }, None)
            case "preceding" =>
                val value = call.argLists.headOption.flatMap(_.headOption)
                    .getOrElse(queryError("expects an offset for `preceding`"))
                compileOffsetBound(value, preceding = true, queryMetadata)
            case "following" =>
                val value = call.argLists.headOption.flatMap(_.headOption)
                    .getOrElse(queryError("expects an offset for `following`"))
                compileOffsetBound(value, preceding = false, queryMetadata)
            case other =>
                queryError(s"received an unsupported frame bound `$other`")

    private def compileOffsetBound(
        value: Term,
        preceding: Boolean,
        queryMetadata: ExpressionMetadata
    ): (Expr[SqlWindowFrameBound], Option[CompiledExpr]) =
        val valueOrigin = originOf(value)
        constantIntValue(value).foreach: number =>
            if number < 0 then
                semanticError(
                    queryMetadata.operation,
                    "`preceding` and `following` offsets must not be negative.",
                    valueOrigin
                )
        val compiled = compileExpr(value, queryMetadata)
        if hasVariableKind(compiled.kind) then
            val site = findKindSite(compiled, kind => hasVariableKind(kind)).getOrElse(compiled)
            semanticError(
                queryMetadata.operation,
                "Argument must not contain variables.",
                site.origin
            )
        val bound: Expr[SqlWindowFrameBound] =
            if preceding then '{ SqlWindowFrameBound.Preceding(${compiled.expr}) }
            else '{ SqlWindowFrameBound.Following(${compiled.expr}) }
        (bound, Some(compiled))

    private def compileOperatorCallExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        call.name match
            case "===" | "==" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.Equal, origin)
            case "<>" | "!=" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.NotEqual, origin)
            case "<=>" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.IsDistinctFrom(true), origin)
            case ">" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.GreaterThan, origin)
            case ">=" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.GreaterThanEqual, origin)
            case "<" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.LessThan, origin)
            case "<=" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.LessThanEqual, origin)
            case "+" =>
                val (left, right) = binaryOperands(call)
                val operator =
                    if isSqlStringType(left.tpe) || isSqlStringType(right.tpe) then
                        SqlBinaryOperator.Concat
                    else
                        SqlBinaryOperator.Plus
                compileBinaryExpr(call, queryMetadata, operator, origin)
            case "-" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.Minus, origin)
            case "*" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.Times, origin)
            case "/" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.Div, origin)
            case "++" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.Concat, origin)
            case "&&" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.And, origin)
            case "||" =>
                compileBinaryExpr(call, queryMetadata, SqlBinaryOperator.Or, origin)
            case "%" =>
                val (left, right) = binaryOperands(call)
                val leftCompiled = compileExpr(left, queryMetadata)
                val rightCompiled = compileExpr(right, queryMetadata)
                val expr: Expr[SqlExpr] = '{
                    SqlExpr.GeneralFunc(
                        None,
                        "MOD",
                        List(${leftCompiled.expr}, ${rightCompiled.expr}),
                        Nil,
                        Nil,
                        None
                    )
                }
                CompiledExpr(
                    expr,
                    combineKind(List(leftCompiled.kind, rightCompiled.kind)),
                    origin,
                    List(leftCompiled, rightCompiled)
                )
            case "like" =>
                val (left, right) = binaryOperands(call)
                val leftCompiled = compileExpr(left, queryMetadata)
                val rightCompiled = compileExpr(right, queryMetadata)
                val expr: Expr[SqlExpr] =
                    '{ SqlExpr.Like(${leftCompiled.expr}, ${rightCompiled.expr}, None, false) }
                CompiledExpr(
                    expr,
                    combineKind(List(leftCompiled.kind, rightCompiled.kind)),
                    origin,
                    List(leftCompiled, rightCompiled)
                )
            case "contains" =>
                compilePatternLikeExpr(call, queryMetadata, "%", "%", origin)
            case "startsWith" =>
                compilePatternLikeExpr(call, queryMetadata, "", "%", origin)
            case "endsWith" =>
                compilePatternLikeExpr(call, queryMetadata, "%", "", origin)
            case "in" =>
                compileInExpr(call, queryMetadata, origin)
            case "between" =>
                compileBetweenExpr(call, queryMetadata, origin)
            case "overlaps" =>
                compileOverlapsExpr(call, queryMetadata, origin)
            case "unary_!" =>
                val operand = unaryOperand(call)
                val compiled = compileExpr(operand, queryMetadata)
                val expr: Expr[SqlExpr] = '{ SqlExpr.Unary(SqlUnaryOperator.Not, ${compiled.expr}) }
                CompiledExpr(expr, combineKind(compiled.kind), origin, List(compiled))
            case "unary_-" =>
                val operand = unaryOperand(call)
                val compiled = compileExpr(operand, queryMetadata)
                val expr: Expr[SqlExpr] = '{ SqlExpr.Unary(SqlUnaryOperator.Negative, ${compiled.expr}) }
                CompiledExpr(expr, combineKind(compiled.kind), origin, List(compiled))
            case "unary_+" =>
                val operand = unaryOperand(call)
                val compiled = compileExpr(operand, queryMetadata)
                val expr: Expr[SqlExpr] = '{ SqlExpr.Unary(SqlUnaryOperator.Positive, ${compiled.expr}) }
                CompiledExpr(expr, combineKind(compiled.kind), origin, List(compiled))
            case "toLowerCase" =>
                compileStringFuncExpr(call, queryMetadata, "LOWER", origin)
            case "toUpperCase" =>
                compileStringFuncExpr(call, queryMetadata, "UPPER", origin)
            case "trim" =>
                compileStringFuncExpr(call, queryMetadata, "TRIM", origin)
            case "length" =>
                compileStringFuncExpr(call, queryMetadata, "CHAR_LENGTH", origin)
            case other =>
                queryError(s"received an unsupported expression method `$other` for `$operation`")

    private def compileStringFuncExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        name: String,
        origin: ExprOrigin
    ): CompiledExpr =
        val receiver = unaryOperand(call)
        val compiled = compileExpr(receiver, queryMetadata)
        val expr: Expr[SqlExpr] = '{
            SqlExpr.GeneralFunc(
                None,
                ${Expr(name)},
                List(${compiled.expr}),
                Nil,
                Nil,
                None
            )
        }
        CompiledExpr(expr, combineKind(compiled.kind), origin, List(compiled))

    private def compilePatternLikeExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        prefix: String,
        suffix: String,
        origin: ExprOrigin
    ): CompiledExpr =
        val (left, right) = binaryOperands(call)
        val leftCompiled = compileExpr(left, queryMetadata)
        val rightCompiled = compileExpr(right, queryMetadata)
        val rightType = right.tpe.widen.dealias
        val isInlineValue =
            rightCompiled.kind == ExprKind.Value &&
                !referencesEnv(right, queryMetadata.env) &&
                (rightType <:< TypeRepr.of[String])
        val patternExpr: Expr[SqlExpr] =
            if isInlineValue then
                val value = right.asExprOf[String]
                val fullPattern = '{ ${Expr(prefix)} + $value + ${Expr(suffix)} }
                Expr.summon[AsSqlExpr[String]] match
                    case Some(instance) =>
                        '{ $instance.asSqlExpr($fullPattern, false) }
                    case None =>
                        queryError(s"pattern argument for `${call.name}` is not convertible to SQL")
            else
                val prefixPart =
                    if prefix.nonEmpty then
                        List('{ SqlExpr.StringLiteral(${Expr(prefix)}) })
                    else Nil
                val suffixPart =
                    if suffix.nonEmpty then
                        List('{ SqlExpr.StringLiteral(${Expr(suffix)}) })
                    else Nil
                val parts = prefixPart ++ (rightCompiled.expr :: suffixPart)
                parts.reduceLeft: (leftPart, rightPart) =>
                    '{ SqlExpr.Binary($leftPart, SqlBinaryOperator.Concat, $rightPart) }
        val expr: Expr[SqlExpr] = '{ SqlExpr.Like(${leftCompiled.expr}, $patternExpr, None, false) }
        CompiledExpr(
            expr,
            combineKind(List(leftCompiled.kind, rightCompiled.kind)),
            origin,
            List(leftCompiled, rightCompiled)
        )

    private def isSqlStringType(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.asType match
            case '[t] =>
                Expr.summon[SqlString[t]].isDefined

    private def isNullableType(tpe: TypeRepr): Boolean =
        val current = tpe.widen.dealias
        if current <:< TypeRepr.of[Option[Any]] then
            true
        else
            tupleTypeElements(current).exists(_.exists(isNullableType))

    private def quantifiedOperator(
        operator: SqlBinaryOperator
    ): Expr[SqlQuantifiedComparisonOperator] =
        operator match
            case SqlBinaryOperator.Equal =>
                '{ SqlQuantifiedComparisonOperator.Equal }
            case SqlBinaryOperator.NotEqual =>
                '{ SqlQuantifiedComparisonOperator.NotEqual }
            case SqlBinaryOperator.GreaterThan =>
                '{ SqlQuantifiedComparisonOperator.GreaterThan }
            case SqlBinaryOperator.GreaterThanEqual =>
                '{ SqlQuantifiedComparisonOperator.GreaterThanEqual }
            case SqlBinaryOperator.LessThan =>
                '{ SqlQuantifiedComparisonOperator.LessThan }
            case SqlBinaryOperator.LessThanEqual =>
                '{ SqlQuantifiedComparisonOperator.LessThanEqual }
            case other =>
                queryError(s"operator `${other.toString}` is not supported for quantified subqueries")

    private def compileBinaryExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        operator: SqlBinaryOperator,
        origin: ExprOrigin
    ): CompiledExpr =
        val (left, right) = binaryOperands(call)
        extractQuantifiedSubquery(right) match
            case Some((quantifier, queryTerm)) =>
                val leftCompiled = compileExpr(left, queryMetadata)
                val comparisonOperator = quantifiedOperator(operator)
                val state = queryMetadata.compileQuery(queryTerm)
                val query = queryAstExpr(state.ast)
                val expr: Expr[SqlExpr] = '{
                    SqlExpr.QuantifiedComparisonPredicate(
                        ${leftCompiled.expr},
                        $comparisonOperator,
                        $quantifier,
                        $query
                    )
                }
                CompiledExpr(
                    expr,
                    combineKind(List(leftCompiled.kind, state.outerKind)),
                    origin,
                    List(leftCompiled)
                )
            case None =>
                if operator == SqlBinaryOperator.Div then
                    constantNumericValue(right).foreach: value =>
                        if value.compareTo(BigDecimal(0)) == 0 then
                            semanticError(
                                queryMetadata.operation,
                                "Division by zero.",
                                originOf(right)
                            )
                val leftCompiled = compileExpr(left, queryMetadata)
                val rightCompiled = compileExpr(right, queryMetadata)
                val nullable = isNullableType(left.tpe) || isNullableType(right.tpe)
                val effectiveOperator =
                    if nullable && (call.name == "==" || call.name == "!=") then
                        operator match
                            case SqlBinaryOperator.Equal =>
                                SqlBinaryOperator.IsDistinctFrom(true)
                            case SqlBinaryOperator.NotEqual =>
                                SqlBinaryOperator.IsDistinctFrom(false)
                            case other =>
                                other
                    else
                        operator
                val operatorExpr = effectiveOperator match
                    case SqlBinaryOperator.Equal =>
                        '{ SqlBinaryOperator.Equal }
                    case SqlBinaryOperator.NotEqual =>
                        '{ SqlBinaryOperator.NotEqual }
                    case SqlBinaryOperator.IsDistinctFrom(withNot) =>
                        '{ SqlBinaryOperator.IsDistinctFrom(${Expr(withNot)}) }
                    case SqlBinaryOperator.GreaterThan =>
                        '{ SqlBinaryOperator.GreaterThan }
                    case SqlBinaryOperator.GreaterThanEqual =>
                        '{ SqlBinaryOperator.GreaterThanEqual }
                    case SqlBinaryOperator.LessThan =>
                        '{ SqlBinaryOperator.LessThan }
                    case SqlBinaryOperator.LessThanEqual =>
                        '{ SqlBinaryOperator.LessThanEqual }
                    case SqlBinaryOperator.Plus =>
                        '{ SqlBinaryOperator.Plus }
                    case SqlBinaryOperator.Minus =>
                        '{ SqlBinaryOperator.Minus }
                    case SqlBinaryOperator.Times =>
                        '{ SqlBinaryOperator.Times }
                    case SqlBinaryOperator.Div =>
                        '{ SqlBinaryOperator.Div }
                    case SqlBinaryOperator.Concat =>
                        '{ SqlBinaryOperator.Concat }
                    case SqlBinaryOperator.And =>
                        '{ SqlBinaryOperator.And }
                    case SqlBinaryOperator.Or =>
                        '{ SqlBinaryOperator.Or }
                    case other =>
                        queryError(s"unsupported binary operator `${other.toString}`")
                val expr: Expr[SqlExpr] =
                    '{ SqlExpr.Binary(${leftCompiled.expr}, $operatorExpr, ${rightCompiled.expr}) }
                CompiledExpr(
                    expr,
                    combineKind(List(leftCompiled.kind, rightCompiled.kind)),
                    origin,
                    List(leftCompiled, rightCompiled)
                )

    private def binaryOperands(call: Call): (Term, Term) =
        call.receiver match
            case Some(left) =>
                val right = call.argLists.iterator.flatten.nextOption()
                    .getOrElse(queryError(s"expects two operands for `${call.name}`"))
                (left, right)
            case None =>
                val lists = call.argLists
                lists match
                    case first :: second :: _ if first.nonEmpty && second.nonEmpty =>
                        (first.head, second.head)
                    case first :: _ if first.length >= 2 =>
                        (first.head, first(1))
                    case _ =>
                        queryError(s"expects two operands for `${call.name}`")

    private def unaryOperand(call: Call): Term =
        call.receiver match
            case Some(receiver) =>
                receiver
            case None =>
                call.argLists.headOption.flatMap(_.headOption)
                    .getOrElse(queryError(s"expects an operand for `${call.name}`"))

    private def compileInExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val (left, right) = binaryOperands(call)
        val leftCompiled = compileExpr(left, queryMetadata)
        if isQueryTerm(right) then
            val state = queryMetadata.compileQuery(right)
            val innerQuery: Expr[SqlQuery] = queryAstExpr(state.ast)
            val expr: Expr[SqlExpr] = '{
                SqlExpr.In(
                    ${leftCompiled.expr},
                    SqlInRightOperand.Subquery($innerQuery),
                    false
                )
            }
            CompiledExpr(
                expr,
                combineKind(List(leftCompiled.kind, state.outerKind)),
                origin,
                List(leftCompiled)
            )
        else
            collectionElementInfo(right.tpe) match
                case Some((elementType, isArray))
                    if !referencesEnv(right, queryMetadata.env) =>
                    compileRuntimeInExpr(
                        leftCompiled,
                        right,
                        elementType,
                        isArray,
                        operation,
                        origin
                    )
                case _ =>
                    val stripped = dereference(right)
                    if tupleTypeElements(stripped.tpe.widen).exists(_.isEmpty) then
                        val expr = emptyBooleanExpr(0)
                        CompiledExpr(
                            expr,
                            combineKind(List(leftCompiled.kind, ExprKind.Value)),
                            origin,
                            List(leftCompiled)
                        )
                    else
                        val elements = extractCollectionElements(right, operation)
                            .map: element =>
                                compileExpr(element, queryMetadata)
                        elements match
                            case Nil =>
                                val expr = emptyBooleanExpr(0)
                                CompiledExpr(
                                    expr,
                                    combineKind(List(leftCompiled.kind, ExprKind.Value)),
                                    origin,
                                    List(leftCompiled)
                                )
                            case head :: tail =>
                                val items = nonEmptyListOf(head.expr, tail.map(_.expr))
                                val expr: Expr[SqlExpr] =
                                    '{ SqlExpr.In(${leftCompiled.expr}, SqlInRightOperand.Values($items), false) }
                                CompiledExpr(
                                    expr,
                                    combineKind(leftCompiled.kind :: elements.map(_.kind)),
                                    origin,
                                    leftCompiled :: elements
                                )

    private def collectionElementInfo(
        tpe: TypeRepr
    ): Option[(TypeRepr, Boolean)] =
        val normalized = tpe.widen.dealias
        val arraySymbol = Symbol.requiredClass("scala.Array")
        val seqSymbol = Symbol.requiredClass("scala.collection.Seq")
        def elementOf(
            constructor: TypeRepr,
            symbol: Symbol
        ): Option[TypeRepr] =
            constructor match
                case AppliedType(constructorType, List(element))
                    if constructorType.typeSymbol == symbol =>
                    Some(element)
                case _ =>
                    None
        elementOf(normalized.baseType(arraySymbol), arraySymbol).map((_, true))
            .orElse(elementOf(normalized.baseType(seqSymbol), seqSymbol).map((_, false)))

    private def compileRuntimeInExpr(
        leftCompiled: CompiledExpr,
        right: Term,
        elementType: TypeRepr,
        isArray: Boolean,
        operation: String,
        origin: ExprOrigin
    ): CompiledExpr =
        elementType.asType match
            case '[item] =>
                val converter = Expr.summon[AsSqlExpr[item]].getOrElse(
                    queryError(
                        s"collection element type ${Type.show[item]} cannot be converted to a SQL value for `in` in `$operation`"
                    )
                )
                val itemsExpr: Expr[List[item]] =
                    if isArray then
                        val arrayExpr = right.asExprOf[Array[item]]
                        '{ $arrayExpr.toList }
                    else
                        val seqExpr = right.asExprOf[scala.collection.Seq[item]]
                        '{ $seqExpr.toList }
                val expr: Expr[SqlExpr] = '{
                    val items = $itemsExpr
                    val exprs = items.map: item =>
                        $converter.asSqlExpr(item, false)
                    exprs match
                        case Nil =>
                            SqlExpr.Binary(
                                SqlExpr.NumberLiteral[Int](1),
                                SqlBinaryOperator.Equal,
                                SqlExpr.NumberLiteral[Int](0)
                            )
                        case head :: tail =>
                            SqlExpr.In(
                                ${leftCompiled.expr},
                                SqlInRightOperand.Values(new NonEmptyList[SqlExpr](head, tail)),
                                false
                            )
                }
                CompiledExpr(
                    expr,
                    combineKind(List(leftCompiled.kind, ExprKind.Value)),
                    origin,
                    List(leftCompiled)
                )

    private def extractCollectionElements(
        term: Term,
        operation: String
    ): List[Term] =
        val stripped = dereference(term)
        decomposeCall(stripped) match
            case Some(call) if call.name == "apply" =>
                call.argLists.flatten.flatMap:
                    case Typed(Repeated(elements, _), _) =>
                        elements
                    case Repeated(elements, _) =>
                        elements
                    case element =>
                        List(element)
            case _ =>
                queryError(s"expects a collection literal or query for `in` in `$operation`")

    private def compileBetweenExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val receiver = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError(s"expects a value for `between` in `$operation`"))
        val bounds = call.argLists.lift(1).map(_.take(2)).getOrElse(Nil)
        bounds match
            case List(start, end) =>
                val receiverCompiled = compileExpr(receiver, queryMetadata)
                val startCompiled = compileExpr(start, queryMetadata)
                val endCompiled = compileExpr(end, queryMetadata)
                val expr: Expr[SqlExpr] = '{
                    SqlExpr.Between(
                        ${receiverCompiled.expr},
                        ${startCompiled.expr},
                        ${endCompiled.expr},
                        false
                    )
                }
                CompiledExpr(
                    expr,
                    combineKind(List(receiverCompiled.kind, startCompiled.kind, endCompiled.kind)),
                    origin,
                    List(receiverCompiled, startCompiled, endCompiled)
                )
            case _ =>
                queryError(s"expects two bounds for `between` in `$operation`")

    private def compileOverlapsExpr(
        call: Call,
        queryMetadata: ExpressionMetadata,
        origin: ExprOrigin
    ): CompiledExpr =
        val operation = queryMetadata.operation
        val left = call.receiver
            .orElse(call.argLists.headOption.flatMap(_.headOption))
            .getOrElse(queryError(s"expects a left tuple for `overlaps` in `$operation`"))
        val right =
            if call.receiver.isDefined then
                call.argLists.iterator.flatten.nextOption()
                    .getOrElse(queryError(s"expects a right tuple for `overlaps` in `$operation`"))
            else
                call.argLists.lift(1).flatMap(_.headOption)
                    .getOrElse(queryError(s"expects a right tuple for `overlaps` in `$operation`"))
        val leftCompiled = compileExpr(left, queryMetadata)
        val rightCompiled = compileExpr(right, queryMetadata)
        val expr: Expr[SqlExpr] =
            '{ SqlExpr.Binary(${leftCompiled.expr}, SqlBinaryOperator.Overlaps, ${rightCompiled.expr}) }
        CompiledExpr(
            expr,
            combineKind(List(leftCompiled.kind, rightCompiled.kind)),
            origin,
            List(leftCompiled, rightCompiled)
        )

    private def compileOrderingElementExprs(
        term: Term,
        valueType: TypeRepr,
        queryMetadata: ExpressionMetadata
    ): List[CompiledOrdering] =
        val stripped = dereference(term)
        namedTupleInfo(valueType) match
            case Some((_, valueTypes)) =>
                val elements = extractNamedTupleTerms(stripped, valueTypes.length, queryMetadata.operation)
                valueTypes.zip(elements).flatMap:
                    (elementType, element) =>
                        compileOrderingElementExprs(element, elementType, queryMetadata)
            case None =>
                tupleTypeElements(valueType) match
                    case Some(elementTypes) =>
                        val elements = extractDirectTupleTerms(stripped, elementTypes.length, queryMetadata.operation)
                        elementTypes.zip(elements).flatMap:
                            (elementType, element) =>
                                compileOrderingElementExprs(element, elementType, queryMetadata)
                    case None =>
                        List(compileOrderingItemExpr(stripped, queryMetadata))

    private def compileOrderingItemExpr(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): CompiledOrdering =
        val orderingModifier = decomposeCall(term).flatMap:
            call =>
                orderingInfo(call.name).map:
                    (ordering, nulls) =>
                        val receiver = call.receiver
                            .orElse(call.argLists.headOption.flatMap(_.headOption))
                            .getOrElse(queryError(s"expects an expression for `${call.name}`"))
                        (receiver, ordering, nulls)
        orderingModifier match
            case Some((receiver, ordering, nulls)) =>
                val compiled = compileExpr(receiver, queryMetadata)
                CompiledOrdering(orderingItemToExpr(compiled.expr, ordering, nulls), compiled)
            case None =>
                val compiled = compileExpr(term, queryMetadata)
                CompiledOrdering(
                    '{ SqlOrderingItem.Expr(${compiled.expr}, Some(SqlOrdering.Asc), None) },
                    compiled
                )

    private def orderingInfo(name: String): Option[(SqlOrdering, Option[SqlNullsOrdering])] =
        name match
            case "asc" =>
                Some((SqlOrdering.Asc, None))
            case "ascNullsFirst" =>
                Some((SqlOrdering.Asc, Some(SqlNullsOrdering.First)))
            case "ascNullsLast" =>
                Some((SqlOrdering.Asc, Some(SqlNullsOrdering.Last)))
            case "desc" =>
                Some((SqlOrdering.Desc, None))
            case "descNullsFirst" =>
                Some((SqlOrdering.Desc, Some(SqlNullsOrdering.First)))
            case "descNullsLast" =>
                Some((SqlOrdering.Desc, Some(SqlNullsOrdering.Last)))
            case _ =>
                None

    private def orderingItemToExpr(
        expr: Expr[SqlExpr],
        ordering: SqlOrdering,
        nulls: Option[SqlNullsOrdering]
    ): Expr[SqlOrderingItem] =
        (ordering, nulls) match
            case (SqlOrdering.Asc, None) =>
                '{ SqlOrderingItem.Expr($expr, Some(SqlOrdering.Asc), None) }
            case (SqlOrdering.Asc, Some(SqlNullsOrdering.First)) =>
                '{ SqlOrderingItem.Expr($expr, Some(SqlOrdering.Asc), Some(SqlNullsOrdering.First)) }
            case (SqlOrdering.Asc, Some(SqlNullsOrdering.Last)) =>
                '{ SqlOrderingItem.Expr($expr, Some(SqlOrdering.Asc), Some(SqlNullsOrdering.Last)) }
            case (SqlOrdering.Desc, None) =>
                '{ SqlOrderingItem.Expr($expr, Some(SqlOrdering.Desc), None) }
            case (SqlOrdering.Desc, Some(SqlNullsOrdering.First)) =>
                '{ SqlOrderingItem.Expr($expr, Some(SqlOrdering.Desc), Some(SqlNullsOrdering.First)) }
            case (SqlOrdering.Desc, Some(SqlNullsOrdering.Last)) =>
                '{ SqlOrderingItem.Expr($expr, Some(SqlOrdering.Desc), Some(SqlNullsOrdering.Last)) }