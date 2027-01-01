package sqala.static.compiler

import sqala.ast.expr.*
import sqala.metadata.AsSqlExprs
import sqala.util.NonEmptyList

import scala.quoted.*

/**
 * Shared quoted-term construction, call argument, annotation and tuple
 * reflection utilities used by the compiler components.
 */
private[sqala] trait CompilerUtils:
    this: CompilerMetadata =>

    import this.quotes.reflect.*

    def listOf[A: Type](values: List[Expr[A]]): Expr[List[A]] =
        values match
            case Nil =>
                '{ Nil }
            case head :: tail =>
                '{ $head :: ${listOf(tail)} }

    def nonEmptyListOf[A: Type](
        head: Expr[A],
        tail: List[Expr[A]]
    ): Expr[NonEmptyList[A]] =
        '{ new NonEmptyList[A]($head, ${listOf(tail)}) }

    def nonEmptyListOf[A: Type](
        values: List[Expr[A]],
        emptyMessage: => String
    ): Expr[NonEmptyList[A]] =
        values match
            case head :: tail =>
                nonEmptyListOf(head, tail)
            case Nil =>
                queryError(emptyMessage)

    def listOfStrings(values: List[String]): Expr[List[String]] =
        listOf(values.map(Expr(_)))

    def optionOf[A: Type](value: Option[Expr[A]]): Expr[Option[A]] =
        value match
            case Some(expr) =>
                '{ Some($expr) }
            case None =>
                '{ None }

    def numberLiteralExpr(value: Int): Expr[SqlExpr] =
        val number = Expr(value)
        '{ SqlExpr.InlinedLiteral(SqlExpr.NumberLiteral(BigDecimal($number))) }

    def unwrapNamedArg(term: Term): Term =
        dereference(term) match
            case NamedArg(_, value) =>
                unwrapNamedArg(value)
            case other =>
                other

    def extractNamedArg(term: Term): Option[(String, Term)] =
        dereference(term) match
            case NamedArg(name, value) =>
                Some(name -> value)
            case Inlined(_, _, inner) =>
                extractNamedArg(inner)
            case Typed(inner, _) =>
                extractNamedArg(inner)
            case _ =>
                None

    def avoidDefaultArgument(term: Term): Boolean =
        val stripped = unwrapNamedArg(term)
        val symbolName =
            try
                stripped.symbol.name
            catch
                case _: Throwable =>
                    ""
        symbolName.contains("$default$") ||
            decomposeCall(stripped).exists(call => call.name.contains("$default$"))

    def explicitCallArgumentsWithNames(
        call: Call
    ): List[(Option[String], Term)] =
        val termParameterLists = call.symbol.paramSymss.filterNot: parameters =>
            parameters.nonEmpty && parameters.forall(_.isType)
        termParameterLists.zipAll(call.argLists, Nil, Nil).flatMap:
            (parameters, arguments) =>
                if parameters.nonEmpty && parameters.forall(_.flags.is(Flags.Given)) then
                    Nil
                else
                    val names = parameters.map(_.name)
                    arguments.zipWithIndex.map:
                        (argument, index) =>
                            (names.lift(index), argument)

    def explicitCallArguments(call: Call): List[Term] =
        explicitCallArgumentsWithNames(call).map((_, argument) => argument)

    def callArguments(call: Call): Map[String, Term] =
        val result = scala.collection.mutable.LinkedHashMap.empty[String, Term]
        val parameterLists = call.symbol.paramSymss.filterNot: parameters =>
            parameters.nonEmpty && parameters.forall(_.isType)
        parameterLists.zipAll(call.argLists, Nil, Nil).foreach:
            (parameters, rawArguments) =>
                if !(parameters.nonEmpty && parameters.forall(_.flags.is(Flags.Given))) then
                    val extracted = rawArguments.map: argument =>
                        (argument, extractNamedArg(argument))
                    val named = extracted.flatMap:
                        (_, namedArg) =>
                            namedArg.map: (name, value) =>
                                name -> unwrapNamedArg(value)
                    val positional = extracted.flatMap:
                        (argument, namedArg) =>
                            if namedArg.isEmpty then List(unwrapNamedArg(argument))
                            else Nil
                    val namedNames = named.map(_._1).toSet
                    val positionalNames = parameters.map(_.name).filterNot(namedNames.contains)
                    positionalNames.zip(positional).foreach: (name, argument) =>
                        result.update(name, argument)
                    named.foreach: (name, argument) =>
                        result.update(name, argument)
        result.toMap

    def defaultArgument(term: Term, helper: String): Term =
        val call = decomposeCall(unwrapNamedArg(term))
            .getOrElse(queryError(s"`$helper` requires an argument"))
        val args = callArguments(call)
        args.get("x")
            .orElse(args.values.headOption)
            .getOrElse(queryError(s"`$helper` requires an argument"))

    def annotationArgumentTerms(annotation: Term): List[Term] =
        strip(annotation) match
            case Apply(_, args) =>
                args
            case _ =>
                Nil

    def annotationString(term: Term): Option[String] =
        strip(term) match
            case NamedArg(_, value) =>
                annotationString(value)
            case Literal(StringConstant(value)) =>
                Some(value)
            case _ =>
                None

    def annotationBoolean(term: Term): Option[Boolean] =
        strip(term) match
            case NamedArg(_, value) =>
                annotationBoolean(value)
            case Literal(BooleanConstant(value)) =>
                Some(value)
            case _ =>
                None

    def literalString(term: Term): Option[String] =
        unwrapNamedArg(term) match
            case Literal(StringConstant(value)) =>
                Some(value)
            case _ =>
                None

    def isEmptyTupleTerm(term: Term): Boolean =
        val stripped = unwrapNamedArg(term)
        try
            stripped.tpe.widen.dealias =:= TypeRepr.of[EmptyTuple]
        catch
            case _: Throwable =>
                false

    def baseTypeArgs(
        tpe: TypeRepr,
        fullName: String
    ): Option[List[TypeRepr]] =
        val symbol = Symbol.requiredClass(fullName)
        tpe.widen.dealias.baseType(symbol) match
            case AppliedType(constructor, args) if constructor.typeSymbol == symbol =>
                Some(args)
            case _ =>
                None

    def isTupleConstructorName(name: String): Boolean =
        name.startsWith("Tuple") && name != "NamedTuple"

    def symbolName(term: Term): String =
        strip(term) match
            case Ident(name) =>
                name
            case Select(_, name) =>
                name
            case _ =>
                ""

    def tupleDirectElements(term: Term): Option[List[Term]] =
        decomposeCall(term).flatMap: call =>
            if call.name == "apply" && call.receiver.exists(receiver =>
                    isTupleConstructorName(symbolName(receiver))
                )
            then
                val arguments = call.argLists match
                    case List(single) =>
                        single
                    case lists =>
                        lists.flatten
                Some(arguments)
            else
                None

    def directTupleTerms(term: Term, expectedSize: Int): Option[List[Term]] =
        tupleDirectElements(term).filter(_.length == expectedSize)

    def extractDirectTupleTerms(
        term: Term,
        expectedSize: Int,
        operation: String
    ): List[Term] =
        directTupleTerms(term, expectedSize).getOrElse:
            queryError(
                s"expects a direct tuple with $expectedSize elements for `$operation`; conditional tuple values cannot be used"
            )

    def extractNamedTupleTerms(
        term: Term,
        expectedSize: Int,
        operation: String
    ): List[Term] =
        val terms = decomposeCall(term).flatMap: call =>
            call.argLists.iterator.flatten.iterator
                .map(directTupleTerms(_, expectedSize))
                .collectFirst:
                    case Some(terms) =>
                        terms
        terms.orElse(directTupleTerms(term, expectedSize)).getOrElse:
            queryError(
                s"expects a direct named tuple with $expectedSize fields for `$operation`; conditional tuple values cannot be used"
            )

    def extractCaseClassArguments(
        term: Term,
        expectedSize: Int,
        operation: String
    ): List[Term] =
        val parsed = decomposeCall(term).flatMap: call =>
            if call.name == "apply" && call.argLists.flatten.length == expectedSize then
                Some(call.argLists.flatten)
            else None
        parsed.getOrElse:
            term match
                case Apply(Select(New(_), "<init>"), arguments) if arguments.length == expectedSize =>
                    arguments
                case _ =>
                    queryError(s"expects a direct case class projection for `$operation`")

    def tupleElementsOrSelf(term: Term): List[Term] =
        val stripped = dereference(term)
        tupleDirectElements(stripped).getOrElse(List(stripped))

    def flattenTupleTerms(term: Term): List[Term] =
        val stripped = dereference(term)
        val tpe = normalizeValueType(stripped.tpe.widen)
        if namedTupleInfo(tpe).isEmpty then
            tupleTypeElements(tpe) match
                case Some(types) if types.nonEmpty =>
                    directTupleTerms(stripped, types.length) match
                        case Some(terms) =>
                            terms.flatMap(flattenTupleTerms)
                        case None =>
                            List(stripped)
                case _ =>
                    List(stripped)
        else
            List(stripped)

    def seqElementType(tpe: TypeRepr): Option[TypeRepr] =
        baseTypeArgs(tpe, "scala.collection.Seq").collect:
            case List(element) =>
                element

    def tupleTypeOf(elements: List[TypeRepr]): TypeRepr =
        elements.foldRight(TypeRepr.of[EmptyTuple]): (head, tail) =>
            AppliedType(
                Symbol.requiredClass("scala.*:").typeRef,
                List(head, tail)
            )

    def asSqlExprsOfTuple[E: Type, T: Type](
        row: Expr[E],
        fields: List[Symbol],
        converter: Expr[AsSqlExprs[T]]
    ): Expr[List[SqlExpr]] =
        val owner = row.asTerm.symbol.owner
        val fieldExprs = fields.map: field =>
            Select(row.asTerm, field)
                .changeOwner(owner)
                .asExprOf[Any]
        val tupleExpr =
            Expr.ofTupleFromSeq(fieldExprs)
                .asTerm
                .changeOwner(owner)
                .asExprOf[T]
        '{ $converter.asSqlExprs($tupleExpr, false) }

    def compileCompositeRow(
        term: Term,
        valueType: TypeRepr,
        metadata: ExpressionMetadata,
        allowTuple: Boolean,
        tupleErrorMessage: String,
        compileChild: (Term, TypeRepr) => RowTree[ScalarExpr],
        compileLeaf: (Term, TypeRepr) => RowTree[ScalarExpr]
    ): RowTree[ScalarExpr] =
        val operation = metadata.operation
        val effectiveType = normalizeSqlType(valueType)
        val stripped = dereference(term)
        namedTupleInfo(effectiveType) match
            case Some((labels, valueTypes)) =>
                val elements = extractNamedTupleTerms(stripped, labels.length, operation)
                RowTree.Struct:
                    labels.zip(valueTypes).zip(elements).map:
                        case ((label, fieldType), element) =>
                            label -> compileChild(element, fieldType)
            case None =>
                tupleTypeElements(effectiveType) match
                    case Some(elementTypes) if allowTuple =>
                        if elementTypes.nonEmpty then
                            requireExprs(effectiveType, operation, Some(originOf(stripped)))
                        val elements =
                            extractDirectTupleTerms(stripped, elementTypes.length, operation)
                        RowTree.TupleValue:
                            elementTypes.zip(elements).map:
                                (fieldType, element) =>
                                    compileChild(element, fieldType)
                    case Some(elementTypes) if elementTypes.nonEmpty =>
                        semanticError(operation, tupleErrorMessage, originOf(stripped))
                    case _ =>
                        val symbol = effectiveType.dealias.typeSymbol
                        if symbol.flags.is(Flags.Case) && !symbol.fullName.startsWith("scala.") then
                            val fields = symbol.caseFields
                            val arguments =
                                extractCaseClassArguments(stripped, fields.length, operation)
                            RowTree.Struct:
                                fields.zip(arguments).map:
                                    (field, argument) =>
                                        field.name -> compileChild(
                                            argument,
                                            effectiveType.memberType(field)
                                        )
                        else
                            compileLeaf(stripped, effectiveType)

    def jsonNullConstructorBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonNullConstructor]]] =
        name match
            case "nullOnNull" =>
                Some('{ Some(SqlJsonNullConstructor.Null) })
            case "absentOnNull" =>
                Some('{ Some(SqlJsonNullConstructor.Absent) })
            case _ =>
                None

    def jsonWrapperBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonQueryWrapperBehavior]]] =
        name match
            case "withWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.With(None, false)) })
            case "withArrayWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.With(None, true)) })
            case "withConditionalWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Conditional), false)) })
            case "withUnconditionalWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Unconditional), false)) })
            case "withConditionalArrayWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Conditional), true)) })
            case "withUnconditionalArrayWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Unconditional), true)) })
            case "withoutWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.Without(false)) })
            case "withoutArrayWrapper" =>
                Some('{ Some(SqlJsonQueryWrapperBehavior.Without(true)) })
            case _ =>
                None

    def jsonQuotesBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonQueryQuotesBehavior]]] =
        name match
            case "keepQuotes" =>
                Some('{ Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Keep, false)) })
            case "omitQuotes" =>
                Some('{ Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Omit, false)) })
            case "keepQuotesOnScalarString" =>
                Some('{ Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Keep, true)) })
            case "omitQuotesOnScalarString" =>
                Some('{ Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Omit, true)) })
            case _ =>
                None

    def jsonValueEmptyBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonValueEmptyBehavior]]] =
        name match
            case "unsetOnEmpty" =>
                Some('{ None })
            case "errorOnEmpty" =>
                Some('{ Some(SqlJsonValueEmptyBehavior.Error) })
            case "nullOnEmpty" =>
                Some('{ Some(SqlJsonValueEmptyBehavior.Null) })
            case _ =>
                None

    def jsonValueErrorBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonValueErrorBehavior]]] =
        name match
            case "unsetOnError" =>
                Some('{ None })
            case "errorOnError" =>
                Some('{ Some(SqlJsonValueErrorBehavior.Error) })
            case "nullOnError" =>
                Some('{ Some(SqlJsonValueErrorBehavior.Null) })
            case _ =>
                None

    def jsonQueryEmptyBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonQueryEmptyBehavior]]] =
        name match
            case "unsetOnEmpty" =>
                Some('{ None })
            case "errorOnEmpty" =>
                Some('{ Some(SqlJsonQueryEmptyBehavior.Error) })
            case "nullOnEmpty" =>
                Some('{ Some(SqlJsonQueryEmptyBehavior.Null) })
            case "emptyObjectOnEmpty" =>
                Some('{ Some(SqlJsonQueryEmptyBehavior.EmptyObject) })
            case "emptyArrayOnEmpty" =>
                Some('{ Some(SqlJsonQueryEmptyBehavior.EmptyArray) })
            case _ =>
                None

    def jsonQueryErrorBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonQueryErrorBehavior]]] =
        name match
            case "unsetOnError" =>
                Some('{ None })
            case "errorOnError" =>
                Some('{ Some(SqlJsonQueryErrorBehavior.Error) })
            case "nullOnError" =>
                Some('{ Some(SqlJsonQueryErrorBehavior.Null) })
            case "emptyObjectOnError" =>
                Some('{ Some(SqlJsonQueryErrorBehavior.EmptyObject) })
            case "emptyArrayOnError" =>
                Some('{ Some(SqlJsonQueryErrorBehavior.EmptyArray) })
            case _ =>
                None

    def jsonExistsErrorBehavior(
        name: String
    ): Option[Expr[Option[SqlJsonExistsErrorBehavior]]] =
        name match
            case "unsetOnError" =>
                Some('{ None })
            case "errorOnError" =>
                Some('{ Some(SqlJsonExistsErrorBehavior.Error) })
            case "trueOnError" =>
                Some('{ Some(SqlJsonExistsErrorBehavior.True) })
            case "falseOnError" =>
                Some('{ Some(SqlJsonExistsErrorBehavior.False) })
            case "unknownOnError" =>
                Some('{ Some(SqlJsonExistsErrorBehavior.Unknown) })
            case _ =>
                None

    def jsonOptionalBehavior[A: Type](
        term: Option[Term],
        ignore: Term => Boolean,
        nameOf: Term => String,
        parse: (String, Term) => Option[Expr[Option[A]]],
        onInvalid: (Term, String) => Nothing
    ): Expr[Option[A]] =
        term match
            case None =>
                '{ None }
            case Some(value) if ignore(value) =>
                '{ None }
            case Some(value) =>
                val name = nameOf(value)
                parse(name, value) match
                    case Some(expr) =>
                        expr
                    case None =>
                        onInvalid(value, name)

    def jsonOptionalBehaviorWithChildren[A: Type](
        term: Option[Term],
        ignore: Term => Boolean,
        nameOf: Term => String,
        parse: (String, Term) => Option[(Expr[Option[A]], List[CompiledExpr])],
        onInvalid: (Term, String) => Nothing
    ): (Expr[Option[A]], List[CompiledExpr]) =
        term match
            case None =>
                ('{ None }, Nil)
            case Some(value) if ignore(value) =>
                ('{ None }, Nil)
            case Some(value) =>
                val name = nameOf(value)
                parse(name, value) match
                    case Some(result) =>
                        result
                    case None =>
                        onInvalid(value, name)