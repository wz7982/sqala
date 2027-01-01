package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.statement.SqlQuery
import sqala.ast.table.*
import sqala.metadata.{AsSqlExpr, AsSqlExprs}
import sqala.util.{NonEmptyList, camelToSnake}

import scala.collection.mutable.ListBuffer
import scala.quoted.*

private[sqala] enum QuerySize:
    case OneRow
    case ManyRows

private[sqala] enum RecognizePhase:
    case Define
    case Measures

private[sqala] enum ExprKind:
    case Value
    case Column(level: Int)
    case UngroupedColumn(level: Int)
    case Grouped(inner: List[ExprKind])
    case Agg(inner: List[ExprKind])
    case Window(inner: List[ExprKind])
    case Distinct(level: Int)
    case Composite(inner: List[ExprKind])

/**
 * Shared metadata types and syntax helpers produced or consumed by the
 * query compiler and its expression and table compilers.
 */
private[sqala] abstract class CompilerMetadata(using val quotes: Quotes) extends CompilerUtils:
    import quotes.reflect.*

    final case class ExprOrigin(
        rawTerm: Term,
        normalizedTerm: Term,
        pos: Position,
        displayText: Option[String] = None,
        reportPos: Option[Position] = None
    )

    final case class CompiledExpr(
        expr: Expr[SqlExpr],
        kind: ExprKind,
        origin: ExprOrigin,
        children: List[CompiledExpr] = Nil
    )

    final case class ScalarExpr(
        expr: Expr[SqlExpr],
        valueType: TypeRepr,
        kind: ExprKind = ExprKind.Value,
        origin: Option[ExprOrigin] = None,
        columnSite: Option[ExprOrigin] = None,
        ungroupedSite: Option[ExprOrigin] = None,
        columnName: Option[String] = None,
        columnSites: Map[Int, ExprOrigin] = Map.empty
    ):
        def columnSiteAt(level: Int): Option[ExprOrigin] =
            if columnSites.nonEmpty then columnSites.get(level) else columnSite

    final case class GroupingKey(
        normalizedTerm: Term,
        rawTerm: Term,
        pos: Position,
        label: Option[String],
        kind: ExprKind
    )

    final case class GroupingInfo(
        level: Int,
        keys: List[GroupingKey],
        isGroupingSets: Boolean
    ):
        def matches(term: Term): Boolean =
            keys.exists(key => sameScalaTree(key.normalizedTerm, term))

    final case class ColumnInfo(
        alias: String,
        valueType: TypeRepr
    )

    final case class CteInfo(
        name: String,
        outputShape: RowTree[ColumnInfo]
    )

    var tableRefs: Map[Symbol, CteInfo] = Map.empty
    var tupleTableRefs: Map[Symbol, List[CteInfo]] = Map.empty

    private var activeRecognizeRowResolver: Option[String => RowTree[ScalarExpr]] = None
    private val inlineCallSiteByTerm = new java.util.IdentityHashMap[Term, Position]()
    private var activeInlineCallSite: Option[Position] = None
    private val macroExpansionPosition: Position =
        try
            Position.ofMacroExpansion
        catch
            case _: Throwable =>
                Position.ofMacroExpansion

    private def sameSourceFile(left: Position, right: Position): Boolean =
        try
            left.sourceFile.path == right.sourceFile.path
        catch
            case _: Throwable =>
                false

    private def isWithinMacroExpansion(pos: Position): Boolean =
        try
            hasSourcePosition(pos) &&
                hasSourcePosition(macroExpansionPosition) &&
                sameSourceFile(pos, macroExpansionPosition) &&
                pos.start >= macroExpansionPosition.start &&
                pos.end <= macroExpansionPosition.end
        catch
            case _: Throwable =>
                false

    private def inlineCallSiteForPosition(pos: Position): Option[Position] =
        activeInlineCallSite.filter(_ => hasSourcePosition(pos) && !isWithinMacroExpansion(pos))

    def withInlineCallSite[A](term: Term)(body: => A): A =
        Option(inlineCallSiteByTerm.get(term)) match
            case Some(site) if hasSourcePosition(site) =>
                val saved = activeInlineCallSite
                activeInlineCallSite = Some(site)
                try
                    body
                finally
                    activeInlineCallSite = saved
            case _ =>
                body

    def withRecognizeRowResolver[A](
        resolver: String => RowTree[ScalarExpr]
    )(body: => A): A =
        val previous = activeRecognizeRowResolver
        activeRecognizeRowResolver = Some(resolver)
        try
            body
        finally
            activeRecognizeRowResolver = previous

    def withTableRefs[A](
        refs: Map[Symbol, CteInfo]
    )(body: => A): A =
        val previous = tableRefs
        tableRefs = refs
        try
            body
        finally
            tableRefs = previous

    def withTupleTableRefs[A](
        refs: Map[Symbol, List[CteInfo]]
    )(body: => A): A =
        val previous = tupleTableRefs
        tupleTableRefs = refs
        try
            body
        finally
            tupleTableRefs = previous

    enum RowTree[+A]:
        case Leaf(value: A)
        case Struct(fields: List[(String, RowTree[A])])
        case TupleValue(elements: List[RowTree[A]])

        def map[B](f: A => B): RowTree[B] =
            this match
                case Leaf(value) =>
                    Leaf(f(value))
                case Struct(fields) =>
                    Struct(fields.map((name, child) => name -> child.map(f)))
                case TupleValue(elements) =>
                    TupleValue(elements.map(_.map(f)))

    final case class Call(
        receiver: Option[Term],
        symbol: Symbol,
        name: String,
        argLists: List[List[Term]],
        tpe: TypeRepr,
        typeArgs: List[TypeRepr] = Nil
    )

    final case class TableSource(
        table: Expr[SqlTable],
        binding: RowTree[ScalarExpr],
        outerKind: ExprKind = ExprKind.Composite(Nil)
    )

    enum QueryAst:
        case Select(ast: Expr[SqlQuery.Select])
        case Set(ast: Expr[SqlQuery.Set])
        case With(ast: Expr[SqlQuery.With], finalAst: QueryAst)

    final case class QueryState(
        ast: QueryAst,
        currentRow: RowTree[ScalarExpr],
        outputShape: RowTree[ColumnInfo],
        level: Int,
        scopeId: Int,
        size: QuerySize,
        grouping: Option[GroupingInfo],
        projectionKind: ExprKind,
        outerKind: ExprKind,
        mapped: Boolean,
        distinctProjection: Boolean,
        isSetQuery: Boolean,
        hasSortBy: Boolean,
        usesAggregate: Boolean,
        usesWindow: Boolean,
        hasLock: Boolean = false
    )

    def queryAstExpr(ast: QueryAst): Expr[SqlQuery] =
        ast match
            case QueryAst.Select(select) =>
                '{ $select: SqlQuery }
            case QueryAst.Set(set) =>
                '{ $set: SqlQuery }
            case QueryAst.With(withQuery, _) =>
                '{ $withQuery: SqlQuery }

    /**
     * Metadata produced by the query compiler for compiling an expression
     * against the current row bindings.
     */
    final case class ExpressionMetadata(
        env: Map[Symbol, RowTree[ScalarExpr]],
        operation: String,
        compileQuery: Term => QueryState,
        level: Int,
        grouping: Option[GroupingInfo] = None,
        outerGroupings: List[GroupingInfo] = Nil,
        insideAggregate: Boolean = false,
        recognizePhase: Option[RecognizePhase] = None,
        forceInlined: Boolean = false,
        parameterizedLiteralSites: Option[ListBuffer[ExprOrigin]] = None
    )

    /**
     * Metadata produced by the query compiler for compiling a table source.
     */
    final case class TableMetadata(
        rowTypeHint: Option[TypeRepr],
        nextTableAlias: () => Expr[String],
        compileQuery: Term => QueryState,
        compileQueryWithEnv: (Term, Map[Symbol, RowTree[ScalarExpr]]) => QueryState,
        level: Int,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]]
    )

    /**
     * Schema metadata extracted from an entity case class.
     */
    final case class TableSchema(
        tableName: String,
        primaryKeyFields: List[String],
        incrementField: Option[String],
        columns: NonEmptyList[String],
        fields: NonEmptyList[String]
    )

    private val queryClass = Symbol.requiredClass("sqala.static.dsl.statement.query.Query")

    def queryError(message: String): Nothing =
        val trimmed = message.stripSuffix(".")
        val capitalized =
            if trimmed.nonEmpty && trimmed.head.isLower then
                trimmed.head.toUpper.toString + trimmed.tail
            else trimmed
        report.errorAndAbort(s"$capitalized.")

    def tableName[T: Type]: String =
        val sym = TypeTree.of[T].symbol
        sym.annotations.map:
            case Apply(Select(New(TypeIdent(name)), _), Literal(v) :: Nil) if name == "table" =>
                v.value.toString
            case _ =>
                ""
        .find(_ != "") match
            case None =>
                camelToSnake(sym.name)
            case Some(value) =>
                value

    def tableSchema[T: Type]: TableSchema =
        val sym = TypeRepr.of[T].typeSymbol
        val eles = sym.caseFields
        val tableNameValue = tableName[T]
        val columns = ListBuffer[String]()
        val fields = ListBuffer[String]()
        val primaryKeyFields = ListBuffer[String]()
        val incrementKeyFields = ListBuffer[String]()

        eles.foreach: e =>
            val annotations = e.annotations

            fields.addOne(e.name)

            annotations.find:
                case Apply(Select(New(TypeIdent(name)), _), _) if name == "autoInc" =>
                    true
                case _ =>
                    false
            match
                case Some(_) =>
                    incrementKeyFields.addOne(e.name)
                case _ =>

            annotations.find:
                case Apply(Select(New(TypeIdent(name)), _), _) if name == "primaryKey" =>
                    true
                case _ =>
                    false
            match
                case Some(_) =>
                    primaryKeyFields.addOne(e.name)
                case _ =>

            annotations.find:
                case Apply(Select(New(TypeIdent(name)), _), _) if name == "column" =>
                    true
                case _ =>
                    false
            match
                case Some(Apply(Select(New(TypeIdent(_)), _), Literal(name) :: Nil)) =>
                    columns.addOne(name.value.toString)
                case _ =>
                    columns.addOne(camelToSnake(e.name))

        if fields.isEmpty then
            report.errorAndAbort("Entity class must have at least one field.")

        if incrementKeyFields.size > 1 then
            report.error("Entity class cannot have more than one auto-increment field.")

        val columnsList = columns.toList
        val fieldsList = fields.toList
        TableSchema(
            tableNameValue,
            primaryKeyFields.toList,
            incrementKeyFields.headOption,
            NonEmptyList(columnsList.head, columnsList.tail),
            NonEmptyList(fieldsList.head, fieldsList.tail)
        )

    def entityRowBinding(
        entityType: TypeRepr,
        alias: Expr[String],
        level: Int,
        entityKind: String
    ): (TableSchema, RowTree[ScalarExpr]) =
        val normalizedType = entityType.dealias
        normalizedType.asType match
            case '[entity] =>
                val metadata = tableSchema[entity]
                val fieldTypes = normalizedType.typeSymbol.caseFields.map: field =>
                    field.name -> normalizedType.memberType(field)
                val fieldTypeMap = fieldTypes.toMap
                val bindingFields =
                    metadata.fields.toList.zip(metadata.columns.toList).map:
                        (fieldName, columnName) =>
                            val valueType = fieldTypeMap.getOrElse(
                                fieldName,
                                queryError(s"could not resolve field `$fieldName` of $entityKind")
                            )
                            val columnExpr: Expr[SqlExpr] =
                                '{ SqlExpr.Column(Some($alias), ${Expr(columnName)}) }
                            fieldName -> RowTree.Leaf(
                                ScalarExpr(
                                    columnExpr,
                                    valueType,
                                    kind = ExprKind.Column(level),
                                    columnName = Some(fieldName)
                                )
                            )
                (metadata, RowTree.Struct(bindingFields))

    private var canonicalSlotSymbols: Map[(Int, Int), List[(TypeRepr, Symbol)]] = Map.empty
    private var canonicalParamTerms: Map[Symbol, Term] = Map.empty
    private var lambdaParamAliases: Map[Symbol, List[Symbol]] = Map.empty
    private var scopeCounter: Int = 0
    protected var enclosingGroupings: List[GroupingInfo] = Nil

    protected def withEnclosingGroupings[A](
        groupings: List[GroupingInfo]
    )(body: => A): A =
        val saved = enclosingGroupings
        enclosingGroupings = groupings
        try
            body
        finally
            enclosingGroupings = saved

    protected def freshScope(): Int =
        scopeCounter += 1
        scopeCounter

    protected def optionLiftArgument(term: Term): Option[Term] =
        decomposeCall(term).flatMap: call =>
            val isOptionFactory =
                call.name == "apply" && call.receiver.exists: receiver =>
                    val names = List(
                        receiver.symbol.fullName,
                        receiver.tpe.widen.dealias.typeSymbol.fullName,
                        call.symbol.owner.fullName
                    ).map(_.stripSuffix("$"))
                    names.exists(name => name == "scala.Some" || name == "scala.Option")
            if isOptionFactory then
                call.argLists.flatten match
                    case List(argument) =>
                        Some(argument)
                    case _ =>
                        None
            else None

    private def callbackParamType(symbol: Symbol): TypeRepr =
        try
            symbol.tree match
                case vd: ValDef =>
                    vd.tpt.tpe
                case _ =>
                    TypeRepr.of[Any]
        catch
            case _: Throwable =>
                TypeRepr.of[Any]

    private def canonicalBaseType(tpe: TypeRepr): TypeRepr =
        val normalized = tpe.widen.dealias.simplified
        normalized match
            case AppliedType(constructor, List(argument))
                if constructor.typeSymbol.fullName == "scala.Option" =>
                canonicalBaseType(argument)
            case _ =>
                normalized

    private def canonicalRowSymbol(
        scopeId: Int,
        slot: Int,
        tpe: TypeRepr
    ): Symbol =
        val baseType = canonicalBaseType(tpe)
        val existing = canonicalSlotSymbols.getOrElse((scopeId, slot), Nil)
        existing.find((storedType, _) => storedType =:= baseType).map(_._2).getOrElse:
            val symbol = Symbol.newVal(
                Symbol.spliceOwner,
                s"$$row${scopeId}_$slot",
                baseType,
                Flags.EmptyFlags,
                Symbol.noSymbol
            )
            canonicalSlotSymbols = canonicalSlotSymbols.updated(
                (scopeId, slot),
                existing :+ (baseType -> symbol)
            )
            symbol

    def withCallbackParams[A](
        scopeId: Int,
        params: List[Symbol]
    )(body: => A): A =
        val saved = canonicalParamTerms
        val entries = params.zipWithIndex.flatMap:
            (param, index) =>
                val symbol = canonicalRowSymbol(scopeId, index, callbackParamType(param))
                val canonical = Ref(symbol)
                val aliases = lambdaParamAliases.getOrElse(param, Nil)
                (param :: aliases).map(_ -> canonical)
        canonicalParamTerms = saved ++ entries
        try
            body
        finally
            canonicalParamTerms = saved

    def withCallbackParamCanonical[A](
        param: Symbol,
        canonical: Term
    )(body: => A): A =
        val saved = canonicalParamTerms
        val aliases = lambdaParamAliases.getOrElse(param, Nil)
        canonicalParamTerms = saved ++ (param :: aliases).map(_ -> canonical)
        try
            body
        finally
            canonicalParamTerms = saved

    private def fieldSelectTerm(receiver: Term, name: String): Option[Term] =
        try
            val tpe = receiver.tpe.widen.dealias.simplified
            val caseField = tpe.typeSymbol.caseFields.find(_.name == name)
            caseField.map(symbol => Select(receiver, symbol))
        catch
            case _: Throwable =>
                None

    private def nullableSelectField(term: Term): Option[(Term, String)] =
        decomposeCall(term).flatMap: call =>
            if call.name == "selectDynamic" then
                val isNullableReceiver = call.receiver.exists: receiver =>
                    val ownerName = call.symbol.owner.fullName
                    ownerName.startsWith("sqala.static.dsl.table.Nullable") ||
                        receiver.tpe.widen.dealias.typeSymbol.name == "Nullable"
                if isNullableReceiver then
                    val fieldName = call.argLists.headOption.flatMap(_.headOption).collect:
                        case Literal(StringConstant(name)) =>
                            name
                    for
                        name <- fieldName
                        receiver <- call.receiver
                        base <- nullableBase(receiver)
                    yield (base, name)
                else None
            else None

    def canonicalizeTerm(term: Term): Term =
        val mapper = new quotes.reflect.TreeMap:
            private def isOptionType(tpe: TypeRepr): Boolean =
                try
                    tpe.widen.dealias <:< TypeRepr.of[Option[Any]]
                catch
                    case _: Throwable =>
                        false

            override def transformTerm(tree: Term)(owner: Symbol): Term =
                tree match
                    case Inlined(_, _, inner) =>
                        transformTerm(inner)(owner)
                    case Typed(inner, _) =>
                        transformTerm(inner)(owner)
                    case Block(Nil, inner) =>
                        transformTerm(inner)(owner)
                    case Apply(TypeApply(Select(inner, name), _), _)
                        if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                        transformTerm(inner)(owner)
                    case Apply(Select(inner, name), _)
                        if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                        transformTerm(inner)(owner)
                    case TypeApply(Select(inner, name), _)
                        if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                        transformTerm(inner)(owner)
                    case ident: Ident if canonicalParamTerms.contains(ident.symbol) =>
                        canonicalParamTerms(ident.symbol)
                    case _ =>
                        val optionTransform =
                            decomposeCall(tree).flatMap: call =>
                                call.receiver.flatMap: receiver =>
                                    if !isOptionType(receiver.tpe) then None
                                    else if call.name == "flatten" then
                                        Some(transformTerm(receiver)(owner))
                                    else if call.name == "map" || call.name == "flatMap" then
                                        val canonicalReceiver = transformTerm(receiver)(owner)
                                        if isOptionType(canonicalReceiver.tpe) then None
                                        else
                                            call.argLists.flatten.iterator
                                                .flatMap(extractLambdaInfo)
                                                .nextOption()
                                                .flatMap:
                                                    case (params, body, _) if params.nonEmpty =>
                                                        val param = params.head
                                                        val saved = canonicalParamTerms
                                                        val aliases = lambdaParamAliases.getOrElse(param, Nil)
                                                        canonicalParamTerms = saved ++
                                                            (param :: aliases).map(_ -> canonicalReceiver)
                                                        try
                                                            Some(transformTerm(body)(owner))
                                                        finally
                                                            canonicalParamTerms = saved
                                                    case _ =>
                                                        None
                                    else None
                        optionTransform.getOrElse:
                            nullableSelectField(tree) match
                                case Some((base, fieldName)) =>
                                    val transformedBase = transformTerm(base)(owner)
                                    fieldSelectTerm(transformedBase, fieldName)
                                        .getOrElse(tree)
                                case None =>
                                    super.transformTerm(tree)(owner)
        mapper.transformTerm(term)(Symbol.spliceOwner)

    private def unwrapCompareTerm(term: Term): Term =
        term match
            case Inlined(_, _, inner) =>
                unwrapCompareTerm(inner)
            case Typed(inner, _) =>
                unwrapCompareTerm(inner)
            case Block(Nil, inner) =>
                unwrapCompareTerm(inner)
            case Apply(TypeApply(Select(inner, name), _), _)
                if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                unwrapCompareTerm(inner)
            case Apply(Select(inner, name), _)
                if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                unwrapCompareTerm(inner)
            case TypeApply(Select(inner, name), _)
                if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                unwrapCompareTerm(inner)
            case _ =>
                term

    private def sameConstant(left: Constant, right: Constant): Boolean =
        (left, right) match
            case (IntConstant(a), IntConstant(b)) =>
                a == b
            case (LongConstant(a), LongConstant(b)) =>
                a == b
            case (FloatConstant(a), FloatConstant(b)) =>
                a == b
            case (DoubleConstant(a), DoubleConstant(b)) =>
                a == b
            case (BooleanConstant(a), BooleanConstant(b)) =>
                a == b
            case (StringConstant(a), StringConstant(b)) =>
                a == b
            case (CharConstant(a), CharConstant(b)) =>
                a == b
            case (ByteConstant(a), ByteConstant(b)) =>
                a == b
            case (ShortConstant(a), ShortConstant(b)) =>
                a == b
            case (UnitConstant(), UnitConstant()) =>
                true
            case (NullConstant(), NullConstant()) =>
                true
            case (ClassOfConstant(a), ClassOfConstant(b)) =>
                a =:= b
            case _ =>
                false

    private def samePattern(left: Tree, right: Tree): Boolean =
        (unwrapComparePattern(left), unwrapComparePattern(right)) match
            case (Wildcard(), Wildcard()) =>
                true
            case (Bind(name1, body1), Bind(name2, body2)) =>
                name1 == name2 && samePattern(body1, body2)
            case (Alternatives(cases1), Alternatives(cases2)) =>
                cases1.length == cases2.length &&
                    cases1.zip(cases2).forall((a, b) => samePattern(a, b))
            case (Typed(inner1, _), Typed(inner2, _)) =>
                samePattern(inner1, inner2)
            case (leftTree, rightTree) =>
                (leftTree, rightTree) match
                    case (leftTerm: Term, rightTerm: Term) =>
                        sameScalaTree(leftTerm, rightTerm)
                    case _ =>
                        false

    private def unwrapComparePattern(tree: Tree): Tree =
        tree match
            case Typed(inner, _) =>
                unwrapComparePattern(inner)
            case _ =>
                tree

    private def sameStatements(left: List[Statement], right: List[Statement]): Boolean =
        left.length == right.length && left.zip(right).forall:
            (l, r) =>
                (l, r) match
                    case (ValDef(_, tpt1, rhs1), ValDef(_, tpt2, rhs2)) =>
                        tpt1.tpe =:= tpt2.tpe &&
                            ((rhs1, rhs2) match
                                case (Some(a), Some(b)) =>
                                    sameScalaTree(a, b)
                                case (None, None) =>
                                    true
                                case _ =>
                                    false)
                    case _ =>
                        false

    def sameScalaTree(left: Term, right: Term): Boolean =
        val a = unwrapCompareTerm(left)
        val b = unwrapCompareTerm(right)
        (a, b) match
            case (Literal(c1), Literal(c2)) =>
                sameConstant(c1, c2)
            case (Ident(name1), Ident(name2)) =>
                if a.symbol.exists && b.symbol.exists then a.symbol == b.symbol
                else name1 == name2
            case (Select(qual1, name1), Select(qual2, name2)) =>
                name1 == name2 && sameScalaTree(qual1, qual2)
            case (Apply(fun1, args1), Apply(fun2, args2)) =>
                sameScalaTree(fun1, fun2) &&
                    args1.length == args2.length &&
                    args1.zip(args2).forall((x, y) => sameScalaTree(x, y))
            case (TypeApply(fun1, _), TypeApply(fun2, _)) =>
                sameScalaTree(fun1, fun2)
            case (NamedArg(name1, value1), NamedArg(name2, value2)) =>
                name1 == name2 && sameScalaTree(value1, value2)
            case (Block(stats1, expr1), Block(stats2, expr2)) =>
                sameStatements(stats1, stats2) && sameScalaTree(expr1, expr2)
            case (If(cond1, then1, else1), If(cond2, then2, else2)) =>
                sameScalaTree(cond1, cond2) &&
                    sameScalaTree(then1, then2) &&
                    sameScalaTree(else1, else2)
            case (Match(selector1, cases1), Match(selector2, cases2)) =>
                sameScalaTree(selector1, selector2) &&
                    cases1.length == cases2.length &&
                    cases1.zip(cases2).forall:
                        (c1, c2) =>
                            samePattern(c1.pattern, c2.pattern) &&
                                ((c1.guard, c2.guard) match
                                    case (Some(g1), Some(g2)) =>
                                        sameScalaTree(g1, g2)
                                    case (None, None) =>
                                        true
                                    case _ =>
                                        false) &&
                                sameScalaTree(c1.rhs, c2.rhs)
            case (This(name1), This(name2)) =>
                name1 == name2
            case (Super(qual1, mix1), Super(qual2, mix2)) =>
                sameScalaTree(qual1, qual2) && mix1 == mix2
            case (New(tpt1), New(tpt2)) =>
                tpt1.tpe =:= tpt2.tpe
            case (Repeated(elems1, _), Repeated(elems2, _)) =>
                elems1.length == elems2.length &&
                    elems1.zip(elems2).forall((x, y) => sameScalaTree(x, y))
            case (Typed(inner1, _), Typed(inner2, _)) =>
                sameScalaTree(inner1, inner2)
            case (Assign(lhs1, rhs1), Assign(lhs2, rhs2)) =>
                sameScalaTree(lhs1, lhs2) && sameScalaTree(rhs1, rhs2)
            case (Return(expr1, _), Return(expr2, _)) =>
                sameScalaTree(expr1, expr2)
            case _ =>
                false

    def originOf(term: Term): ExprOrigin =
        val pos =
            try
                term.pos
            catch
                case _: Throwable =>
                    Position.ofMacroExpansion
        val normalized = canonicalizeTerm(dereference(term))
        ExprOrigin(term, normalized, pos, reportPos = inlineCallSiteForPosition(pos))

    def displayTextOfTerm(term: Term): String =
        try
            term.show.linesIterator
                .map(_.trim)
                .filter(_.nonEmpty)
                .mkString(" ")
        catch
            case _: Throwable =>
                ""

    def originWithTermDisplay(term: Term): ExprOrigin =
        val origin = originOf(term)
        val display = displayTextOfTerm(origin.rawTerm)
        if display.nonEmpty then origin.copy(displayText = Some(display)) else origin

    def originWithDisplay(origin: ExprOrigin, display: String): ExprOrigin =
        val normalized = display.replaceAll("\\s+", " ").trim
        if normalized.nonEmpty then origin.copy(displayText = Some(normalized))
        else origin

    def hasSourcePosition(pos: Position): Boolean =
        try
            pos != null && pos.sourceFile != null && pos.start >= 0
        catch
            case _: Throwable =>
                false

    def formatOrigin(origin: ExprOrigin): String =
        val code =
            origin.displayText
                .map(_.replaceAll("\\s+", " ").trim)
                .filter(_.nonEmpty)
                .getOrElse:
                    try
                        val fromPos =
                            val pos = origin.pos
                            if pos != null && pos.sourceFile != null && pos.start >= 0 then
                                pos.sourceCode
                            else None
                        fromPos
                            .map(_.trim)
                            .filter(_.nonEmpty)
                            .getOrElse:
                                origin.rawTerm.show.linesIterator
                                    .map(_.trim)
                                    .filter(_.nonEmpty)
                                    .mkString(" ")
                    catch
                        case _: Throwable =>
                            try
                                origin.rawTerm.show.linesIterator
                                .map(_.trim)
                                .filter(_.nonEmpty)
                                .mkString(" ")
                            catch
                                case _: Throwable =>
                                    ""
        val normalized = code.replaceAll("\\s+", " ").trim
        if normalized.nonEmpty then s"(near `$normalized`)" else ""

    private def safePosition(pos: Position): Position =
        try
            if pos != null && pos.sourceFile != null && pos.start >= 0 then pos
            else Position.ofMacroExpansion
        catch
            case _: Throwable =>
                Position.ofMacroExpansion

    def validateSimpleClause(
        compiled: CompiledExpr,
        queryMetadata: ExpressionMetadata
    ): Unit =
        if hasAgg(compiled.kind) then
            val site = findKindSite(compiled, kind => hasAgg(kind)).getOrElse(compiled)
            semanticError(
                queryMetadata.operation,
                s"Aggregate functions are not allowed in `${queryMetadata.operation}`.",
                site.origin
            )
        else if hasWindow(compiled.kind) then
            val site = findKindSite(compiled, kind => hasWindow(kind)).getOrElse(compiled)
            semanticError(
                queryMetadata.operation,
                s"Window functions are not allowed in `${queryMetadata.operation}`.",
                site.origin
            )
        else if hasUngroupedColumn(compiled.kind) then
            val site = findKindSite(compiled, kind => hasUngroupedColumn(kind)).getOrElse(compiled)
            semanticError(
                queryMetadata.operation,
                s"Ungrouped column references are not allowed in `${queryMetadata.operation}`.",
                site.origin
            )

    def constantIntValue(term: Term): Option[Int] =
        val stripped =
            try
                dereference(term)
            catch
                case _: Throwable =>
                    term
        stripped match
            case Literal(IntConstant(value)) =>
                Some(value)
            case Literal(LongConstant(value)) =>
                if value >= Int.MinValue && value <= Int.MaxValue then Some(value.toInt)
                else if value < 0 then Some(Int.MinValue)
                else None
            case Apply(Select(inner, "unary_-"), Nil) =>
                constantIntValue(inner).map(-_)
            case Apply(Select(inner, "unary_+"), Nil) =>
                constantIntValue(inner)
            case _ =>
                None

    def constantNumericValue(term: Term): Option[BigDecimal] =
        val stripped =
            try
                dereference(term)
            catch
                case _: Throwable =>
                    term

        def factoryNames(current: Term): List[String] =
            val callNames = decomposeCall(current).toList.flatMap: call =>
                List(call.symbol.fullName, call.symbol.owner.fullName).map(_.stripSuffix("$")) ++
                    call.receiver.toList.flatMap: receiver =>
                        List(
                            receiver.symbol.fullName,
                            receiver.tpe.widen.dealias.typeSymbol.fullName
                        ).map(_.stripSuffix("$"))
            callNames

        def optionArgument(current: Term): Option[Term] =
            optionLiftArgument(current).orElse:
                val names = factoryNames(current)
                if names.exists(name => name == "scala.Option" || name == "scala.Some") then
                    decomposeCall(current).flatMap: call =>
                        if call.name == "apply" then
                            call.argLists.flatten match
                                case List(argument) =>
                                    Some(argument)
                                case _ =>
                                    None
                        else None
                else
                    current match
                        case Apply(Select(New(tpt), "<init>"), List(argument))
                            if tpt.tpe.widen.dealias.typeSymbol.fullName == "scala.Some" =>
                            Some(argument)
                        case _ =>
                            None

        def bigDecimalArgument(current: Term): Option[Term] =
            val names = factoryNames(current)
            val isBigDecimal =
                names.exists(name =>
                    name == "scala.math.BigDecimal" ||
                        name == "scala.BigDecimal" ||
                        name == "java.math.BigDecimal"
                )
            if isBigDecimal then
                decomposeCall(current).flatMap: call =>
                    if call.name == "apply" || call.name == "<init>" then
                        call.argLists.flatten match
                            case List(argument) =>
                                Some(argument)
                            case _ =>
                                None
                    else None
            else
                current match
                    case Apply(Select(New(tpt), "<init>"), List(argument))
                        if tpt.tpe.widen.dealias.typeSymbol.fullName == "java.math.BigDecimal" =>
                        Some(argument)
                    case _ =>
                        None

        def convert(argument: Term): Option[BigDecimal] =
            constantNumericValue(argument).orElse:
                strip(argument) match
                    case Literal(StringConstant(value)) =>
                        try
                            Some(BigDecimal(value))
                        catch
                            case _: Throwable =>
                                None
                    case _ =>
                        None

        stripped match
            case Literal(IntConstant(value)) =>
                Some(BigDecimal(value))
            case Literal(LongConstant(value)) =>
                Some(BigDecimal(value))
            case Literal(FloatConstant(value)) if java.lang.Float.isFinite(value) =>
                Some(BigDecimal(java.lang.Float.toString(value)))
            case Literal(DoubleConstant(value)) if java.lang.Double.isFinite(value) =>
                Some(BigDecimal(java.lang.Double.toString(value)))
            case Apply(Select(inner, "unary_-"), Nil) =>
                constantNumericValue(inner).map(value => -value)
            case Apply(Select(inner, "unary_+"), Nil) =>
                constantNumericValue(inner)
            case _ =>
                optionArgument(stripped).flatMap(constantNumericValue).orElse:
                    bigDecimalArgument(stripped).flatMap(convert)

    private def formatDiagnostic(message: String, origin: ExprOrigin): String =
        val detail = formatOrigin(origin)
        val base = message.stripSuffix(".")
        if detail.isEmpty then s"$base."
        else s"$base $detail."

    def semanticError(
        operation: String,
        message: String,
        origin: ExprOrigin
    ): Nothing =
        val _ = operation
        report.errorAndAbort(
            formatDiagnostic(message, origin),
            safePosition(origin.reportPos.getOrElse(origin.pos))
        )

    def semanticWarning(
        message: String,
        origin: ExprOrigin
    ): Unit =
        report.warning(
            formatDiagnostic(message, origin),
            safePosition(origin.reportPos.getOrElse(origin.pos))
        )

    def flatKinds(kind: ExprKind): List[ExprKind] =
        kind match
            case ExprKind.Composite(inner) =>
                inner.flatMap(flatKinds)
            case other =>
                List(other)

    def combineKind(kinds: List[ExprKind]): ExprKind =
        val flattened = kinds.flatMap(flatKinds).foldLeft(List.empty[ExprKind]):
            (acc, kind) =>
                if acc.contains(kind) then acc else acc :+ kind
        ExprKind.Composite(flattened)

    def combineKind(head: ExprKind, tail: ExprKind*): ExprKind =
        combineKind(head :: tail.toList)

    def hasAggKinds(kinds: List[ExprKind]): Boolean =
        kinds.exists:
            case ExprKind.Agg(_) =>
                true
            case ExprKind.Window(inner) =>
                hasAggKinds(inner)
            case _ =>
                false

    def hasWindowKinds(kinds: List[ExprKind]): Boolean =
        kinds.exists:
            case ExprKind.Window(_) =>
                true
            case _ =>
                false

    def hasColumnKinds(kinds: List[ExprKind]): Boolean =
        kinds.exists:
            case ExprKind.Column(_) =>
                true
            case ExprKind.Window(inner) =>
                hasColumnKinds(inner)
            case _ =>
                false

    def hasColumnAtLevelKinds(kinds: List[ExprKind], level: Int): Boolean =
        kinds.exists:
            case ExprKind.Column(columnLevel) =>
                columnLevel == level
            case ExprKind.Window(inner) =>
                hasColumnAtLevelKinds(inner, level)
            case _ =>
                false

    def columnLevelsKinds(kinds: List[ExprKind]): Set[Int] =
        kinds.foldLeft(Set.empty[Int]):
            case (levels, ExprKind.Column(columnLevel)) =>
                levels + columnLevel
            case (levels, ExprKind.Window(inner)) =>
                levels ++ columnLevelsKinds(inner)
            case (levels, _) =>
                levels

    def hasUngroupedKinds(kinds: List[ExprKind]): Boolean =
        kinds.exists:
            case ExprKind.UngroupedColumn(_) =>
                true
            case ExprKind.Window(inner) =>
                hasUngroupedKinds(inner)
            case _ =>
                false

    def hasDistinctKinds(kinds: List[ExprKind]): Boolean =
        kinds.exists:
            case ExprKind.Distinct(_) =>
                true
            case ExprKind.Window(inner) =>
                hasDistinctKinds(inner)
            case _ =>
                false

    def hasAgg(kind: ExprKind): Boolean =
        hasAggKinds(flatKinds(kind))
    def hasWindow(kind: ExprKind): Boolean =
        hasWindowKinds(flatKinds(kind))
    def hasColumn(kind: ExprKind): Boolean =
        hasColumnKinds(flatKinds(kind))
    def hasColumnAtLevel(kind: ExprKind, level: Int): Boolean =
        hasColumnAtLevelKinds(flatKinds(kind), level)
    def columnLevels(kind: ExprKind): Set[Int] =
        columnLevelsKinds(flatKinds(kind))
    def hasUngroupedColumn(kind: ExprKind): Boolean =
        hasUngroupedKinds(flatKinds(kind))
    def hasDistinct(kind: ExprKind): Boolean =
        hasDistinctKinds(flatKinds(kind))
    def isBareValue(kind: ExprKind): Boolean =
        kind == ExprKind.Value
    def hasVariableKind(kind: ExprKind): Boolean =
        flatKinds(kind).exists(_ != ExprKind.Value)

    def hasOuterColumnKind(kind: ExprKind, level: Int): Boolean =
        def loop(current: ExprKind): Boolean =
            current match
                case ExprKind.Column(columnLevel) =>
                    columnLevel < level
                case ExprKind.UngroupedColumn(columnLevel) =>
                    columnLevel < level
                case ExprKind.Distinct(columnLevel) =>
                    columnLevel < level
                case ExprKind.Agg(inner) =>
                    inner.exists(loop)
                case ExprKind.Window(inner) =>
                    inner.exists(loop)
                case ExprKind.Grouped(inner) =>
                    inner.exists(loop)
                case ExprKind.Composite(inner) =>
                    inner.exists(loop)
                case ExprKind.Value =>
                    false
        loop(kind)

    def aggNestedKinds(kinds: List[ExprKind]): Boolean =
        kinds.exists:
            case ExprKind.Agg(inner) =>
                hasAggKinds(inner)
            case ExprKind.Window(inner) =>
                aggNestedKinds(inner)
            case ExprKind.Grouped(inner) =>
                aggNestedKinds(inner)
            case ExprKind.Composite(inner) =>
                aggNestedKinds(inner)
            case _ =>
                false

    def aggNested(kind: ExprKind): Boolean =
        aggNestedKinds(flatKinds(kind))

    def excludeCurrentLevelColumn(
        kinds: List[ExprKind],
        level: Int
    ): List[ExprKind] =
        kinds.flatMap:
            case ExprKind.Value =>
                Nil
            case column @ ExprKind.Column(columnLevel) =>
                if columnLevel == level then Nil else List(column)
            case column @ ExprKind.UngroupedColumn(columnLevel) =>
                if columnLevel == level then Nil else List(column)
            case ExprKind.Agg(inner) =>
                val remaining = excludeCurrentLevelColumn(inner, level)
                if remaining.isEmpty then Nil else List(ExprKind.Agg(remaining))
            case ExprKind.Window(inner) =>
                excludeCurrentLevelColumn(inner, level)
            case ExprKind.Grouped(inner) =>
                val remaining = excludeCurrentLevelColumn(inner, level)
                if remaining.isEmpty then Nil else List(ExprKind.Grouped(remaining))
            case ExprKind.Distinct(columnLevel) =>
                if columnLevel == level then Nil else List(ExprKind.Distinct(columnLevel))
            case ExprKind.Composite(inner) =>
                excludeCurrentLevelColumn(inner, level)
        .distinct

    def excludeCurrentLevelKind(kind: ExprKind, level: Int): ExprKind =
        ExprKind.Composite(excludeCurrentLevelColumn(flatKinds(kind), level))

    def includeCurrentLevelColumn(
        kinds: List[ExprKind],
        level: Int
    ): List[ExprKind] =
        kinds.flatMap:
            case ExprKind.Value =>
                Nil
            case column @ ExprKind.Column(columnLevel) =>
                if columnLevel == level then List(column) else Nil
            case column @ ExprKind.UngroupedColumn(columnLevel) =>
                if columnLevel == level then List(column) else Nil
            case ExprKind.Agg(inner) =>
                val remaining = includeCurrentLevelColumn(inner, level)
                if remaining.isEmpty then Nil else List(ExprKind.Agg(remaining))
            case ExprKind.Window(inner) =>
                val remaining = includeCurrentLevelColumn(inner, level)
                if remaining.isEmpty then Nil else List(ExprKind.Window(remaining))
            case ExprKind.Grouped(inner) =>
                val remaining = includeCurrentLevelColumn(inner, level)
                if remaining.isEmpty then Nil else List(ExprKind.Grouped(remaining))
            case ExprKind.Distinct(columnLevel) =>
                if columnLevel == level then List(ExprKind.Distinct(columnLevel)) else Nil
            case ExprKind.Composite(inner) =>
                includeCurrentLevelColumn(inner, level)
        .distinct

    private def isOuterOnlyAggregate(
        inner: List[ExprKind],
        level: Int
    ): Boolean =
        excludeCurrentLevelColumn(inner, level).nonEmpty &&
            includeCurrentLevelColumn(inner, level).isEmpty

    def hasLocalAggregateKinds(
        kinds: List[ExprKind],
        level: Int
    ): Boolean =
        kinds.exists:
            case ExprKind.Agg(inner) =>
                !isOuterOnlyAggregate(inner, level)
            case ExprKind.Window(inner) =>
                hasLocalAggregateKinds(inner, level)
            case _ =>
                false

    def externalizeScalarKind(kind: ExprKind): ExprKind =
        if hasAgg(kind) || hasWindow(kind) || hasDistinct(kind) then ExprKind.Value
        else kind

    def externalizeRow(
        row: RowTree[ScalarExpr]
    ): RowTree[ScalarExpr] =
        row.map: scalar =>
            scalar.copy(kind = externalizeScalarKind(scalar.kind))

    def externalizeEnv(
        env: Map[Symbol, RowTree[ScalarExpr]]
    ): Map[Symbol, RowTree[ScalarExpr]] =
        env.map((symbol, row) => symbol -> externalizeRow(row))

    def findKindSite(
        compiled: CompiledExpr,
        predicate: ExprKind => Boolean
    ): Option[CompiledExpr] =
        def matches(candidate: CompiledExpr): Boolean =
            predicate(candidate.kind)
        def loop(current: CompiledExpr): Option[CompiledExpr] =
            val fromChildren = current.children.iterator
                .filter(matches)
                .flatMap(loop)
                .nextOption()
            fromChildren.orElse(if matches(current) then Some(current) else None)
        if matches(compiled) then loop(compiled) else None

    def findKindSiteIn(
        compiled: List[CompiledExpr],
        predicate: ExprKind => Boolean
    ): Option[CompiledExpr] =
        compiled.iterator.flatMap(findKindSite(_, predicate)).nextOption()

    def flattenRow[A](row: RowTree[A]): List[A] =
        row match
            case RowTree.Leaf(value) =>
                List(value)
            case RowTree.Struct(fields) =>
                fields.flatMap((_, child) => flattenRow(child))
            case RowTree.TupleValue(elements) =>
                elements.flatMap(flattenRow)

    def shapeColumnCount(shape: RowTree[ColumnInfo]): Int =
        flattenRow(shape).size

    def fieldNameFromTerm(term: Term): Option[String] =
        try
            val stripped = dereference(term)
            stripped match
                case Select(_, name) =>
                    Some(name)
                case _ =>
                    decomposeCall(stripped).flatMap: call =>
                        if call.name == "selectDynamic" then
                            call.argLists.headOption.flatMap(_.headOption).collect:
                                case Literal(StringConstant(name)) =>
                                    name
                        else
                            call.argLists.iterator.flatten.iterator
                                .flatMap(fieldNameFromTerm)
                                .nextOption()
        catch
            case _: Throwable =>
                None

    def columnDisplayName(origin: ExprOrigin): String =
        fieldNameFromTerm(origin.normalizedTerm)
            .orElse(fieldNameFromTerm(origin.rawTerm))
            .getOrElse(origin.rawTerm.show.linesIterator.map(_.trim).filter(_.nonEmpty).mkString(" "))

    def columnGroupingMessage(origin: ExprOrigin): String =
        s"""Column "${columnDisplayName(origin)}" must appear in `groupBy` or be used in an aggregate function."""

    def markRowUngrouped(
        row: RowTree[ScalarExpr],
        level: Int
    ): RowTree[ScalarExpr] =
        def transformKind(kind: ExprKind): ExprKind =
            kind match
                case ExprKind.Column(columnLevel) if columnLevel == level =>
                    ExprKind.UngroupedColumn(columnLevel)
                case ExprKind.Composite(inner) =>
                    ExprKind.Composite(inner.map(transformKind))
                case ExprKind.Agg(inner) =>
                    ExprKind.Agg(inner.map(transformKind))
                case ExprKind.Window(inner) =>
                    ExprKind.Window(inner.map(transformKind))
                case ExprKind.Grouped(inner) =>
                    ExprKind.Grouped(inner.map(transformKind))
                case other =>
                    other
        row.map: scalar =>
            scalar.copy(kind = transformKind(scalar.kind))

    def replaceRowLeafKinds(
        row: RowTree[ScalarExpr],
        kind: ExprKind
    ): RowTree[ScalarExpr] =
        row.map(scalar => scalar.copy(kind = kind))

    def strip(term: Term): Term =
        term match
            case Inlined(_, _, inner) =>
                strip(inner)
            case Typed(inner, _) =>
                strip(inner)
            case Block(Nil, inner) =>
                strip(inner)
            case other =>
                other

    def decomposeCall(term: Term): Option[Call] =
        val resultType = term.tpe.widen
        def loop(
            current: Term,
            argLists: List[List[Term]],
            typeArgLists: List[List[TypeRepr]]
        ): Option[Call] =
            current match
                case Inlined(_, _, inner) =>
                    loop(inner, argLists, typeArgLists)
                case Typed(inner, _) =>
                    loop(inner, argLists, typeArgLists)
                case Apply(fun, args) =>
                    loop(fun, args :: argLists, typeArgLists)
                case TypeApply(fun, typeArgs) =>
                    loop(fun, argLists, typeArgs.map(_.tpe) :: typeArgLists)
                case select @ Select(qualifier, name) =>
                    Some(Call(
                        Some(qualifier),
                        select.symbol,
                        name,
                        argLists,
                        resultType,
                        typeArgLists.flatten
                    ))
                case ident @ Ident(name) =>
                    Some(Call(
                        None,
                        ident.symbol,
                        name,
                        argLists,
                        resultType,
                        typeArgLists.flatten
                    ))
                case _ =>
                    None
        loop(term, Nil, Nil)

    def isDslCall(call: Call): Boolean =
        call.symbol.exists && call.symbol.owner.fullName.startsWith("sqala.static.dsl")

    private def collectLambdaAliases(
        params: List[ValDef],
        body: Term
    ): Map[Symbol, List[Symbol]] =
        val paramByName = params.map(param => param.name -> param.symbol).toMap
        val localBinders = scala.collection.mutable.Set.empty[Symbol]
        val candidates = scala.collection.mutable.Set.empty[(Symbol, Symbol)]
        val traverser = new TreeTraverser:
            override def traverseTree(tree: Tree)(owner: Symbol): Unit =
                tree match
                    case vd: ValDef =>
                        localBinders += vd.symbol
                    case bd: Bind =>
                        localBinders += bd.symbol
                    case id: Ident =>
                        paramByName.get(id.name).foreach: target =>
                            val symbol = id.symbol
                            if symbol != Symbol.noSymbol && symbol != target then
                                candidates += (symbol -> target)
                    case _ =>
                traverseTreeChildren(tree)(owner)
        traverser.traverseTree(body)(Symbol.spliceOwner)
        candidates.iterator
            .filterNot((alias, _) => localBinders.contains(alias))
            .toList
            .groupMap(_._2)(_._1)

    private def extractLambdaInfo(
        term: Term
    ): Option[(List[Symbol], Term, Position)] =
        val stripped = strip(term)
        stripped match
            case block: Block =>
                Lambda.unapply(block).map:
                    case (params, body) =>
                        val aliases = collectLambdaAliases(params, body)
                        aliases.foreach: (target, symbols) =>
                            lambdaParamAliases = lambdaParamAliases.updated(target, symbols)
                        val pos =
                            try
                                stripped.pos
                            catch
                                case _: Throwable =>
                                    Position.ofMacroExpansion
                        (params.map(_.symbol), body, pos)
            case _ =>
                None

    def extractLambda(term: Term): Option[(List[Symbol], Term)] =
        extractLambdaInfo(term).map((params, body, _) => (params, body))

    private var lastCallbackPosition: Position = Position.ofMacroExpansion

    def findLambda(call: Call): (List[Symbol], Term) =
        val (params, body, pos) = call.argLists.flatten.iterator
            .flatMap(extractLambdaInfo)
            .nextOption()
            .getOrElse(queryError(s"expects a function callback for `${call.name}`"))
        lastCallbackPosition = pos
        (params, body)

    def validateCallbackArity(expectedArity: Int, params: List[Symbol]): Unit =
        if expectedArity > 1 then
            params match
                case List(param) if param.flags.is(Flags.Synthetic) =>
                    ()
                case list if list.length == expectedArity =>
                    ()
                case _ =>
                    report.errorAndAbort(
                        s"Wrong number of parameters, expected: $expectedArity",
                        lastCallbackPosition
                    )
        else if params.length != 1 then
            report.errorAndAbort(
                s"Wrong number of parameters, expected: 1",
                lastCallbackPosition
            )

    def constantBoolean(term: Term): Option[Boolean] =
        strip(term) match
            case Literal(BooleanConstant(value)) =>
                Some(value)
            case _ =>
                None

    def dereference(term: Term): Term =
        def unwrap(current: Term): Term =
            current match
                case Typed(inner, _) =>
                    unwrap(inner)
                case Apply(TypeApply(Select(inner, name), _), _)
                    if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                    unwrap(inner)
                case Apply(Select(inner, name), _)
                    if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                    unwrap(inner)
                case TypeApply(Select(inner, name), _)
                    if name == "asInstanceOf" || name == "$asInstanceOf$" =>
                    unwrap(inner)
                case Inlined(_, _, inner) =>
                    unwrap(inner)
                case Block(Nil, inner) =>
                    unwrap(inner)
                case other =>
                    other
        unwrap(normalizeTerm(term, Map.empty))

    private def preservesInlineCall(term: Term): Boolean =
        decomposeCall(term).exists: call =>
            val ownerName =
                if call.symbol.exists then call.symbol.owner.fullName else ""
            ownerName.startsWith("scala.NamedTuple") ||
                ownerName.startsWith("scala.Tuple") ||
                ownerName.startsWith("scala.runtime.Tuples") ||
                (ownerName.startsWith("sqala.static.dsl.table.Nullable") && call.name == "selectDynamic")

    private def isCompilerExpandedInlineCall(term: Term): Boolean =
        decomposeCall(term).exists: call =>
            call.symbol.exists &&
                call.symbol.flags.is(Flags.Inline) &&
                !call.symbol.flags.is(Flags.Macro) &&
                !preservesInlineCall(term)

    private def rawInlineDefinition(term: Term): Option[(Call, DefDef)] =
        term match
            case _: Apply | _: TypeApply | _: Select | _: Ident =>
                decomposeCall(term).flatMap: call =>
                    if !call.symbol.exists then None
                    else
                        val flags = call.symbol.flags
                        if flags.is(Flags.Inline) && !flags.is(Flags.Macro) &&
                            !preservesInlineCall(term)
                        then
                            call.symbol.tree match
                                case ddef: DefDef if ddef.rhs.isDefined =>
                                    Some((call, ddef))
                                case _ =>
                                    None
                        else None
            case _ =>
                None

    private def expandRawInlineCall(
        call: Call,
        definition: DefDef,
        locals: Map[Symbol, Term],
        localNames: Map[String, Term],
        callSite: Position
    ): Term =
        val parameterBindings = definition.termParamss
            .map(_.params)
            .zipAll(call.argLists, Nil, Nil)
            .flatMap:
                (params, arguments) =>
                    params.zip(arguments)
        val bindings = parameterBindings.map:
            (param, argument) =>
                param.symbol -> argument
        val nameBindings = parameterBindings.map:
            (param, argument) =>
                param.name -> argument
        definition.rhs match
            case Some(body) =>
                normalizeTerm(
                    body,
                    locals ++ bindings.toMap,
                    localNames ++ nameBindings.toMap,
                    Some(callSite)
                )
            case None =>
                queryError(s"could not expand inline method `${call.name}`")

    def normalizeValueType(tpe: TypeRepr): TypeRepr =
        val widened = tpe.widen.dealias.simplified
        widened match
            case OrType(left, right) =>
                val leftType = normalizeValueType(left)
                val rightType = normalizeValueType(right)
                if leftType =:= rightType then leftType
                else if leftType <:< rightType then rightType
                else if rightType <:< leftType then leftType
                else widened
            case _ =>
                widened

    def normalizeSqlType(tpe: TypeRepr): TypeRepr =
        val normalized = normalizeValueType(tpe)
        if namedTupleInfo(normalized).isDefined then
            normalized
        else
            normalized match
                case AppliedType(constructor, List(argument))
                    if constructor.typeSymbol.fullName == "scala.Some" =>
                    val optionConstructor =
                        TypeRepr.of[Option[Any]] match
                            case AppliedType(optionConstructor, _) =>
                                optionConstructor
                            case _ =>
                                constructor
                    AppliedType(optionConstructor, List(normalizeSqlType(argument)))
                case AppliedType(constructor, arguments)
                    if constructor.typeSymbol.fullName.startsWith("scala.Tuple") ||
                        constructor.typeSymbol.name == "*:" =>
                    val normalizedArguments = arguments.map(normalizeSqlType)
                    if normalizedArguments.zip(arguments).exists((left, right) => !(left =:= right)) then
                        AppliedType(constructor, normalizedArguments)
                    else normalized
                case _ =>
                    normalized

    private def normalizeBindingDefinitions(
        definitions: List[ValDef],
        locals: Map[Symbol, Term],
        localNames: Map[String, Term],
        inlineCallSite: Option[Position]
    ): (Map[Symbol, Term], Map[String, Term]) =
        var localMap = locals
        var nameMap = localNames
        definitions.foreach: vd =>
            vd.rhs.foreach: rhs =>
                val normalizedRhs = normalizeTerm(rhs, localMap, nameMap, inlineCallSite)
                localMap = localMap + (vd.symbol -> normalizedRhs)
                nameMap = nameMap + (vd.symbol.name -> normalizedRhs)
        (localMap, nameMap)

    private def normalizeInlinedTerms(
        bindings: List[Definition],
        body: Term,
        locals: Map[Symbol, Term],
        localNames: Map[String, Term],
        bindingInlineCallSite: Option[Position],
        bodyInlineCallSite: Option[Position]
    ): Term =
        val definitions = bindings.collect:
            case vd: ValDef =>
                vd
        val (localMap, nameMap) =
            normalizeBindingDefinitions(definitions, locals, localNames, bindingInlineCallSite)
        normalizeTerm(body, localMap, nameMap, bodyInlineCallSite)

    def normalizeTerm(
        term: Term,
        locals: Map[Symbol, Term],
        localNames: Map[String, Term] = Map.empty,
        enclosingInlineCallSite: Option[Position] = None
    ): Term =
        val mapper = new quotes.reflect.TreeMap:
            override def transformTerm(tree: Term)(owner: Symbol): Term =
                val existingSite = Option(inlineCallSiteByTerm.get(tree))
                val transformed =
                    tree match
                        case Inlined(Some(call: Term), _, _) if preservesInlineCall(call) =>
                            normalizeTerm(call, locals, localNames, enclosingInlineCallSite)
                        case Inlined(Some(call: Term), bindings, body)
                            if isCompilerExpandedInlineCall(call) =>
                            val callSite = call.pos
                            val normalized = normalizeInlinedTerms(
                                bindings,
                                body,
                                locals,
                                localNames,
                                enclosingInlineCallSite,
                                Some(callSite)
                            )
                            if hasSourcePosition(callSite) then
                                inlineCallSiteByTerm.put(normalized, callSite)
                            normalized
                        case _ =>
                            rawInlineDefinition(tree) match
                                case Some((call, definition)) =>
                                    val callSite = enclosingInlineCallSite.getOrElse(tree.pos)
                                    val expanded = expandRawInlineCall(
                                        call,
                                        definition,
                                        locals,
                                        localNames,
                                        callSite
                                    )
                                    if hasSourcePosition(callSite) then
                                        inlineCallSiteByTerm.put(expanded, callSite)
                                    expanded
                                case None =>
                                    tree match
                                        case Inlined(_, bindings, body) =>
                                            normalizeInlinedTerms(
                                                bindings,
                                                body,
                                                locals,
                                                localNames,
                                                enclosingInlineCallSite,
                                                enclosingInlineCallSite
                                            )
                                        case Block(stats, expr) if stats.forall(isRemovableStatement) =>
                                            val definitions = stats.collect:
                                                case vd: ValDef =>
                                                    vd
                                            val (localMap, nameMap) =
                                                normalizeBindingDefinitions(
                                                    definitions,
                                                    locals,
                                                    localNames,
                                                    enclosingInlineCallSite
                                                )
                                            normalizeTerm(
                                                expr,
                                                localMap,
                                                nameMap,
                                                enclosingInlineCallSite
                                            )
                                        case ident: Ident =>
                                            locals.get(ident.symbol) match
                                                case Some(rhs) =>
                                                    normalizeTerm(
                                                        rhs,
                                                        locals - ident.symbol,
                                                        localNames - ident.name,
                                                        enclosingInlineCallSite
                                                    )
                                                case None if !ident.symbol.flags.is(Flags.Param) =>
                                                    localNames.get(ident.name) match
                                                        case Some(rhs) =>
                                                            normalizeTerm(
                                                                rhs,
                                                                locals - ident.symbol,
                                                                localNames - ident.name,
                                                                enclosingInlineCallSite
                                                            )
                                                        case None =>
                                                            super.transformTerm(tree)(owner)
                                                case None =>
                                                    super.transformTerm(tree)(owner)
                                        case _ =>
                                            super.transformTerm(tree)(owner)
                existingSite match
                    case Some(site) if hasSourcePosition(site) && (transformed ne tree) =>
                        inlineCallSiteByTerm.put(transformed, site)
                    case _ =>
                transformed
        mapper.transformTerm(term)(Symbol.spliceOwner)

    def queryRowType(tpe: TypeRepr): Option[TypeRepr] =
        val base = tpe.widen.dealias.baseType(queryClass)
        base match
            case AppliedType(_, List(rowType)) =>
                Some(rowType)
            case _ =>
                None

    def isQueryTerm(term: Term): Boolean =
        queryRowType(term.tpe).isDefined

    def tupleTypeElements(typeRepr: TypeRepr): Option[List[TypeRepr]] =
        val current = typeRepr.dealias
        current match
            case AppliedType(typeConstructor, List(head, tail)) if typeConstructor.typeSymbol.name == "*:" =>
                tupleTypeElements(tail).map(head :: _)
            case AppliedType(typeConstructor, arguments)
                if typeConstructor.typeSymbol.name.startsWith("Tuple") &&
                    typeConstructor.typeSymbol.name.drop(5).toIntOption.contains(arguments.length) =>
                Some(arguments)
            case _ if current =:= TypeRepr.of[EmptyTuple] =>
                Some(Nil)
            case _ =>
                None

    private def isRemovableStatement(statement: Statement): Boolean =
        statement match
            case _: ValDef | _: Import | _: Export =>
                true
            case _ =>
                false

    private def tupleLabel(labelType: TypeRepr): Option[String] =
        labelType.dealias match
            case ConstantType(StringConstant(value)) =>
                Some(value)
            case _ =>
                None

    def namedTupleInfo(typeRepr: TypeRepr): Option[(List[String], List[TypeRepr])] =
        typeRepr.dealias match
            case AppliedType(typeConstructor, List(namesType, valuesType))
                if typeConstructor.typeSymbol.name == "NamedTuple" =>
                for
                    labelTypes <- tupleTypeElements(namesType)
                    valueTypes <- tupleTypeElements(valuesType)
                    if labelTypes.length == valueTypes.length
                    labels <- sequence(labelTypes.map(tupleLabel))
                yield (labels, valueTypes)
            case _ =>
                None

    private def sequence[A](values: List[Option[A]]): Option[List[A]] =
        values.foldRight(Option(List.empty[A])): (value, rest) =>
            for
                head <- value
                tail <- rest
            yield head :: tail

    def isSqlTupleType(tpe: TypeRepr): Boolean =
        namedTupleInfo(tpe).isEmpty && tupleTypeElements(tpe).isDefined

    def nonSqlValueMessage(typeName: String, operation: String): String =
        s"Expression of type $typeName cannot be converted to a SQL value for `$operation`. " +
            "Hint: define a `CustomField` instance for this type to map it to a supported SQL type."

    def requireExpr(
        valueType: TypeRepr,
        operation: String,
        origin: Option[ExprOrigin] = None
    ): Unit =
        valueType.asType match
            case '[t] =>
                if Expr.summon[AsSqlExpr[t]].isEmpty then
                    val message = nonSqlValueMessage(Type.show[t], operation)
                    origin match
                        case Some(site) =>
                            semanticError(operation, message, site)
                        case None =>
                            queryError(message)

    def requireExprs(
        tupleType: TypeRepr,
        operation: String,
        origin: Option[ExprOrigin] = None
    ): Unit =
        tupleType.asType match
            case '[t] =>
                if Expr.summon[AsSqlExprs[t]].isEmpty then
                    val message =
                        s"Tuple expression of type ${Type.show[t]} cannot be converted to SQL values for `$operation`"
                    origin match
                        case Some(site) =>
                            semanticError(operation, message, site)
                        case None =>
                            queryError(message)

    def validateExpressionType(
        valueType: TypeRepr,
        operation: String,
        origin: Option[ExprOrigin] = None
    ): Unit =
        if isSqlTupleType(valueType) then requireExprs(valueType, operation, origin)
        else requireExpr(valueType, operation, origin)

    def bindParams(
        row: RowTree[ScalarExpr],
        params: List[Symbol]
    ): Map[Symbol, RowTree[ScalarExpr]] =
        val expectedArity = row match
            case RowTree.TupleValue(elements) if elements.length > 1 =>
                elements.length
            case _ =>
                1
        validateCallbackArity(expectedArity, params)
        row match
            case RowTree.TupleValue(elements) =>
                if params.length == 1 then
                    Map(params.head -> row)
                else
                    params.zip(elements).toMap
            case _ =>
                params match
                    case List(param) =>
                        Map(param -> row)
                    case _ =>
                        report.errorAndAbort(
                            "Wrong number of parameters, expected: 1",
                            lastCallbackPosition
                        )

    def combineJoinBindings(
        left: RowTree[ScalarExpr],
        right: RowTree[ScalarExpr]
    ): RowTree[ScalarExpr] =
        def pieces(row: RowTree[ScalarExpr]): List[RowTree[ScalarExpr]] =
            row match
                case RowTree.TupleValue(elements) =>
                    elements
                case other =>
                    List(other)
        RowTree.TupleValue(pieces(left) ++ pieces(right))

    def shapeToBinding(
        shape: RowTree[ColumnInfo],
        tableAlias: Expr[String],
        level: Int
    ): RowTree[ScalarExpr] =
        shape.map: column =>
            val ColumnInfo(alias, valueType) = column
            val expr: Expr[SqlExpr] =
                '{ SqlExpr.Column(Some($tableAlias), ${Expr(alias)}) }
            ScalarExpr(
                expr,
                valueType,
                kind = ExprKind.Column(level),
                columnName = Some(alias)
            )

    def joinBinding(
        left: RowTree[ScalarExpr],
        right: RowTree[ScalarExpr],
        joinType: SqlJoinType
    ): RowTree[ScalarExpr] =
        val effectiveLeft = joinType match
            case SqlJoinType.Right | SqlJoinType.Full =>
                optionalRow(left)
            case _ =>
                left
        val effectiveRight = joinType match
            case SqlJoinType.Left | SqlJoinType.Full =>
                optionalRow(right)
            case _ =>
                right
        combineJoinBindings(effectiveLeft, effectiveRight)

    private def tupleFieldIndex(name: String): Option[Int] =
        if name.startsWith("_") then name.drop(1).toIntOption.map(_ - 1)
        else None

    def optionalType(tpe: TypeRepr): TypeRepr =
        val normalized = normalizeValueType(tpe)
        val optionConstructor =
            TypeRepr.of[Option[Any]] match
                case AppliedType(constructor, _) =>
                    constructor
                case _ =>
                    queryError("could not resolve Option type")
        if normalized <:< TypeRepr.of[Option[Any]] then normalized
        else AppliedType(optionConstructor, List(normalized))

    def optionalRow(row: RowTree[ScalarExpr]): RowTree[ScalarExpr] =
        row.map: scalar =>
            scalar.copy(valueType = optionalType(scalar.valueType))

    protected def nullableBase(term: Term): Option[Term] =
        val stripped = dereference(term)
        decomposeCall(stripped).flatMap: call =>
            if call.name == "?" then call.argLists.headOption.flatMap(_.headOption)
            else Some(stripped)

    private def lookupRowField(
        row: RowTree[ScalarExpr],
        name: String
    ): Option[RowTree[ScalarExpr]] =
        row match
            case RowTree.Struct(fields) =>
                fields.find(_._1 == name).map(_._2)
            case RowTree.TupleValue(elements) =>
                tupleFieldIndex(name).flatMap(elements.lift)
            case _ =>
                None

    private def resolveNullableField(
        term: Term,
        env: Map[Symbol, RowTree[ScalarExpr]]
    ): Option[RowTree[ScalarExpr]] =
        decomposeCall(term).flatMap: call =>
            if call.name == "selectDynamic" && call.receiver.nonEmpty then
                val fieldName = call.argLists.headOption.flatMap(_.headOption).flatMap:
                    case Literal(StringConstant(name)) =>
                        Some(name)
                    case _ =>
                        None
                for
                    name <- fieldName
                    rowTerm <- nullableBase(call.receiver.get)
                    row <- resolveRow(rowTerm, env)
                    selected <- lookupRowField(row, name)
                yield optionalRow(selected)
            else None

    private def isRecognizeRowType(tpe: TypeRepr): Boolean =
        tpe.widen.dealias.typeSymbol.fullName == "sqala.static.dsl.table.RecognizeRow"

    private def resolveRecognizeDynamic(term: Term): Option[RowTree[ScalarExpr]] =
        decomposeCall(term).flatMap: call =>
            if call.name == "selectDynamic" &&
                call.receiver.exists(receiver => isRecognizeRowType(receiver.tpe))
            then
                val fieldName = call.argLists.headOption.flatMap(_.headOption).flatMap:
                    case Literal(StringConstant(name)) =>
                        Some(name)
                    case _ =>
                        None
                for
                    name <- fieldName
                    resolver <- activeRecognizeRowResolver
                yield resolver(name)
            else None

    def resolveRow(
        term: Term,
        env: Map[Symbol, RowTree[ScalarExpr]]
    ): Option[RowTree[ScalarExpr]] =
        val stripped = dereference(term)
        resolveRecognizeDynamic(stripped).orElse(resolveNullableField(stripped, env)).orElse:
            stripped match
                case Ident(name) =>
                    env.get(stripped.symbol).orElse(
                        env.collectFirst:
                            case (symbol, value) if symbol.name == name =>
                                value
                    )
                case Select(qualifier, name) =>
                    resolveRow(qualifier, env).flatMap(lookupRowField(_, name))
                case _ =>
                    decomposeCall(stripped).flatMap: call =>
                        if call.name == "selectDynamic" then
                            val fieldName = call.argLists.iterator.flatten.collectFirst:
                                case Literal(StringConstant(name)) =>
                                    name
                            for
                                receiver <- call.receiver
                                name <- fieldName
                                receiverRow <- resolveRow(receiver, env)
                                selected <- lookupRowField(receiverRow, name)
                            yield selected
                        else if call.name == "apply" &&
                            call.receiver.exists(receiver => symbolName(receiver) == "NamedTuple") &&
                            call.argLists.length >= 2
                        then
                            val rowTerm = call.argLists.head.head
                            val indexTerm = call.argLists(1).head
                            indexTerm match
                                case Literal(IntConstant(index)) =>
                                    resolveRow(rowTerm, env).flatMap:
                                        case RowTree.Struct(fields) =>
                                            fields.lift(index).map(_._2)
                                        case RowTree.TupleValue(elements) =>
                                            elements.lift(index)
                                        case _ =>
                                            None
                                case _ =>
                                    None
                        else
                            call.receiver.flatMap(receiver => resolveRow(receiver, env)).flatMap:
                                case RowTree.TupleValue(elements) =>
                                    if call.name == "apply" then
                                        call.argLists.headOption.flatMap(_.headOption).flatMap:
                                            case Literal(IntConstant(index)) =>
                                                elements.lift(index)
                                            case _ =>
                                                None
                                    else
                                        tupleFieldIndex(call.name).flatMap(elements.lift)
                                case _ =>
                                    None