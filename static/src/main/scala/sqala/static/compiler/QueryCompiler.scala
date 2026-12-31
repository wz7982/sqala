package sqala.static.compiler

import sqala.ast.expr.*
import sqala.ast.group.*
import sqala.ast.limit.*
import sqala.ast.order.SqlOrderingItem
import sqala.ast.quantifier.SqlQuantifier
import sqala.ast.statement.*
import sqala.ast.table.*
import sqala.metadata.AsSqlExprs
import sqala.static.dsl.statement.dml.{Delete, Insert, Update}
import sqala.static.dsl.statement.query.{Query, SelectQuery}
import sqala.util.NonEmptyList

import scala.annotation.publicInBinary
import scala.collection.mutable.ListBuffer
import scala.quoted.*

/**
 * Compiles the typed DSL query expression tree into quoted runtime AST
 * construction code.
 *
 * The query compiler is the main compilation flow. It coordinates table
 * source compilation, expression compilation, row metadata and result
 * projection, delegating the former two to [[TableCompiler]] and
 * [[ExprCompiler]].
 */
@publicInBinary
private[sqala] object QueryCompiler:
    /**
     * Compiles the given query expression to a query backed by the
     * runtime-constructed SQL AST, preserving its concrete query subtype.
     */
    @publicInBinary
    private[sqala] transparent inline def compile[T](inline query: Query[T]): Query[T] =
        ${ compileImpl[T]('query) }

    @publicInBinary
    private[sqala] def compileImpl[T: Type](query: Expr[Query[T]])(using Quotes): Expr[Query[T]] =
        new QueryCompilerImpl(summon[Quotes]).compile[T](query)

    /**
     * Compiles a query whose projection type is not needed at the call site.
     */
    @publicInBinary
    private[sqala] transparent inline def compileAny(inline query: Query[?]): Query[?] =
        ${ compileAnyImpl('query) }

    @publicInBinary
    private[sqala] def compileAnyImpl(query: Expr[Query[?]])(using Quotes): Expr[Query[?]] =
        new QueryCompilerImpl(summon[Quotes]).compileAny(query)

    /**
     * Compiles the given query into a terminal `COUNT(*)` query for the JDBC
     * layer.
     */
    @publicInBinary
    private[sqala] transparent inline def compileCount[T](inline query: Query[T]): SelectQuery[Long] =
        ${ compileCountImpl[T]('query) }

    @publicInBinary
    private[sqala] def compileCountImpl[T: Type](
        query: Expr[Query[T]]
    )(using Quotes): Expr[SelectQuery[Long]] =
        new QueryCompilerImpl(summon[Quotes]).compileCount[T](query)

    /**
     * Compiles the given query into a terminal `EXISTS` query for the JDBC
     * layer.
     */
    @publicInBinary
    private[sqala] transparent inline def compileExists[T](inline query: Query[T]): SelectQuery[Boolean] =
        ${ compileExistsImpl[T]('query) }

    @publicInBinary
    private[sqala] def compileExistsImpl[T: Type](
        query: Expr[Query[T]]
    )(using Quotes): Expr[SelectQuery[Boolean]] =
        new QueryCompilerImpl(summon[Quotes]).compileExists[T](query)

    /**
     * Compiles the given `INSERT` builder expression.
     */
    @publicInBinary
    private[sqala] transparent inline def compile[T](inline insert: Insert[T]): Insert[T] =
        ${ compileInsertImpl[T]('insert) }

    /**
     * Compiles the given `UPDATE` builder expression.
     */
    @publicInBinary
    private[sqala] transparent inline def compile[T <: Product](inline update: Update[T]): Update[T] =
        ${ compileUpdateImpl[T]('update) }

    /**
     * Compiles the given `DELETE` builder expression.
     */
    @publicInBinary
    private[sqala] transparent inline def compile[T <: Product](inline delete: Delete[T]): Delete[T] =
        ${ compileDeleteImpl[T]('delete) }

    private def compileInsertImpl[T: Type](
        insert: Expr[Insert[T]]
    )(using Quotes): Expr[Insert[T]] =
        val compiler = new QueryCompilerImpl(summon[Quotes])
        val statement = compiler.compileStatementAst(insert)
        '{ new Insert[T]($statement) }

    private def compileUpdateImpl[T <: Product: Type](
        update: Expr[Update[T]]
    )(using Quotes): Expr[Update[T]] =
        val compiler = new QueryCompilerImpl(summon[Quotes])
        val statement = compiler.compileStatementAst(update)
        '{ new Update[T]($statement) }

    private def compileDeleteImpl[T <: Product: Type](
        delete: Expr[Delete[T]]
    )(using Quotes): Expr[Delete[T]] =
        val compiler = new QueryCompilerImpl(summon[Quotes])
        val statement = compiler.compileStatementAst(delete)
        '{ new Delete[T]($statement) }

    private def intLiteral(expr: SqlExpr): Option[Int] =
        expr match
            case SqlExpr.NumberLiteral(number) =>
                number match
                    case value: Int =>
                        Some(value)
                    case _ =>
                        None
            case _ =>
                None

    @publicInBinary
    private[sqala] def addOffset(limit: Option[SqlLimit], offset: SqlExpr): Option[SqlLimit] =
        val existing = limit.flatMap(_.offset)
        val combined = existing match
            case Some(previous) =>
                (intLiteral(previous), intLiteral(offset)) match
                    case (Some(left), Some(right)) =>
                        SqlExpr.NumberLiteral(left + right)
                    case _ =>
                        SqlExpr.Binary(previous, SqlBinaryOperator.Plus, offset)
            case None =>
                offset
        Some(limit.getOrElse(SqlLimit(None, None)).copy(offset = Some(combined)))

    @publicInBinary
    private[sqala] def minFetch(
        limit: Option[SqlLimit],
        fetchExpr: SqlExpr,
        mode: SqlFetchMode
    ): Option[SqlLimit] =
        val existing = limit.flatMap(_.fetch).map(_.limit)
        val valueExpr = (existing.flatMap(intLiteral), intLiteral(fetchExpr)) match
            case (Some(left), Some(right)) =>
                SqlExpr.NumberLiteral(math.min(left, right))
            case _ =>
                fetchExpr
        val fetch = SqlFetch(valueExpr, SqlFetchUnit.RowCount, mode)
        Some(limit.getOrElse(SqlLimit(None, None)).copy(fetch = Some(fetch)))

    @publicInBinary
    private[sqala] def removeLimitAndOrderBy(query: SqlQuery): SqlQuery =
        query match
            case select: SqlQuery.Select =>
                select.copy(orderBy = Nil, limit = None)
            case set: SqlQuery.Set =>
                set.copy(orderBy = Nil, limit = None)
            case values: SqlQuery.Values =>
                values.copy(orderBy = Nil, limit = None)
            case withQuery: SqlQuery.With =>
                withQuery.copy(query = removeLimitAndOrderBy(withQuery.query))

    @publicInBinary
    private[sqala] def runtimeCount(query: Query[?]): SelectQuery[Long] =
        val countExpr: SqlExpr = SqlExpr.CountAsteriskFunc(None, None)
        val countItem = SqlSelectItem.Expr(countExpr, Some("c1"))
        val stripped = removeLimitAndOrderBy(query.query)
        val table = SqlTable.Subquery(
            false,
            stripped,
            Some(SqlTableAlias("sqala_count", Nil)),
            None
        )
        val ast = SqlQuery.Select(
            None,
            new NonEmptyList(countItem, Nil),
            List(table),
            None,
            None,
            None,
            Nil,
            None,
            Nil,
            None,
            None
        )
        new SelectQuery[Long](ast)

    @publicInBinary
    private[sqala] def andCondition(
        existing: Option[SqlExpr],
        condition: SqlExpr
    ): Option[SqlExpr] =
        existing match
            case Some(current) =>
                Some(SqlExpr.Binary(current, SqlBinaryOperator.And, condition))
            case None =>
                Some(condition)

    @publicInBinary
    private[sqala] def asLateral(table: SqlTable): SqlTable =
        table match
            case SqlTable.Func(
                    _,
                    name,
                    args,
                    withOrdinality,
                    alias,
                    matchRecognize
                ) =>
                SqlTable.Func(
                    true,
                    name,
                    args,
                    withOrdinality,
                    alias,
                    matchRecognize
                )
            case SqlTable.Json(
                    _,
                    expr,
                    path,
                    pathAlias,
                    passingItems,
                    columns,
                    onError,
                    alias,
                    matchRecognize
                ) =>
                SqlTable.Json(
                    true,
                    expr,
                    path,
                    pathAlias,
                    passingItems,
                    columns,
                    onError,
                    alias,
                    matchRecognize
                )
            case SqlTable.Graph(
                    _,
                    name,
                    matchMode,
                    patterns,
                    keep,
                    where,
                    rowsMode,
                    columns,
                    exportMode,
                    alias,
                    matchRecognize
                ) =>
                SqlTable.Graph(
                    true,
                    name,
                    matchMode,
                    patterns,
                    keep,
                    where,
                    rowsMode,
                    columns,
                    exportMode,
                    alias,
                    matchRecognize
                )
            case other =>
                other

    @publicInBinary
    private[sqala] def attachMatchRecognize(
        table: SqlTable,
        matchRecognize: SqlMatchRecognize
    ): SqlTable =
        table match
            case SqlTable.Ident(name, alias, period, _, sample) =>
                SqlTable.Ident(name, alias, period, Some(matchRecognize), sample)
            case SqlTable.Func(
                    withLateral,
                    name,
                    args,
                    withOrdinality,
                    alias,
                    _
                ) =>
                SqlTable.Func(
                    withLateral,
                    name,
                    args,
                    withOrdinality,
                    alias,
                    Some(matchRecognize)
                )
            case SqlTable.Subquery(withLateral, query, alias, _) =>
                SqlTable.Subquery(
                    withLateral,
                    query,
                    alias,
                    Some(matchRecognize)
                )
            case SqlTable.Json(
                    withLateral,
                    expr,
                    path,
                    pathAlias,
                    passingItems,
                    columns,
                    onError,
                    alias,
                    _
                ) =>
                SqlTable.Json(
                    withLateral,
                    expr,
                    path,
                    pathAlias,
                    passingItems,
                    columns,
                    onError,
                    alias,
                    Some(matchRecognize)
                )
            case SqlTable.Graph(
                    withLateral,
                    name,
                    matchMode,
                    patterns,
                    keep,
                    where,
                    rowsMode,
                    columns,
                    exportMode,
                    alias,
                    _
                ) =>
                SqlTable.Graph(
                    withLateral,
                    name,
                    matchMode,
                    patterns,
                    keep,
                    where,
                    rowsMode,
                    columns,
                    exportMode,
                    alias,
                    Some(matchRecognize)
                )
            case _ =>
                throw new IllegalStateException("matchRecognize requires a table source")

    @publicInBinary
    private[sqala] def runtimeExists(query: Query[?]): SelectQuery[Boolean] =
        val existsExpr = SqlExpr.ExistsPredicate(query.query)
        val existsItem = SqlSelectItem.Expr(existsExpr, Some("c1"))
        val ast = SqlQuery.Select(
            None,
            new NonEmptyList(existsItem, Nil),
            Nil,
            None,
            None,
            None,
            Nil,
            None,
            Nil,
            None,
            None
        )
        new SelectQuery[Boolean](ast)

private[sqala] final class QueryCompilerImpl(quotesValue: Quotes)
    extends CompilerMetadata(using quotesValue) with ExprCompiler with MatchRecognizeCompiler with JsonTableCompiler with FuncTableCompiler with GraphTableCompiler with TableCompiler:

    import this.quotes.reflect.*

    private enum LimitKind:
        case Take
        case TakeWithTies
        case Drop

    private var aliasCount: Expr[Int] = '{ 0 }
    private var overrideScopeId: Option[Int] = None

    private def withScopeOverride[A](
        scopeId: Option[Int]
    )(body: => A): A =
        val saved = overrideScopeId
        overrideScopeId = scopeId
        try
            body
        finally
            overrideScopeId = saved

    private def nextTableAlias(): Expr[String] =
        val next = '{ ${aliasCount} + 1 }
        aliasCount = next
        '{ "t" + $next }

    private def unsupported(methodName: String): Nothing =
        report.errorAndAbort(
            s"Query method `$methodName` is not supported yet. " +
                "Hint: define reusable queries with `inline def` instead of a `val` binding, " +
                "or pass the query expression directly."
        )

    private def expressionMetadata(
        env: Map[Symbol, RowTree[ScalarExpr]],
        operation: String,
        level: Int,
        grouping: Option[GroupingInfo] = None,
        insideAggregate: Boolean = false,
        inMapProjection: Boolean = false
    ): ExpressionMetadata =
        val outer = enclosingGroupings
        ExpressionMetadata(
            env = env,
            operation = operation,
            compileQuery = term =>
                withScopeOverride(None):
                    withEnclosingGroupings(outer ++ grouping.toList):
                        compileQuery(term, externalizeEnv(env), level + 1),
            level = level,
            grouping = grouping,
            outerGroupings = outer,
            insideAggregate = insideAggregate,
            inMapProjection = inMapProjection
        )

    private def tableMetadata(
        rowTypeHint: Option[TypeRepr],
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): TableMetadata =
        val inheritedOuter = enclosingGroupings
        def compileWithEnv(
            term: Term,
            extraEnv: Map[Symbol, RowTree[ScalarExpr]]
        ): QueryState =
            withScopeOverride(None):
                withEnclosingGroupings(inheritedOuter):
                    compileQuery(term, externalizeEnv(outerEnv ++ extraEnv), level + 1)
        TableMetadata(
            rowTypeHint,
            () => nextTableAlias(),
            term => compileWithEnv(term, Map.empty),
            compileWithEnv,
            level,
            outerEnv
        )

    private def scalarFromCompiled(
        compiled: CompiledExpr,
        valueType: TypeRepr,
        columnName: Option[String] = None
    ): ScalarExpr =
        val columnSite = findKindSite(compiled, kind => hasColumn(kind)).map(_.origin)
        val columnSites = columnLevels(compiled.kind).map: level =>
            val site = findKindSite(compiled, kind => hasColumnAtLevel(kind, level))
                .map(_.origin)
                .getOrElse(compiled.origin)
            level -> site
        .toMap
        val ungroupedSite = findKindSite(compiled, kind => hasUngroupedColumn(kind)).map(_.origin)
        ScalarExpr(
            expr = compiled.expr,
            valueType = valueType,
            kind = compiled.kind,
            origin = Some(compiled.origin),
            columnSite = columnSite,
            ungroupedSite = ungroupedSite,
            columnName = columnName,
            columnSites = columnSites
        )

    private def combineConditionalKind(left: ExprKind, right: ExprKind): ExprKind =
        if left == right then left else combineKind(List(left, right))

    private def failOnKind(
        compiled: CompiledExpr,
        predicate: ExprKind => Boolean,
        operation: String,
        message: String
    ): Unit =
        if predicate(compiled.kind) then
            val site = findKindSite(compiled, predicate).getOrElse(compiled)
            semanticError(operation, message, site.origin)

    private def failOnGroupedKind(
        compiled: CompiledExpr,
        predicate: ExprKind => Boolean,
        operation: String
    ): Unit =
        if predicate(compiled.kind) then
            val site = findKindSite(compiled, predicate).getOrElse(compiled)
            semanticError(operation, columnGroupingMessage(site.origin), site.origin)

    private def validateProjectionAggNested(
        leaves: List[ScalarExpr],
        operation: String
    ): Unit =
        leaves.foreach: leaf =>
            if aggNested(leaf.kind) then
                val origin = leaf.origin.getOrElse(
                    semanticError(operation, "Aggregate function calls cannot be nested.", originOfFormless(leaf))
                )
                semanticError(operation, "Aggregate function calls cannot be nested.", origin)

    private def originOfFormless(leaf: ScalarExpr): ExprOrigin =
        leaf.origin.getOrElse(
            leaf.ungroupedSite.orElse(leaf.columnSite).getOrElse(
                throw new IllegalStateException("missing expression origin")
            )
        )

    private def reportLeafKindError(
        leaves: List[ScalarExpr],
        operation: String,
        messageOf: ExprOrigin => String,
        predicate: ExprKind => Boolean,
        siteOf: ScalarExpr => Option[ExprOrigin]
    ): Unit =
        leaves.find(candidate => predicate(candidate.kind)).foreach: leaf =>
            val origin = siteOf(leaf).orElse(leaf.origin).getOrElse(originOfFormless(leaf))
            semanticError(operation, messageOf(origin), origin)

    private def validateGroupedProjection(
        leaves: List[ScalarExpr],
        operation: String,
        level: Int
    ): Unit =
        reportLeafKindError(
            leaves,
            operation,
            columnGroupingMessage,
            kind => hasUngroupedColumn(kind),
            leaf => leaf.ungroupedSite
        )
        reportLeafKindError(
            leaves,
            operation,
            columnGroupingMessage,
            kind => hasColumnAtLevel(kind, level),
            leaf => leaf.columnSiteAt(level)
        )
        validateProjectionAggNested(leaves, operation)

    private def hasTopLevelAggregate(kind: ExprKind): Boolean =
        flatKinds(kind).exists:
            case ExprKind.Agg(_) =>
                true
            case _ =>
                false

    private def hasTopLevelWindow(kind: ExprKind): Boolean =
        flatKinds(kind).exists:
            case ExprKind.Window(_) =>
                true
            case _ =>
                false

    private def aggregatedProjectionSize(combinedKind: ExprKind, level: Int): QuerySize =
        val kinds = flatKinds(combinedKind)
        val excluded = excludeCurrentLevelColumn(kinds, level)
        if excluded.isEmpty then QuerySize.OneRow
        else if hasLocalAggregateKinds(kinds, level) ||
            includeCurrentLevelColumn(kinds, level).nonEmpty
        then QuerySize.OneRow
        else QuerySize.ManyRows

    private def evaluateMapProjectionSize(
        leaves: List[ScalarExpr],
        operation: String,
        level: Int
    ): QuerySize =
        validateProjectionAggNested(leaves, operation)
        val combinedKind = combineKind(leaves.map(_.kind))
        if hasTopLevelWindow(combinedKind) && !hasTopLevelAggregate(combinedKind) then
            QuerySize.ManyRows
        else if hasAgg(combinedKind) then
            reportLeafKindError(
                leaves,
                operation,
                columnGroupingMessage,
                kind => hasUngroupedColumn(kind),
                leaf => leaf.ungroupedSite
            )
            reportLeafKindError(
                leaves,
                operation,
                columnGroupingMessage,
                kind => hasColumnAtLevel(kind, level),
                leaf => leaf.columnSiteAt(level)
            )
            aggregatedProjectionSize(combinedKind, level)
        else
            reportLeafKindError(
                leaves,
                operation,
                columnGroupingMessage,
                kind => hasUngroupedColumn(kind),
                leaf => leaf.ungroupedSite
            )
            QuerySize.ManyRows

    def compile[T: Type](query: Expr[Query[T]]): Expr[Query[T]] =
        if !isCompilableQueryTerm(query.asTerm) then query
        else
            val queryType = query.asTerm.tpe.widen.dealias
            val state = compileQuery(query.asTerm, Map.empty, 0)
            val ast: Expr[SqlQuery] = queryAstExpr(state.ast)
            constructQueryExpr[T](queryType, ast)

    def compileAny(query: Expr[Query[?]]): Expr[Query[?]] =
        if !isCompilableQueryTerm(query.asTerm) then query
        else
            val state = compileQuery(query.asTerm, Map.empty, 0)
            val ast: Expr[SqlQuery] = queryAstExpr(state.ast)
            '{ new Query[Any]($ast) }.asExprOf[Query[?]]

    def compileCount[T: Type](query: Expr[Query[T]]): Expr[SelectQuery[Long]] =
        if !isCompilableQueryTerm(query.asTerm) then
            '{ QueryCompiler.runtimeCount($query) }
        else
            val state = compileQuery(query.asTerm, Map.empty, 0)
            val countExpr: Expr[SqlExpr] = '{
                SqlExpr.CountAsteriskFunc(None, None)
            }
            val countItem: Expr[SqlSelectItem] = '{
                SqlSelectItem.Expr($countExpr, Some("c1"))
            }
            val canFlatten =
                !hasAgg(state.projectionKind) &&
                    state.grouping.isEmpty &&
                    !state.distinctProjection
            val ast: Expr[SqlQuery.Select] =
                state.ast match
                    case QueryAst.Select(selectAst) if canFlatten =>
                        '{
                            val current = $selectAst
                            current.copy(
                                select = new NonEmptyList[SqlSelectItem]($countItem, Nil),
                                orderBy = Nil,
                                limit = None
                            )
                        }
                    case _ =>
                        val alias = nextTableAlias()
                        val original = queryAstExpr(state.ast)
                        val stripped = '{
                            QueryCompiler.removeLimitAndOrderBy($original)
                        }
                        val table: Expr[SqlTable] = '{
                            SqlTable.Subquery(
                                false,
                                $stripped,
                                Some(SqlTableAlias($alias, Nil)),
                                None
                            )
                        }
                        '{
                            SqlQuery.Select(
                                None,
                                new NonEmptyList[SqlSelectItem]($countItem, Nil),
                                List($table),
                                None,
                                None,
                                None,
                                Nil,
                                None,
                                Nil,
                                None,
                                None
                            )
                        }
            '{ new SelectQuery[Long]($ast) }

    def compileExists[T: Type](query: Expr[Query[T]]): Expr[SelectQuery[Boolean]] =
        if !isCompilableQueryTerm(query.asTerm) then
            '{ QueryCompiler.runtimeExists($query) }
        else
            val state = compileQuery(query.asTerm, Map.empty, 0)
            val canRewriteProjection =
                !(state.grouping.isEmpty && hasAgg(state.projectionKind))
            val inner: Expr[SqlQuery] =
                state.ast match
                    case QueryAst.Select(selectAst) if canRewriteProjection =>
                        val one: Expr[SqlExpr] = '{ SqlExpr.NumberLiteral(1) }
                        val oneItem: Expr[SqlSelectItem] = '{
                            SqlSelectItem.Expr($one, Some("c1"))
                        }
                        val limitOne: Expr[Option[SqlLimit]] = '{
                            Some(SqlLimit(
                                None,
                                Some(SqlFetch($one, SqlFetchUnit.RowCount, SqlFetchMode.Only))
                            ))
                        }
                        '{
                            val current = $selectAst
                            if current.limit.isEmpty then
                                current.copy(
                                    select = new NonEmptyList[SqlSelectItem]($oneItem, Nil),
                                    orderBy = Nil,
                                    limit = $limitOne
                                )
                            else current
                        }
                    case _ =>
                        queryAstExpr(state.ast)
            val existsExpr: Expr[SqlExpr] = '{ SqlExpr.ExistsPredicate($inner) }
            val existsItem: Expr[SqlSelectItem] = '{
                SqlSelectItem.Expr($existsExpr, Some("c1"))
            }
            val ast: Expr[SqlQuery.Select] = '{
                SqlQuery.Select(
                    None,
                    new NonEmptyList[SqlSelectItem]($existsItem, Nil),
                    Nil,
                    None,
                    None,
                    None,
                    Nil,
                    None,
                    Nil,
                    None,
                    None
                )
            }
            '{ new SelectQuery[Boolean]($ast) }

    private def isCompilableQueryTerm(term: Term): Boolean =
        val normalized = normalizeTerm(term, Map.empty)
        normalized match
            case If(_, _, _) | Match(_, _) =>
                true
            case _ =>
                decomposeCall(normalized).exists: call =>
                    if call.name == "<init>" then false
                    else
                        val owner = call.symbol.owner.fullName
                        owner.startsWith("sqala.static.dsl") ||
                            call.symbol.fullName.startsWith("sqala.static.dsl")

    private def constructQueryExpr[T: Type](
        queryType: TypeRepr,
        ast: Expr[SqlQuery]
    ): Expr[Query[T]] =
        val querySymbol = queryType.typeSymbol
        if querySymbol == Symbol.requiredClass("sqala.static.dsl.statement.query.TableQuery") then
            '{ new sqala.static.dsl.statement.query.TableQuery[T]($ast) }
        else if querySymbol == Symbol.requiredClass("sqala.static.dsl.statement.query.SelectQuery") then
            '{ new sqala.static.dsl.statement.query.SelectQuery[T]($ast) }
        else if querySymbol == Symbol.requiredClass("sqala.static.dsl.statement.query.SetQuery") then
            '{ new sqala.static.dsl.statement.query.SetQuery[T]($ast) }
        else if querySymbol == Symbol.requiredClass("sqala.static.dsl.statement.query.RecursiveQuery") then
            '{ new sqala.static.dsl.statement.query.RecursiveQuery[T]($ast) }
        else if querySymbol == Symbol.requiredClass("sqala.static.dsl.statement.query.WithQuery") then
            '{ new sqala.static.dsl.statement.query.WithQuery[T]($ast) }
        else
            '{ new Query[T]($ast) }

    private def projectRow(
        row: RowTree[ScalarExpr],
        operation: String
    ): (RowTree[ColumnInfo], Expr[NonEmptyList[SqlSelectItem]]) =
        var columnIndex = 0

        def loop(value: RowTree[ScalarExpr]): (RowTree[ColumnInfo], List[Expr[SqlSelectItem]]) =
            value match
                case RowTree.Leaf(scalar) =>
                    requireExpr(scalar.valueType, operation)
                    columnIndex += 1
                    val alias = s"c$columnIndex"
                    val item: Expr[SqlSelectItem] =
                        '{ SqlSelectItem.Expr(${scalar.expr}, Some(${Expr(alias)})) }
                    (RowTree.Leaf(ColumnInfo(alias, scalar.valueType)), List(item))
                case RowTree.Struct(fields) =>
                    val projected = fields.map:
                        (name, child) =>
                            val (shape, items) = loop(child)
                            (name -> shape, items)
                    (RowTree.Struct(projected.map(_._1)), projected.flatMap(_._2))
                case RowTree.TupleValue(elements) =>
                    val projected = elements.map(loop)
                    (RowTree.TupleValue(projected.map(_._1)), projected.flatMap(_._2))

        val (shape, items) = loop(row)
        items match
            case head :: tail =>
                (shape, nonEmptyListOf(head, tail))
            case Nil =>
                queryError(s"cannot project a row with no columns for `$operation`")

    private def compileQuery(
        term: Term,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        withInlineCallSite(term):
            val normalizedTerm = normalizeTerm(term, Map.empty)
            withInlineCallSite(normalizedTerm):
                compileNormalizedQuery(normalizedTerm, outerEnv, level)

    private def compileNormalizedQuery(
        normalizedTerm: Term,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        normalizedTerm match
            case If(condition, thenBranch, elseBranch) =>
                compileIfQuery(condition, thenBranch, elseBranch, outerEnv, level)
            case Match(selector, cases) =>
                compileMatchQuery(selector, cases, outerEnv, level)
            case _ =>
                val call = decomposeCall(normalizedTerm)
                    .getOrElse(queryError("received an unsupported query expression"))
                call.name match
                    case "from" =>
                        compileFrom(normalizedTerm, call, outerEnv, level)
                    case "on" =>
                        compileJoinOnQuery(call, outerEnv, level)
                    case "crossJoin" | "crossJoinLateral" =>
                        compileCrossJoinQuery(call, outerEnv, level)
                    case "filter" | "withFilter" =>
                        compileFilter(call, outerEnv, level)
                    case "filterIf" =>
                        compileFilterIf(call, outerEnv, level)
                    case "map" =>
                        val receiver = receiverOf(call)
                        if isConnectByTerm(receiver) then
                            compileConnectByMap(normalizedTerm, call, outerEnv, level)
                        else
                            compileMap(normalizedTerm, call, distinct = false, outerEnv, level)
                    case "mapDistinct" =>
                        compileMap(normalizedTerm, call, distinct = true, outerEnv, level)
                    case "sortBy" =>
                        compileSortBy(call, outerEnv, level)
                    case "sortByIf" =>
                        compileSortByIf(call, outerEnv, level)
                    case "take" =>
                        compileLimit(normalizedTerm, call, LimitKind.Take, outerEnv, level)
                    case "takeWithTies" =>
                        compileLimit(normalizedTerm, call, LimitKind.TakeWithTies, outerEnv, level)
                    case "drop" =>
                        compileLimit(normalizedTerm, call, LimitKind.Drop, outerEnv, level)
                    case "forUpdate" =>
                        compileLock(normalizedTerm, call, outerEnv, level, share = false, None)
                    case "forUpdateNoWait" =>
                        compileLock(normalizedTerm, call, outerEnv, level, share = false, Some(SqlLockWaitMode.NoWait))
                    case "forUpdateSkipLocked" =>
                        compileLock(normalizedTerm, call, outerEnv, level, share = false, Some(SqlLockWaitMode.SkipLocked))
                    case "forShare" =>
                        compileLock(normalizedTerm, call, outerEnv, level, share = true, None)
                    case "forShareNoWait" =>
                        compileLock(normalizedTerm, call, outerEnv, level, share = true, Some(SqlLockWaitMode.NoWait))
                    case "forShareSkipLocked" =>
                        compileLock(normalizedTerm, call, outerEnv, level, share = true, Some(SqlLockWaitMode.SkipLocked))
                    case "groupBy" =>
                        compileGroupBy(call, outerEnv, level)
                    case "groupBySets" =>
                        compileGroupBySets(call, outerEnv, level)
                    case "having" =>
                        compileHaving(call, outerEnv, None, level, "having")
                    case "havingIf" =>
                        compileHavingIf(call, outerEnv, level)
                    case "union" =>
                        compileSetOperation(normalizedTerm, call, outerEnv, level, SqlSetOperator.Union(None))
                    case "unionAll" =>
                        compileSetOperation(normalizedTerm, call, outerEnv, level, SqlSetOperator.Union(Some(SqlQuantifier.All)))
                    case "except" =>
                        compileSetOperation(normalizedTerm, call, outerEnv, level, SqlSetOperator.Except(None))
                    case "exceptAll" =>
                        compileSetOperation(normalizedTerm, call, outerEnv, level, SqlSetOperator.Except(Some(SqlQuantifier.All)))
                    case "intersect" =>
                        compileSetOperation(normalizedTerm, call, outerEnv, level, SqlSetOperator.Intersect(None))
                    case "intersectAll" =>
                        compileSetOperation(normalizedTerm, call, outerEnv, level, SqlSetOperator.Intersect(Some(SqlQuantifier.All)))
                    case "query" =>
                        compileWithBuilderQuery(call, outerEnv, level)
                    case other =>
                        unsupported(other)

    private def selectAstOf(state: QueryState): Expr[SqlQuery.Select] =
        state.ast match
            case QueryAst.Select(ast) =>
                ast
            case _ =>
                queryError("expects a query with a projection for this operation")

    private def compileConditionalQueryBranches(
        branches: List[Term],
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): List[(QueryState, Expr[Int])] =
        val startAlias = aliasCount
        branches.map:
            branch =>
                aliasCount = startAlias
                val state = compileQuery(branch, outerEnv, level)
                (state, aliasCount)

    private def sameGroupingInfo(
        left: Option[GroupingInfo],
        right: Option[GroupingInfo]
    ): Boolean =
        (left, right) match
            case (None, None) =>
                true
            case (Some(a), Some(b)) =>
                a.level == b.level &&
                    a.isGroupingSets == b.isGroupingSets &&
                    a.keys.length == b.keys.length &&
                    a.keys.zip(b.keys).forall: (x, y) =>
                        sameScalaTree(x.normalizedTerm, y.normalizedTerm)
            case _ =>
                false

    private def mergeConditionalGrouping(
        states: List[QueryState]
    ): Option[GroupingInfo] =
        states.headOption.flatMap: head =>
            val initial = head.grouping
            states.tail.foldLeft(initial):
                (acc, state) =>
                    if acc.nonEmpty && sameGroupingInfo(acc, state.grouping) then acc
                    else None

    private def conditionalQueryState(
        states: List[QueryState],
        ast: QueryAst,
        currentRow: RowTree[ScalarExpr],
        outputShape: RowTree[ColumnInfo],
        level: Int,
        scopeId: Int
    ): QueryState =
        QueryState(
            ast = ast,
            currentRow = currentRow,
            outputShape = outputShape,
            level = level,
            scopeId = scopeId,
            size =
                if states.forall(_.size == QuerySize.OneRow) then QuerySize.OneRow
                else QuerySize.ManyRows,
            grouping = mergeConditionalGrouping(states),
            projectionKind = combineKind(states.map(_.projectionKind)),
            outerKind = combineKind(states.map(_.outerKind)),
            mapped = states.forall(_.mapped),
            distinctProjection = states.exists(_.distinctProjection),
            isSetQuery = states.forall(_.isSetQuery),
            hasSortBy = states.forall(_.hasSortBy),
            usesAggregate = states.exists(_.usesAggregate),
            usesWindow = states.exists(_.usesWindow),
            hasLock = states.exists(_.hasLock)
        )

    private def conditionalQueryAst(
        test: Expr[Boolean],
        thenAst: QueryAst,
        elseAst: QueryAst
    ): QueryAst =
        (thenAst, elseAst) match
            case (QueryAst.Select(thenSelect), QueryAst.Select(elseSelect)) =>
                val ast: Expr[SqlQuery.Select] = '{
                    if $test then $thenSelect else $elseSelect
                }
                QueryAst.Select(ast)
            case (QueryAst.Set(thenSet), QueryAst.Set(elseSet)) =>
                val ast: Expr[SqlQuery.Set] = '{
                    if $test then $thenSet else $elseSet
                }
                QueryAst.Set(ast)
            case (QueryAst.With(thenWith, thenFinal), QueryAst.With(elseWith, elseFinal)) =>
                val ast: Expr[SqlQuery.With] = '{
                    if $test then $thenWith else $elseWith
                }
                val finalAst = conditionalQueryAst(test, thenFinal, elseFinal)
                QueryAst.With(ast, finalAst)
            case _ =>
                queryError("conditional query branches must have matching query kinds")

    private def compileIfQuery(
        condition: Term,
        thenBranch: Term,
        elseBranch: Term,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        constantBoolean(condition) match
            case Some(true) =>
                val selected = compileQuery(thenBranch, outerEnv, level)
                validateDiscardedQueryBranch(elseBranch, outerEnv, level)
                selected
            case Some(false) =>
                val selected = compileQuery(elseBranch, outerEnv, level)
                validateDiscardedQueryBranch(thenBranch, outerEnv, level)
                selected
            case None =>
                val branchScope = overrideScopeId.getOrElse(freshScope())
                val branches = withScopeOverride(Some(branchScope)):
                    compileConditionalQueryBranches(
                        List(thenBranch, elseBranch),
                        outerEnv,
                        level
                    )
                val (thenState, thenAliasCount) = branches(0)
                val (elseState, elseAliasCount) = branches(1)
                val test = condition.asExprOf[Boolean]
                aliasCount = '{ if $test then $thenAliasCount else $elseAliasCount }
                val ast = conditionalQueryAst(test, thenState.ast, elseState.ast)
                val currentRow = conditionalRow(test, thenState.currentRow, elseState.currentRow)
                conditionalQueryState(
                    List(thenState, elseState),
                    ast,
                    currentRow,
                    thenState.outputShape,
                    level,
                    branchScope
                )

    private def validateDiscardedQueryBranch(
        branch: Term,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): Unit =
        val savedAliasCount = aliasCount
        try
            compileQuery(branch, outerEnv, level)
        finally
            aliasCount = savedAliasCount

    private def conditionalRow(
        test: Expr[Boolean],
        thenRow: RowTree[ScalarExpr],
        elseRow: RowTree[ScalarExpr]
    ): RowTree[ScalarExpr] =
        (thenRow, elseRow) match
            case (RowTree.Leaf(left), RowTree.Leaf(right)) =>
                val expr: Expr[SqlExpr] = '{
                    if $test then ${left.expr} else ${right.expr}
                }
                RowTree.Leaf(
                    ScalarExpr(
                        expr = expr,
                        valueType = normalizeValueType(left.valueType),
                        kind = combineConditionalKind(left.kind, right.kind),
                        columnName = left.columnName.orElse(right.columnName),
                        columnSite = left.columnSite.orElse(right.columnSite),
                        ungroupedSite = left.ungroupedSite.orElse(right.ungroupedSite),
                        columnSites = right.columnSites ++ left.columnSites
                    )
                )
            case (RowTree.Struct(leftFields), RowTree.Struct(rightFields))
                if leftFields.length == rightFields.length =>
                val fields = leftFields.zip(rightFields).map:
                    case ((leftName, leftChild), (rightName, rightChild)) =>
                        if leftName != rightName then
                            queryError("conditional query branches must have matching field names")
                        leftName -> conditionalRow(test, leftChild, rightChild)
                RowTree.Struct(fields)
            case (RowTree.TupleValue(leftElements), RowTree.TupleValue(rightElements))
                if leftElements.length == rightElements.length =>
                val elements = leftElements.zip(rightElements).map:
                    (leftChild, rightChild) =>
                        conditionalRow(test, leftChild, rightChild)
                RowTree.TupleValue(elements)
            case _ =>
                queryError("conditional query branches must have matching row shapes")

    private def runtimeMatchExpr[A: Type](
        selector: Term,
        cases: List[CaseDef],
        bodies: List[Expr[A]]
    ): Expr[A] =
        if cases.length != bodies.length then
            queryError("match expression has inconsistent branches")
        val compiledCases = cases.zip(bodies).map:
            (caseDef, body) =>
                CaseDef(caseDef.pattern, caseDef.guard, body.asTerm)
        Match(selector, compiledCases).asExprOf[A]

    private def compileMatchQuery(
        selector: Term,
        cases: List[CaseDef],
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        if cases.isEmpty then
            queryError("match expression has no branches")
        val branchScope = overrideScopeId.getOrElse(freshScope())
        val branches = withScopeOverride(Some(branchScope)):
            compileConditionalQueryBranches(cases.map(_.rhs), outerEnv, level)
        val states = branches.map(_._1)
        val aliasCounts = branches.map(_._2)
        aliasCount = runtimeMatchExpr[Int](selector, cases, aliasCounts)
        val ast = matchQueryAst(selector, cases, states.map(_.ast))
        val currentRow = matchRow(selector, cases, states.map(_.currentRow))
        conditionalQueryState(
            states,
            ast,
            currentRow,
            states.head.outputShape,
            level,
            branchScope
        )

    private def matchQueryAst(
        selector: Term,
        cases: List[CaseDef],
        asts: List[QueryAst]
    ): QueryAst =
        asts match
            case Nil =>
                queryError("match expression has no branches")
            case QueryAst.Select(_) :: _ =>
                val selects = asts.map:
                    case QueryAst.Select(ast) =>
                        ast
                    case _ =>
                        queryError("match query branches must have matching query kinds")
                QueryAst.Select(runtimeMatchExpr[SqlQuery.Select](selector, cases, selects))
            case QueryAst.Set(_) :: _ =>
                val sets = asts.map:
                    case QueryAst.Set(ast) =>
                        ast
                    case _ =>
                        queryError("match query branches must have matching query kinds")
                QueryAst.Set(runtimeMatchExpr[SqlQuery.Set](selector, cases, sets))
            case QueryAst.With(_, _) :: _ =>
                val withs = asts.map:
                    case QueryAst.With(ast, _) =>
                        ast
                    case _ =>
                        queryError("match query branches must have matching query kinds")
                val finals = asts.map:
                    case QueryAst.With(_, finalAst) =>
                        finalAst
                    case _ =>
                        queryError("match query branches must have matching query kinds")
                QueryAst.With(
                    runtimeMatchExpr[SqlQuery.With](selector, cases, withs),
                    matchQueryAst(selector, cases, finals)
                )
            case _ =>
                queryError("match query branches must have matching query kinds")

    private def matchRow(
        selector: Term,
        cases: List[CaseDef],
        rows: List[RowTree[ScalarExpr]]
    ): RowTree[ScalarExpr] =
        rows match
            case Nil =>
                queryError("match expression has no branches")
            case first :: rest =>
                def loop(rows: List[RowTree[ScalarExpr]]): RowTree[ScalarExpr] =
                    rows match
                        case Nil =>
                            queryError("match expression has no branches")
                        case RowTree.Leaf(head) :: tail =>
                            val leaves = head :: tail.map:
                                case RowTree.Leaf(leaf) =>
                                    leaf
                                case _ =>
                                    queryError("match query branches must have matching row shapes")
                            val exprs = leaves.map(_.expr)
                            val expr = runtimeMatchExpr[SqlExpr](selector, cases, exprs)
                            val kind = leaves.map(_.kind).reduceLeft(combineConditionalKind)
                            RowTree.Leaf(
                                ScalarExpr(
                                    expr = expr,
                                    valueType = normalizeValueType(head.valueType),
                                    kind = kind,
                                    columnName = leaves.iterator.flatMap(_.columnName).nextOption(),
                                    columnSite = leaves.iterator.flatMap(_.columnSite).nextOption(),
                                    ungroupedSite = leaves.iterator.flatMap(_.ungroupedSite).nextOption(),
                                    columnSites = leaves.foldRight(Map.empty[Int, ExprOrigin]):
                                        (leaf, sites) => sites ++ leaf.columnSites
                                )
                            )
                        case RowTree.Struct(fields) :: tail =>
                            val fieldRows = tail.map:
                                case RowTree.Struct(other) if other.length == fields.length &&
                                    other.map(_._1) == fields.map(_._1) =>
                                    other.map(_._2)
                                case _ =>
                                    queryError("match query branches must have matching field names")
                            val combinedFields = fields.zipWithIndex.map:
                                (field, index) =>
                                    val name = field._1
                                    val children = field._2 :: fieldRows.map(_(index))
                                    name -> loop(children)
                            RowTree.Struct(combinedFields)
                        case RowTree.TupleValue(elements) :: tail =>
                            val elementRows = tail.map:
                                case RowTree.TupleValue(other) if other.length == elements.length =>
                                    other
                                case _ =>
                                    queryError("match query branches must have matching row shapes")
                            val elementsWithRows = elements.zipWithIndex.map:
                                (element, index) =>
                                    loop(element :: elementRows.map(_(index)))
                            RowTree.TupleValue(elementsWithRows)
                        case _ =>
                            queryError("match query branches must have matching row shapes")
                loop(first :: rest)

    private def receiverOf(call: Call): Term =
        call.receiver.getOrElse(queryError(s"expects a query receiver for `${call.name}`"))

    private def combineOuterKindRaw(
        outerKind: ExprKind,
        kind: ExprKind,
        level: Int
    ): ExprKind =
        combineKind(List(outerKind, excludeCurrentLevelKind(kind, level)))

    private def combineOuterKind(state: QueryState, kind: ExprKind, level: Int): ExprKind =
        combineOuterKindRaw(state.outerKind, kind, level)

    private def compileFrom(
        term: Term,
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val rowTypeHint = queryRowType(term.tpe)
        val metadata = tableMetadata(rowTypeHint, outerEnv, level)
        val source = explicitCallArguments(call) match
            case List(sourceTerm) =>
                compileTableSource(sourceTerm, metadata)
            case Nil =>
                val entityType = rowTypeHint.getOrElse(
                    queryError("expects a table source for `from`")
                )
                compileEntitySourceType(entityType, metadata)
            case _ =>
                queryError("expects a single table source for `from`")
        val (shape, selectExpr) = projectRow(source.binding, "from")
        val fromExpr: Expr[List[SqlTable]] = '{ List(${source.table}) }
        val ast: Expr[SqlQuery.Select] = '{
            SqlQuery.Select(
                None,
                $selectExpr,
                $fromExpr,
                None,
                None,
                None,
                Nil,
                None,
                Nil,
                None,
                None
            )
        }
        val projectionKind = combineKind(flattenRow(source.binding).map(_.kind))
        QueryState(
            ast = QueryAst.Select(ast),
            currentRow = source.binding,
            outputShape = shape,
            level = level,
            scopeId = overrideScopeId.getOrElse(freshScope()),
            size = QuerySize.ManyRows,
            grouping = None,
            projectionKind = projectionKind,
            outerKind = source.outerKind,
            mapped = false,
            distinctProjection = false,
            isSetQuery = false,
            hasSortBy = false,
            usesAggregate = hasAgg(projectionKind),
            usesWindow = hasWindow(projectionKind)
        )

    private def joinTypeForName(name: String): SqlJoinType =
        name match
            case "join" | "joinLateral" =>
                SqlJoinType.Inner
            case "leftJoin" | "leftJoinLateral" =>
                SqlJoinType.Left
            case "rightJoin" =>
                SqlJoinType.Right
            case "fullJoin" =>
                SqlJoinType.Full
            case "crossJoin" | "crossJoinLateral" =>
                SqlJoinType.Cross
            case other =>
                queryError(s"unsupported join type `$other`")

    private def joinTypeExprOf(joinType: SqlJoinType): Expr[SqlJoinType] =
        joinType match
            case SqlJoinType.Inner =>
                '{ SqlJoinType.Inner }
            case SqlJoinType.Left =>
                '{ SqlJoinType.Left }
            case SqlJoinType.Right =>
                '{ SqlJoinType.Right }
            case SqlJoinType.Full =>
                '{ SqlJoinType.Full }
            case SqlJoinType.Cross =>
                '{ SqlJoinType.Cross }
            case other =>
                queryError(s"unsupported join type `${other.toString}`")

    private def compileJoinRight(
        joinCall: Call,
        leftState: QueryState,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): TableSource =
        val metadata = tableMetadata(None, outerEnv, level)
        if joinCall.name.endsWith("Lateral") then
            val (params, body) = findLambda(joinCall)
            val binding = bindParams(leftState.currentRow, params)
            if isQueryTerm(body) then
                val rightState = metadata.compileQueryWithEnv(body, binding)
                val alias = nextTableAlias()
                val innerQuery: Expr[SqlQuery] = queryAstExpr(rightState.ast)
                val table: Expr[SqlTable] = '{
                    SqlTable.Subquery(
                        true,
                        $innerQuery,
                        Some(SqlTableAlias($alias, Nil)),
                        None
                    )
                }
                val rightBinding = shapeToBinding(rightState.outputShape, alias, level)
                TableSource(
                    table,
                    rightBinding,
                    excludeCurrentLevelKind(rightState.outerKind, level)
                )
            else
                val lateralMetadata = tableMetadata(None, outerEnv ++ binding, level)
                val source = compileTableSource(body, lateralMetadata)
                val table: Expr[SqlTable] = '{
                    QueryCompiler.asLateral(${ source.table })
                }
                TableSource(table, source.binding, source.outerKind)
        else
            explicitCallArguments(joinCall) match
                case Nil =>
                    val entityType = joinCall.typeArgs.headOption.getOrElse(
                        queryError(s"could not determine the right entity type of `${joinCall.name}`")
                    )
                    compileEntitySourceType(entityType, metadata)
                case List(sourceTerm) =>
                    compileTableSource(sourceTerm, metadata)
                case _ =>
                    queryError(s"expects a single right table source for `${joinCall.name}`")

    private def buildJoinedState(
        leftState: QueryState,
        right: TableSource,
        joinType: SqlJoinType,
        condition: Option[CompiledExpr],
        stateScope: Int,
        level: Int
    ): QueryState =
        val selectAst = leftState.ast match
            case QueryAst.Select(ast) =>
                ast
            case _ =>
                queryError("join requires a table query")
        val leftTable: Expr[SqlTable] = '{
            val current = $selectAst
            current.from match
                case head :: Nil =>
                    head
                case _ =>
                    throw new IllegalStateException("join requires a single table source")
        }
        val joinTypeExpr = joinTypeExprOf(joinType)
        val rightTable = right.table
        val joinTable: Expr[SqlTable] = condition match
            case Some(compiled) =>
                val conditionExpr = compiled.expr
                '{
                    SqlTable.Join(
                        $leftTable,
                        $joinTypeExpr,
                        $rightTable,
                        Some(SqlJoinCondition.On($conditionExpr))
                    )
                }
            case None =>
                '{
                    SqlTable.Join(
                        $leftTable,
                        $joinTypeExpr,
                        $rightTable,
                        None
                    )
                }
        val binding = joinBinding(leftState.currentRow, right.binding, joinType)
        val (shape, selectItems) = projectRow(binding, "join")
        val updatedSelect: Expr[SqlQuery.Select] = '{
            val current = $selectAst
            current.copy(
                select = $selectItems,
                from = List($joinTable)
            )
        }
        val conditionOuter = condition.toList.map(compiled =>
            excludeCurrentLevelKind(compiled.kind, level)
        )
        val outerKind = combineKind(
            leftState.outerKind :: right.outerKind :: conditionOuter
        )
        val projectionKind = combineKind(flattenRow(binding).map(_.kind))
        QueryState(
            ast = QueryAst.Select(updatedSelect),
            currentRow = binding,
            outputShape = shape,
            level = level,
            scopeId = stateScope,
            size = QuerySize.ManyRows,
            grouping = None,
            projectionKind = projectionKind,
            outerKind = outerKind,
            mapped = false,
            distinctProjection = false,
            isSetQuery = false,
            hasSortBy = leftState.hasSortBy,
            usesAggregate = leftState.usesAggregate || condition.exists(c => hasAgg(c.kind)),
            usesWindow = leftState.usesWindow || condition.exists(c => hasWindow(c.kind)),
            hasLock = leftState.hasLock
        )

    private def compileJoinOnQuery(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val joinTerm = call.receiver.getOrElse(
            queryError("expects a join source for `on`")
        )
        val joinCall = decomposeCall(joinTerm).getOrElse(
            queryError("expects a join call before `on`")
        )
        if joinCall.name == "crossJoin" || joinCall.name == "crossJoinLateral" then
            queryError("a cross join does not accept `on`")
        val joinType = joinTypeForName(joinCall.name)
        val leftState = compileQuery(receiverOf(joinCall), outerEnv, level)
        val right = compileJoinRight(joinCall, leftState, outerEnv, level)
        val binding = joinBinding(leftState.currentRow, right.binding, joinType)
        val (params, body) = findLambda(call)
        val env = outerEnv ++ bindParams(binding, params)
        val condition = withCallbackParams(freshScope(), params):
            val metadata = expressionMetadata(env, "on", level)
            val compiled = compileExpr(body, metadata)
            validateSimpleClause(compiled, metadata)
            compiled
        buildJoinedState(leftState, right, joinType, Some(condition), freshScope(), level)

    private def compileCrossJoinQuery(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val leftState = compileQuery(receiverOf(call), outerEnv, level)
        val right = compileJoinRight(call, leftState, outerEnv, level)
        buildJoinedState(leftState, right, SqlJoinType.Cross, None, freshScope(), level)

    private def mergeConditions(
        existing: Option[Expr[SqlExpr]],
        condition: Expr[SqlExpr]
    ): Expr[SqlExpr] =
        existing match
            case Some(previous) =>
                '{ SqlExpr.Binary($previous, SqlBinaryOperator.And, $condition) }
            case None =>
                condition

    private def addWhere(
        ast: Expr[SqlQuery.Select],
        condition: Expr[SqlExpr]
    ): Expr[SqlQuery.Select] =
        '{
            val current = $ast
            current.copy(where = QueryCompiler.andCondition(current.where, $condition))
        }

    private def compileFilter(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int,
        test: Option[Term] = None,
        optionalState: Option[QueryState] = None
    ): QueryState =
        val state = optionalState.getOrElse(compileQuery(receiverOf(call), outerEnv, level))
        val (params, body) = findLambda(call)
        val env = outerEnv ++ bindParams(state.currentRow, params)
        withCallbackParams(state.scopeId, params):
            val metadata = expressionMetadata(
                env,
                call.name,
                level,
                grouping = state.grouping
            )
            val condition = compileExpr(body, metadata)
            validateSimpleClause(condition, metadata)
            def updatedState(testExpr: Option[Expr[Boolean]]): QueryState =
                val currentAst = selectAstOf(state)
                val ast: Expr[SqlQuery.Select] =
                    testExpr match
                        case Some(testValue) =>
                            '{
                                val current = $currentAst
                                if $testValue then
                                    current.copy(
                                        where = QueryCompiler.andCondition(
                                            current.where,
                                            ${condition.expr}
                                        )
                                    )
                                else
                                    current
                            }
                        case None =>
                            addWhere(currentAst, condition.expr)
                state.copy(
                    ast = QueryAst.Select(ast),
                    outerKind = combineOuterKind(state, condition.kind, level),
                    usesAggregate = state.usesAggregate || hasAgg(condition.kind),
                    usesWindow = state.usesWindow || hasWindow(condition.kind)
                )
            test match
                case None =>
                    updatedState(None)
                case Some(testValue) =>
                    constantBoolean(testValue) match
                        case Some(true) =>
                            updatedState(None)
                        case Some(false) =>
                            state
                        case None =>
                            updatedState(Some(testValue.asExprOf[Boolean]))

    private def compileFilterIf(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val testTerm = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError("expects a condition for `filterIf`"))
        compileFilter(call, outerEnv, level, test = Some(testTerm))

    private final case class CompiledGroupingItem(
        item: Expr[SqlGroupingItem],
        keys: List[GroupingKey]
    )

    private def validateGroupingExpression(
        kind: ExprKind,
        origin: ExprOrigin,
        operation: String
    ): Unit =
        if hasAgg(kind) then
            semanticError(
                operation,
                s"Aggregate functions are not allowed in `$operation`.",
                origin
            )
        else if hasWindow(kind) then
            semanticError(
                operation,
                s"Window functions are not allowed in `$operation`.",
                origin
            )
        else if hasUngroupedColumn(kind) then
            semanticError(
                operation,
                s"Ungrouped column references are not allowed in `$operation`.",
                origin
            )
        else if isBareValue(kind) then
            semanticError(
                operation,
                s"Scalar values are not allowed in `$operation`.",
                origin
            )

    private def groupingKeyOfCompiled(compiled: CompiledExpr): GroupingKey =
        GroupingKey(
            normalizedTerm = compiled.origin.normalizedTerm,
            rawTerm = compiled.origin.rawTerm,
            pos = compiled.origin.pos,
            label = fieldNameFromTerm(compiled.origin.rawTerm),
            kind = compiled.kind
        )

    private def warnParameterizedGroupingLiterals(
        sites: ListBuffer[ExprOrigin]
    ): Unit =
        sites.headOption.foreach: origin =>
            semanticWarning(
                "Grouping expressions containing literals or runtime values may be parameterized differently when executed through JDBC. " +
                    "Use `asInlinedExpr` on the literal or rewrite the query with a subquery.",
                origin
            )

    private def groupedState(
        state: QueryState,
        keys: List[GroupingKey],
        items: List[Expr[SqlGroupingItem]],
        isGroupingSets: Boolean,
        level: Int
    ): QueryState =
        val nonEmptyItems = nonEmptyListOf(items, "expects at least one grouping item")
        val group: Expr[SqlGroup] = '{ SqlGroup(None, $nonEmptyItems) }
        val currentAst = selectAstOf(state)
        val ast: Expr[SqlQuery.Select] = '{
            val current = $currentAst
            current.copy(groupBy = Some($group))
        }
        val groupedKind = combineKind(keys.map(_.kind))
        val markedRow = markRowUngrouped(state.currentRow, level)
        state.copy(
            ast = QueryAst.Select(ast),
            currentRow =
                if isGroupingSets then optionalRow(markedRow)
                else markedRow,
            size = QuerySize.ManyRows,
            grouping = Some(GroupingInfo(level, keys, isGroupingSets)),
            outerKind = combineOuterKind(state, groupedKind, level)
        )

    private def compileGroupBy(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val state = compileQuery(receiverOf(call), outerEnv, level)
        val (params, body) = findLambda(call)
        val env = outerEnv ++ bindParams(state.currentRow, params)
        withCallbackParams(state.scopeId, params):
            val literalSites = ListBuffer.empty[ExprOrigin]
            val metadata = expressionMetadata(env, call.name, level)
                .copy(parameterizedLiteralSites = Some(literalSites))
            val bodyType = normalizeSqlType(body.tpe.widen)
            val projected = compileProjectionValue(body, env, bodyType, metadata)
            val leaves = flattenRow(projected)
            val keys = leaves.map: scalar =>
                val origin = scalar.origin.getOrElse(originOf(body))
                validateGroupingExpression(scalar.kind, origin, call.name)
                GroupingKey(
                    normalizedTerm = origin.normalizedTerm,
                    rawTerm = origin.rawTerm,
                    pos = origin.pos,
                    label = scalar.columnName.orElse(fieldNameFromTerm(origin.rawTerm)),
                    kind = scalar.kind
                )
            warnParameterizedGroupingLiterals(literalSites)
            val items = leaves.map(scalar => '{ SqlGroupingItem.Expr(${scalar.expr}) })
            groupedState(state, keys, items, isGroupingSets = false, level)

    private def unwrapUnit(term: Term): Boolean =
        strip(term) match
            case Literal(UnitConstant()) =>
                true
            case _ =>
                false

    private def compileGroupingItem(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): CompiledGroupingItem =
        val stripped = dereference(term)
        if unwrapUnit(stripped) then
            CompiledGroupingItem('{ SqlGroupingItem.EmptyGroup }, Nil)
        else
            decomposeCall(stripped) match
                case Some(call) if call.name == "groupingSets" =>
                    compileGroupingSetCall(call, queryMetadata)
                case Some(call) if call.name == "cube" =>
                    compileCubeRollupCall(call, queryMetadata, cube = true)
                case Some(call) if call.name == "rollup" =>
                    compileCubeRollupCall(call, queryMetadata, cube = false)
                case _ =>
                    val (expr, keys) = compileGroupingValue(stripped, queryMetadata)
                    CompiledGroupingItem('{ SqlGroupingItem.Expr($expr) }, keys)

    private def compileGroupingValue(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): (Expr[SqlExpr], List[GroupingKey]) =
        val stripped = dereference(term)
        tupleDirectElements(stripped) match
            case Some(elements) if elements.nonEmpty =>
                val compiledElements = elements.map(element =>
                    compileGroupingValue(element, queryMetadata)
                )
                val exprs = compiledElements.map(_._1)
                val expr: Expr[SqlExpr] =
                    exprs match
                        case head :: tail =>
                            val tailExpr = listOf(tail)
                            val nonEmpty = '{ new NonEmptyList[SqlExpr]($head, $tailExpr) }
                            '{ SqlExpr.Tuple($nonEmpty) }
                        case Nil =>
                            queryError("empty grouping tuples are not supported")
                (expr, compiledElements.flatMap(_._2))
            case _ =>
                val compiled = compileExpr(stripped, queryMetadata)
                if hasOuterColumnKind(compiled.kind, queryMetadata.level) then
                    semanticError(
                        queryMetadata.operation,
                        "Outer query column references are not allowed in `groupBySets`.",
                        compiled.origin
                    )
                validateGroupingExpression(
                    compiled.kind,
                    compiled.origin,
                    queryMetadata.operation
                )
                (compiled.expr, List(groupingKeyOfCompiled(compiled)))

    private def groupingCallArguments(call: Call): List[Term] =
        val flat = call.argLists.flatten
        flat match
            case List(argument) =>
                tupleDirectElements(dereference(argument)).getOrElse(flat)
            case _ =>
                flat

    private def compileCubeRollupCall(
        call: Call,
        queryMetadata: ExpressionMetadata,
        cube: Boolean
    ): CompiledGroupingItem =
        val arguments = groupingCallArguments(call)
        val compiled = arguments.map(argument =>
            compileGroupingValue(argument, queryMetadata)
        )
        val exprs = compiled.map(_._1)
        val keys = compiled.flatMap(_._2)
        val items = exprs match
            case head :: tail =>
                nonEmptyListOf(head, tail)
            case Nil =>
                queryError(s"expects at least one expression for `${call.name}`")
        val item: Expr[SqlGroupingItem] =
            if cube then '{ SqlGroupingItem.Cube($items) }
            else '{ SqlGroupingItem.Rollup($items) }
        CompiledGroupingItem(item, keys)

    private def compileGroupingSetCall(
        call: Call,
        queryMetadata: ExpressionMetadata
    ): CompiledGroupingItem =
        val arguments = groupingCallArguments(call)
        val compiledItems = arguments.map(compileGroupingItem(_, queryMetadata))
        val items = compiledItems.map(_.item)
        val keys = compiledItems.flatMap(_.keys)
        val nonEmpty = nonEmptyListOf(items, "expects at least one grouping item")
        val item: Expr[SqlGroupingItem] = '{ SqlGroupingItem.GroupingSets($nonEmpty) }
        CompiledGroupingItem(item, keys)

    private def compileGroupingSpecItems(
        term: Term,
        queryMetadata: ExpressionMetadata
    ): List[CompiledGroupingItem] =
        val stripped = dereference(term)
        tupleDirectElements(stripped) match
            case Some(elements) if elements.nonEmpty =>
                elements.map(compileGroupingItem(_, queryMetadata))
            case _ =>
                List(compileGroupingItem(stripped, queryMetadata))

    private def compileGroupBySets(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val state = compileQuery(receiverOf(call), outerEnv, level)
        val (params, body) = findLambda(call)
        val env = outerEnv ++ bindParams(state.currentRow, params)
        withCallbackParams(state.scopeId, params):
            val literalSites = ListBuffer.empty[ExprOrigin]
            val metadata = expressionMetadata(env, call.name, level)
                .copy(parameterizedLiteralSites = Some(literalSites))
            val compiledItems = compileGroupingSpecItems(body, metadata)
            warnParameterizedGroupingLiterals(literalSites)
            val items = compiledItems.map(_.item)
            val keys = compiledItems.flatMap(_.keys)
            groupedState(state, keys, items, isGroupingSets = true, level)

    private def addHaving(
        ast: Expr[SqlQuery.Select],
        condition: Expr[SqlExpr],
        test: Option[Expr[Boolean]]
    ): Expr[SqlQuery.Select] =
        test match
            case Some(conditionTest) =>
                '{
                    val current = $ast
                    if $conditionTest then
                        current.copy(
                            having = QueryCompiler.andCondition(current.having, $condition)
                        )
                    else current
                }
            case None =>
                '{
                    val current = $ast
                    current.copy(
                        having = QueryCompiler.andCondition(current.having, $condition)
                    )
                }

    private def compileHaving(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        test: Option[Term],
        level: Int,
        operation: String
    ): QueryState =
        val state = compileQuery(receiverOf(call), outerEnv, level)
        val (params, body) = findLambda(call)
        val env = outerEnv ++ bindParams(state.currentRow, params)
        withCallbackParams(state.scopeId, params):
            val metadata = expressionMetadata(
                env,
                operation,
                level,
                grouping = state.grouping
            )
            val condition = compileExpr(body, metadata)
            failOnKind(
                condition,
                kind => hasWindow(kind),
                operation,
                s"Window functions are not allowed in `$operation`."
            )
            failOnGroupedKind(
                condition,
                kind => hasUngroupedColumn(kind) || hasColumnAtLevel(kind, level),
                operation
            )
            failOnKind(
                condition,
                kind => aggNested(kind),
                operation,
                "Aggregate function calls cannot be nested."
            )
            val currentAst = selectAstOf(state)
            val updatedOuter = combineOuterKind(state, condition.kind, level)
            val updatedAgg = state.usesAggregate || hasAgg(condition.kind)
            def updatedState(testExpr: Option[Expr[Boolean]]): QueryState =
                state.copy(
                    ast = QueryAst.Select(addHaving(currentAst, condition.expr, testExpr)),
                    outerKind = updatedOuter,
                    usesAggregate = updatedAgg
                )
            test match
                case None =>
                    updatedState(None)
                case Some(testValue) =>
                    constantBoolean(testValue) match
                        case Some(true) =>
                            updatedState(None)
                        case Some(false) =>
                            state
                        case None =>
                            updatedState(Some(testValue.asExprOf[Boolean]))

    private def compileHavingIf(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val testTerm = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError("expects a condition for `havingIf`"))
        compileHaving(call, outerEnv, Some(testTerm), level, "havingIf")

    private def compileLock(
        term: Term,
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int,
        share: Boolean,
        waitMode: Option[SqlLockWaitMode]
    ): QueryState =
        val state = compileQuery(receiverOf(call), outerEnv, level)
        val lockOrigin = originOf(term)
        if state.hasLock then
            semanticError(call.name, "Locking can only be specified once.", lockOrigin)
        else if state.distinctProjection then
            semanticError(call.name, "Locking is not allowed with `mapDistinct`.", lockOrigin)
        else if state.grouping.nonEmpty then
            semanticError(call.name, "Locking is not allowed with `groupBy` or `having`.", lockOrigin)
        else if state.isSetQuery then
            semanticError(call.name, "Locking is not allowed with `union`, `except`, or `intersect`.", lockOrigin)
        else if state.usesAggregate then
            semanticError(call.name, "Locking is not allowed with aggregate functions.", lockOrigin)
        else if state.usesWindow then
            semanticError(call.name, "Locking is not allowed with window functions.", lockOrigin)
        val currentAst = selectAstOf(state)
        val waitExpr: Expr[Option[SqlLockWaitMode]] =
            waitMode match
                case Some(SqlLockWaitMode.NoWait) =>
                    '{ Some(SqlLockWaitMode.NoWait) }
                case Some(SqlLockWaitMode.SkipLocked) =>
                    '{ Some(SqlLockWaitMode.SkipLocked) }
                case _ =>
                    '{ None }
        val lockExpr: Expr[SqlLock] =
            if share then '{ SqlLock.Share($waitExpr) }
            else '{ SqlLock.Update($waitExpr) }
        val ast: Expr[SqlQuery.Select] = '{
            val current = $currentAst
            current.copy(lock = Some($lockExpr))
        }
        state.copy(ast = QueryAst.Select(ast), hasLock = true)

    private def setRowBinding(
        shape: RowTree[ColumnInfo],
        level: Int
    ): RowTree[ScalarExpr] =
        shape match
            case RowTree.Leaf(ColumnInfo(alias, valueType)) =>
                val expr: Expr[SqlExpr] =
                    '{ SqlExpr.Column(None, ${Expr(alias)}) }
                RowTree.Leaf(
                    ScalarExpr(
                        expr,
                        valueType,
                        kind = ExprKind.Column(level),
                        columnName = Some(alias)
                    )
                )
            case RowTree.Struct(fields) =>
                RowTree.Struct(fields.map((name, child) => name -> setRowBinding(child, level)))
            case RowTree.TupleValue(elements) =>
                RowTree.TupleValue(elements.map(setRowBinding(_, level)))

    private def setOperatorExpr(operator: SqlSetOperator): Expr[SqlSetOperator] =
        operator match
            case SqlSetOperator.Union(None) =>
                '{ SqlSetOperator.Union(None) }
            case SqlSetOperator.Union(Some(SqlQuantifier.All)) =>
                '{ SqlSetOperator.Union(Some(SqlQuantifier.All)) }
            case SqlSetOperator.Except(None) =>
                '{ SqlSetOperator.Except(None) }
            case SqlSetOperator.Except(Some(SqlQuantifier.All)) =>
                '{ SqlSetOperator.Except(Some(SqlQuantifier.All)) }
            case SqlSetOperator.Intersect(None) =>
                '{ SqlSetOperator.Intersect(None) }
            case SqlSetOperator.Intersect(Some(SqlQuantifier.All)) =>
                '{ SqlSetOperator.Intersect(Some(SqlQuantifier.All)) }
            case other =>
                queryError(s"unsupported set operator `${other.toString}`")

    private def compileSetOperation(
        term: Term,
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int,
        operator: SqlSetOperator
    ): QueryState =
        val queryScope = overrideScopeId.getOrElse(freshScope())
        val leftState = withScopeOverride(None):
            compileQuery(receiverOf(call), outerEnv, level)
        val rightTerm = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError(s"expects a query argument for `${call.name}`"))
        val rightState = withScopeOverride(None):
            compileQuery(rightTerm, outerEnv, level)
        if shapeColumnCount(leftState.outputShape) != shapeColumnCount(rightState.outputShape) then
            semanticError(
                call.name,
                "Queries used in `union`, `except`, or `intersect` must have the same number of columns.",
                originOf(term)
            )
        val leftExpr = queryAstExpr(leftState.ast)
        val rightExpr = queryAstExpr(rightState.ast)
        val operatorExpr = setOperatorExpr(operator)
        val ast: Expr[SqlQuery.Set] = '{
            SqlQuery.Set(
                $leftExpr,
                $operatorExpr,
                None,
                $rightExpr,
                Nil,
                None
            )
        }
        val shape = leftState.outputShape
        val binding = setRowBinding(shape, level)
        QueryState(
            ast = QueryAst.Set(ast),
            currentRow = binding,
            outputShape = shape,
            level = level,
            scopeId = queryScope,
            size = QuerySize.ManyRows,
            grouping = None,
            projectionKind = combineKind(flattenRow(binding).map(_.kind)),
            outerKind = combineKind(List(leftState.outerKind, rightState.outerKind)),
            mapped = true,
            distinctProjection = false,
            isSetQuery = true,
            hasSortBy = false,
            usesAggregate = leftState.usesAggregate || rightState.usesAggregate,
            usesWindow = leftState.usesWindow || rightState.usesWindow,
            hasLock = false
        )

    private final case class CteDefinition(
        name: String,
        columns: List[String],
        query: Expr[SqlQuery],
        outputShape: RowTree[ColumnInfo],
        outerKind: ExprKind
    )

    private def columnAliasesOf(shape: RowTree[ColumnInfo]): List[String] =
        flattenRow(shape).map(_.alias)

    private def compileWithBuilderBody(
        body: Term,
        params: List[Symbol],
        definitions: List[CteDefinition],
        baseRefs: Map[Symbol, CteInfo],
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int,
        clearScope: Boolean
    ): QueryState =
        val refs = definitions.map: definition =>
            CteInfo(definition.name, definition.outputShape)
        def compileBody(): QueryState =
            if clearScope then
                withScopeOverride(None):
                    compileQuery(body, outerEnv, level)
            else
                compileQuery(body, outerEnv, level)
        if params.length == 1 && params.head.flags.is(Flags.Synthetic) then
            withTupleTableRefs(Map(params.head -> refs)):
                withTableRefs(baseRefs):
                    compileBody()
        else
            val paramRefs = params.zip(refs).map:
                (param, ref) => param -> ref
            withTableRefs(baseRefs ++ paramRefs.toMap):
                compileBody()

    private def collectWithBuilderItems(
        term: Term,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        baseRefs: Map[Symbol, CteInfo],
        level: Int
    ): List[CteDefinition] =
        val call = decomposeCall(normalizeTerm(term, Map.empty))
            .getOrElse(queryError("received an invalid WITH query builder"))
        call.name match
            case "withQuery" =>
                val baseQuery = call.argLists.headOption.flatMap(_.headOption)
                    .getOrElse(queryError("expects a query for `withQuery`"))
                val state = withTableRefs(baseRefs):
                    withScopeOverride(None):
                        compileQuery(baseQuery, outerEnv, level)
                val query = queryAstExpr(state.ast)
                val columns = columnAliasesOf(state.outputShape)
                List(CteDefinition("cte1", columns, query, state.outputShape, state.outerKind))
            case "add" =>
                val receiver = call.receiver
                    .getOrElse(queryError("expects a WITH query builder receiver for `add`"))
                val previous = collectWithBuilderItems(receiver, outerEnv, baseRefs, level)
                val (params, body) = findLambda(call)
                validateCallbackArity(previous.length, params)
                val state = compileWithBuilderBody(
                    body,
                    params,
                    previous,
                    baseRefs,
                    outerEnv,
                    level,
                    clearScope = true
                )
                val query = queryAstExpr(state.ast)
                val columns = columnAliasesOf(state.outputShape)
                val name = s"cte${previous.length + 1}"
                previous :+ CteDefinition(name, columns, query, state.outputShape, state.outerKind)
            case other =>
                queryError(s"received an unsupported WITH query builder method `$other`")

    private def compileWithBuilderQuery(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val receiver = call.receiver
            .getOrElse(queryError("expects a WITH query builder receiver for `query`"))
        val baseRefs = tableRefs
        val definitions = collectWithBuilderItems(receiver, outerEnv, baseRefs, level)
        val (params, body) = findLambda(call)
        validateCallbackArity(definitions.length, params)
        val mainState = compileWithBuilderBody(
            body,
            params,
            definitions,
            baseRefs,
            outerEnv,
            level,
            clearScope = false
        )
        val finalQuery = queryAstExpr(mainState.ast)
        val withItems = definitions.map: definition =>
            val name = Expr(definition.name)
            val columns = listOfStrings(definition.columns)
            '{ SqlWithItem($name, $columns, ${definition.query}) }
        val itemList = withItems match
            case head :: tail =>
                nonEmptyListOf(head, tail)
            case Nil =>
                queryError("expects at least one WITH item")
        val withAst: Expr[SqlQuery.With] = '{
            SqlQuery.With(false, $itemList, $finalQuery)
        }
        mainState.copy(
            ast = QueryAst.With(withAst, mainState.ast),
            outerKind = combineKind(mainState.outerKind :: definitions.map(_.outerKind))
        )

    private def connectByTypeArgs(tpe: TypeRepr): Option[List[TypeRepr]] =
        baseTypeArgs(
            tpe,
            "sqala.static.dsl.statement.query.ConnectBy"
        ).filter(_.length == 2)

    private def isConnectByTerm(term: Term): Boolean =
        term.tpe.widen.dealias.typeSymbol ==
            Symbol.requiredClass("sqala.static.dsl.statement.query.ConnectBy")

    private def retypeShape(
        shape: RowTree[ColumnInfo],
        target: TypeRepr
    ): RowTree[ColumnInfo] =
        val normalized = normalizeSqlType(target)
        namedTupleInfo(normalized) match
            case Some((labels, types)) =>
                shape match
                    case RowTree.Struct(fields) =>
                        RowTree.Struct(labels.zip(types).map:
                            (label, fieldType) =>
                                val child = fields.find(_._1 == label).map(_._2)
                                    .getOrElse(queryError(s"could not resolve projected field `$label`"))
                                label -> retypeShape(child, fieldType)
                        )
                    case _ =>
                        shape
            case None =>
                tupleTypeElements(normalized) match
                    case Some(types) =>
                        shape match
                            case RowTree.TupleValue(elements) if elements.length == types.length =>
                                RowTree.TupleValue(elements.zip(types).map(retypeShape))
                            case _ =>
                                shape
                    case None =>
                        val symbol = normalized.dealias.typeSymbol
                        if symbol.flags.is(Flags.Case) && !symbol.fullName.startsWith("scala.") then
                            shape match
                                case RowTree.Struct(fields) =>
                                    RowTree.Struct(fields.map:
                                        (name, child) =>
                                            val fieldType = symbol.caseFields.find(_.name == name)
                                                .map(normalized.memberType)
                                            name -> fieldType.fold(child)(retypeShape(child, _))
                                    )
                                case _ =>
                                    shape
                        else
                            shape match
                                case RowTree.Leaf(ColumnInfo(alias, _)) =>
                                    RowTree.Leaf(ColumnInfo(alias, normalized))
                                case _ =>
                                    shape

    private def compileConnectByMap(
        term: Term,
        mapCall: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val ops = ListBuffer.empty[Call]
        var current = mapCall.receiver
            .getOrElse(queryError("expects a recursive query receiver for `map`"))
        var connectByCall: Option[Call] = None
        while connectByCall.isEmpty do
            val opCall = decomposeCall(dereference(current))
                .getOrElse(queryError("received an unsupported recursive query receiver"))
            opCall.name match
                case "connectBy" =>
                    connectByCall = Some(opCall)
                case "startWith" | "maxDepth" | "preMap" =>
                    ops += opCall
                    current = opCall.receiver
                        .getOrElse(queryError(s"expects a recursive query receiver for `${opCall.name}`"))
                case other =>
                    queryError(s"received an unsupported recursive query method `$other`")
        val cbCall = connectByCall.get
        val baseTerm = cbCall.receiver
            .getOrElse(queryError("expects a query receiver for `connectBy`"))
        val baseState = compileQuery(baseTerm, outerEnv, level)
        val baseAst = selectAstOf(baseState)
        val stepAlias = nextTableAlias()
        var connectOuterKind = baseState.outerKind
        val (cbParams, cbBody) = findLambda(cbCall)
        if cbParams.length != 2 then
            queryError("`connectBy` callback expects two row parameters")
        val priorBinding = shapeToBinding(baseState.outputShape, stepAlias, level)
        val cbEnv = outerEnv ++ Map(
            cbParams(0) -> baseState.currentRow,
            cbParams(1) -> priorBinding
        )
        val condition = withCallbackParams(freshScope(), cbParams):
            val metadata = expressionMetadata(cbEnv, cbCall.name, level)
            val compiled = compileExpr(cbBody, metadata)
            validateSimpleClause(compiled, metadata)
            connectOuterKind = combineOuterKindRaw(connectOuterKind, compiled.kind, level)
            compiled.expr

        var carriedShape = baseState.outputShape
        var seedItems: Option[Expr[NonEmptyList[SqlSelectItem]]] = None
        var stepItems: Option[Expr[NonEmptyList[SqlSelectItem]]] = None
        var levelColumnName = s"c${columnAliasesOf(carriedShape).length + 1}"

        val preMapOps = ops.filter(_.name == "preMap").toList
        if preMapOps.length > 1 then
            queryError("`preMap` can only be specified once")
        preMapOps.headOption.foreach: op =>
            val lambdas = op.argLists.flatten.flatMap(extractLambda)
            val (seedParams, seedBody) = lambdas.headOption
                .getOrElse(queryError("expects seed and step callbacks for `preMap`"))
            val (stepParams, stepBody) = lambdas.drop(1).headOption
                .getOrElse(queryError("expects seed and step callbacks for `preMap`"))
            if seedParams.length != 1 || stepParams.length != 3 then
                queryError("`preMap` callbacks expect a seed row and a step row with level")
            val seedEnv = outerEnv + (seedParams(0) -> baseState.currentRow)
            val seedType = seedBody.tpe.widen
            val seedMetadata = expressionMetadata(seedEnv, "preMap", level, inMapProjection = true)
            val seedProjected = withCallbackParams(freshScope(), seedParams):
                compileProjectionValue(seedBody, seedEnv, seedType, seedMetadata)
            val (seedShape, compiledSeedItems) = projectRow(seedProjected, "preMap")
            val carriedType = connectByTypeArgs(op.tpe).map(_(1)).getOrElse(seedType)
            carriedShape = retypeShape(seedShape, carriedType)
            levelColumnName = s"c${columnAliasesOf(carriedShape).length + 1}"
            val previousBinding = shapeToBinding(seedShape, stepAlias, level)
            val nextLevelExpr: Expr[SqlExpr] = '{
                SqlExpr.Binary(
                    SqlExpr.Column(Some($stepAlias), ${Expr(levelColumnName)}),
                    SqlBinaryOperator.Plus,
                    SqlExpr.NumberLiteral(1)
                )
            }
            val stepEnv: Map[Symbol, RowTree[ScalarExpr]] = outerEnv ++ Map(
                stepParams(0) -> baseState.currentRow,
                stepParams(1) -> previousBinding,
                stepParams(2) -> RowTree.Leaf(
                    ScalarExpr(
                        nextLevelExpr,
                        TypeRepr.of[Int],
                        kind = ExprKind.Column(level),
                        columnName = Some(levelColumnName)
                    )
                )
            )
            val stepType = stepBody.tpe.widen
            val stepMetadata = expressionMetadata(stepEnv, "preMap", level, inMapProjection = true)
            val stepProjected = withCallbackParams(freshScope(), stepParams):
                compileProjectionValue(stepBody, stepEnv, stepType, stepMetadata)
            val (stepShape, compiledStepItems) = projectRow(stepProjected, "preMap")
            if columnAliasesOf(stepShape).length != columnAliasesOf(carriedShape).length then
                queryError("`preMap` seed and step projections must have the same column count")
            seedItems = Some(compiledSeedItems)
            stepItems = Some(compiledStepItems)

        val startConditions = ListBuffer.empty[Expr[SqlExpr]]
        ops.toList.filter(_.name == "startWith").foreach: op =>
            val (params, body) = findLambda(op)
            if params.length != 1 then
                queryError("`startWith` callback expects one row parameter")
            val env = outerEnv + (params(0) -> baseState.currentRow)
            withCallbackParams(freshScope(), params):
                val metadata = expressionMetadata(env, op.name, level)
                val compiled = compileExpr(body, metadata)
                validateSimpleClause(compiled, metadata)
                startConditions += compiled.expr
                connectOuterKind = combineOuterKindRaw(connectOuterKind, compiled.kind, level)

        val depthTerms = ops.toList.filter(_.name == "maxDepth").map: op =>
            op.argLists.flatten.headOption
                .getOrElse(queryError("expects a depth value for `maxDepth`"))
        depthTerms.foreach: depthTerm =>
            constantIntValue(depthTerm).foreach: value =>
                if value < 0 then
                    semanticError(
                        "maxDepth",
                        "Depth must not be negative.",
                        originOf(depthTerm)
                    )
        val stepConditions = ListBuffer.empty[Expr[SqlExpr]]
        if depthTerms.nonEmpty then
            val depthExpr: Expr[SqlExpr] =
                val literalDepths = depthTerms.map: term =>
                    strip(term) match
                        case Literal(IntConstant(value)) =>
                            Some(value)
                        case _ =>
                            None
                if literalDepths.forall(_.isDefined) then
                    val maxDepth = literalDepths.flatten.max
                    '{ SqlExpr.NumberLiteral[Int](${Expr(maxDepth)}) }
                else
                    val depthExprs = depthTerms.map(_.asExprOf[Int])
                    val maxDepthExpr = depthExprs.reduceLeft: (left, right) =>
                        '{ math.max($left, $right) }
                    '{ SqlExpr.NumberLiteral[Int]($maxDepthExpr) }
            val levelExpr: Expr[SqlExpr] = '{
                SqlExpr.Column(Some($stepAlias), ${Expr(levelColumnName)})
            }
            stepConditions += '{
                SqlExpr.Binary($levelExpr, SqlBinaryOperator.LessThanEqual, $depthExpr)
            }

        val finalAlias = nextTableAlias()
        val (mapParams, mapBody) = findLambda(mapCall)
        if mapParams.length != 2 then
            queryError("`map` callback expects the carried row and the level")
        val finalCarriedBinding = shapeToBinding(carriedShape, finalAlias, level)
        val finalLevelExpr: Expr[SqlExpr] = '{
            SqlExpr.Column(Some($finalAlias), ${Expr(levelColumnName)})
        }
        val mapEnv: Map[Symbol, RowTree[ScalarExpr]] = outerEnv ++ Map(
            mapParams(0) -> finalCarriedBinding,
            mapParams(1) -> RowTree.Leaf(
                ScalarExpr(
                    finalLevelExpr,
                    TypeRepr.of[Int],
                    kind = ExprKind.Column(level),
                    columnName = Some(levelColumnName)
                )
            )
        )
        val resultType = queryRowType(term.tpe)
            .getOrElse(queryError("could not determine the mapped row type"))
        val finalScope = freshScope()
        val (projected, projectedLeaves, mapSize) = withCallbackParams(finalScope, mapParams):
            val metadata = expressionMetadata(
                mapEnv,
                mapCall.name,
                level,
                inMapProjection = true
            )
            val projectedRow = compileProjectionValue(mapBody, mapEnv, resultType, metadata)
            val leaves = flattenRow(projectedRow)
            val size = evaluateMapProjectionSize(leaves, mapCall.name, level)
            (projectedRow, leaves, size)
        val (outputShape, selectItems) = projectRow(projected, "map")

        val seedLevelItem: Expr[SqlSelectItem] = '{
            SqlSelectItem.Expr(
                SqlExpr.NumberLiteral(1),
                Some(${Expr(levelColumnName)})
            )
        }
        val stepLevelExpr: Expr[SqlExpr] = '{
            SqlExpr.Binary(
                SqlExpr.Column(Some($stepAlias), ${Expr(levelColumnName)}),
                SqlBinaryOperator.Plus,
                SqlExpr.NumberLiteral(1)
            )
        }
        val stepLevelItem: Expr[SqlSelectItem] = '{
            SqlSelectItem.Expr($stepLevelExpr, Some(${Expr(levelColumnName)}))
        }
        val seedBaseItems = seedItems match
            case Some(items) =>
                items
            case None =>
                '{ $baseAst.select }
        val stepBaseItems = stepItems match
            case Some(items) =>
                items
            case None =>
                '{ $baseAst.select }
        val seedAst0: Expr[SqlQuery.Select] = '{
            val current = $baseAst
            current.copy(select = $seedBaseItems :+ $seedLevelItem)
        }
        val seedAst = startConditions.foldLeft(seedAst0)((ast, cond) => addWhere(ast, cond))
        val cteRef: Expr[SqlTable] = '{
            SqlTable.Ident(
                "cte1",
                Some(SqlTableAlias($stepAlias, Nil)),
                None,
                None,
                None
            )
        }
        val stepAst0: Expr[SqlQuery.Select] = '{
            val current = $baseAst
            current.copy(
                select = $stepBaseItems :+ $stepLevelItem,
                from = current.from.map: table =>
                    SqlTable.Join(
                        table,
                        SqlJoinType.Inner,
                        $cteRef,
                        Some(SqlJoinCondition.On($condition))
                    )
            )
        }
        val stepAst = stepConditions.foldLeft(stepAst0)((ast, cond) => addWhere(ast, cond))
        val unionAst: Expr[SqlQuery] = '{
            SqlQuery.Set(
                $seedAst,
                SqlSetOperator.Union(Some(SqlQuantifier.All)),
                None,
                $stepAst,
                Nil,
                None
            )
        }
        val withColumns = columnAliasesOf(carriedShape) :+ levelColumnName
        val withItem: Expr[SqlWithItem] = '{
            SqlWithItem("cte1", ${listOfStrings(withColumns)}, $unionAst)
        }
        val finalSelect: Expr[SqlQuery.Select] = '{
            SqlQuery.Select(
                None,
                $selectItems,
                List(
                    SqlTable.Ident(
                        "cte1",
                        Some(SqlTableAlias($finalAlias, Nil)),
                        None,
                        None,
                        None
                    )
                ),
                None,
                None,
                None,
                Nil,
                None,
                Nil,
                None,
                None
            )
        }
        val withAst: Expr[SqlQuery.With] = '{
            SqlQuery.With(
                true,
                new NonEmptyList[SqlWithItem]($withItem, Nil),
                $finalSelect
            )
        }
        val finalProjectionKind = combineKind(projectedLeaves.map(_.kind))
        QueryState(
            ast = QueryAst.With(withAst, QueryAst.Select(finalSelect)),
            currentRow = projected,
            outputShape = outputShape,
            level = level,
            scopeId = finalScope,
            size = mapSize,
            grouping = None,
            projectionKind = finalProjectionKind,
            outerKind = combineKind(List(connectOuterKind, excludeCurrentLevelKind(finalProjectionKind, level))),
            mapped = true,
            distinctProjection = false,
            isSetQuery = false,
            hasSortBy = false,
            usesAggregate = hasAgg(finalProjectionKind),
            usesWindow = hasWindow(finalProjectionKind)
        )

    private final case class DmlEntityInfo(
        entityType: TypeRepr,
        tableName: String,
        fields: List[String],
        columns: List[String],
        fieldToColumn: Map[String, String],
        rowBinding: RowTree[ScalarExpr]
    )

    private def dmlEntityInfo(
        entityType: TypeRepr,
        alias: Expr[String]
    ): DmlEntityInfo =
        val (metadata, binding) = entityRowBinding(entityType, alias, 0, "entity")
        val pairs = metadata.fields.toList.zip(metadata.columns.toList)
        DmlEntityInfo(
            entityType.dealias,
            metadata.tableName,
            metadata.fields.toList,
            metadata.columns.toList,
            pairs.toMap,
            binding
        )

    private def compileEntityWhere(
        call: Call,
        entity: DmlEntityInfo
    ): Expr[SqlExpr] =
        val (params, body) = findLambda(call)
        val env = bindParams(entity.rowBinding, params)
        withCallbackParams(freshScope(), params):
            val metadata = expressionMetadata(env, "where", 0)
            val compiled = compileExpr(body, metadata)
            validateSimpleClause(compiled, metadata)
            compiled.expr

    private def entityTableIdent(entity: DmlEntityInfo): Expr[SqlTable.Ident] =
        '{
            SqlTable.Ident(
                ${Expr(entity.tableName)},
                Some(SqlTableAlias("t1", Nil)),
                None,
                None,
                None
            )
        }

    private def projectionTerms(
        term: Term,
        valueType: TypeRepr,
        operation: String
    ): List[Term] =
        val normalized = normalizeSqlType(valueType)
        namedTupleInfo(normalized) match
            case Some((labels, _)) =>
                extractNamedTupleTerms(dereference(term), labels.length, operation)
            case None =>
                tupleTypeElements(normalized) match
                    case Some(types) if types.nonEmpty =>
                        extractDirectTupleTerms(dereference(term), types.length, operation)
                    case _ =>
                        List(dereference(term))

    private def columnReferenceName(
        term: Term,
        env: Map[Symbol, RowTree[ScalarExpr]],
        entity: DmlEntityInfo,
        operation: String
    ): String =
        dereference(term) match
            case Select(qualifier, fieldName) if resolveRow(qualifier, env).isDefined =>
                entity.fieldToColumn.getOrElse(
                    fieldName,
                    queryError(s"could not resolve column for field `$fieldName` in `$operation`")
                )
            case _ =>
                queryError(s"expects a column reference for `$operation`")

    private final case class InsertBuilderState(
        entity: DmlEntityInfo,
        selectedColumns: List[String],
        selectedType: Option[TypeRepr],
        mode: Option[Expr[SqlInsertMode]]
    )

    private def compileInsertRows[Row: Type](
        argument: Term,
        rowExpr: Expr[Row] => Expr[List[SqlExpr]]
    ): Expr[List[List[SqlExpr]]] =
        seqElementType(argument.tpe) match
            case Some(_) =>
                val sequenceExpr = argument.asExprOf[scala.collection.Seq[Row]]
                '{
                    $sequenceExpr.toList.map: item =>
                        ${ rowExpr('item) }
                }
            case None =>
                val rowValue = argument.asExprOf[Row]
                '{ List(${ rowExpr(rowValue) }) }

    private def compileSelectedInsertRows(
        valueType: TypeRepr,
        argument: Term
    ): Expr[List[List[SqlExpr]]] =
        valueType.asType match
            case '[rowType] =>
                val converter = Expr.summon[AsSqlExprs[rowType]].getOrElse(
                    queryError(
                        s"insert values of type ${Type.show[rowType]} cannot be converted to SQL values"
                    )
                )
                compileInsertRows[rowType](
                    argument,
                    row => '{ $converter.asSqlExprs($row, false) }
                )

    private def compileEntityInsertRows(
        entity: DmlEntityInfo,
        argument: Term
    ): Expr[List[List[SqlExpr]]] =
        val entityType = entity.entityType
        entityType.asType match
            case '[entityTypeVal] =>
                val fields = entity.fields.map: fieldName =>
                    entityType.typeSymbol.caseFields.find(_.name == fieldName).getOrElse(
                        queryError(s"could not resolve field `$fieldName` of entity")
                    )
                val fieldTypes = fields.map(field => entityType.memberType(field))
                val tupleType = tupleTypeOf(fieldTypes)
                tupleType.asType match
                    case '[tupleElements] =>
                        val converter = Expr.summon[AsSqlExprs[tupleElements]].getOrElse(
                            queryError(
                                s"insert values of type ${Type.show[entityTypeVal]} cannot be converted to SQL values"
                            )
                        )
                        compileInsertRows[entityTypeVal](
                            argument,
                            row => asSqlExprsOfTuple(row, fields, converter)
                        )

    private def compileInsertValuesMode(
        state: InsertBuilderState,
        argument: Term
    ): Expr[SqlInsertMode] =
        val rowsExpr = state.selectedType match
            case Some(valueType) =>
                compileSelectedInsertRows(valueType, argument)
            case None =>
                compileEntityInsertRows(state.entity, argument)
        '{
            val rows = $rowsExpr
            require(rows.nonEmpty, "`insert` requires at least one row.")
            val nonEmptyRows = rows.map: row =>
                require(row.nonEmpty, "`insert` requires at least one selected column.")
                new NonEmptyList[SqlExpr](row.head, row.tail)
            SqlInsertMode.Values(
                new NonEmptyList[NonEmptyList[SqlExpr]](nonEmptyRows.head, nonEmptyRows.tail)
            )
        }

    private def parseInsertBuilder(term: Term): InsertBuilderState =
        val normalized = normalizeTerm(term, Map.empty)
        val call = decomposeCall(dereference(normalized))
            .getOrElse(queryError("received an unsupported insert builder"))
        call.name match
            case "insert" =>
                val entityType = baseTypeArgs(
                    normalized.tpe,
                    "sqala.static.dsl.statement.dml.Insert"
                ).flatMap(_.headOption).getOrElse(
                    queryError("could not determine the insert entity type")
                )
                val entity = dmlEntityInfo(entityType, '{ "t1" })
                InsertBuilderState(entity, Nil, None, None)
            case "apply" =>
                val receiver = call.receiver.getOrElse(
                    queryError("expects an insert builder receiver for `apply`")
                )
                val state = parseInsertBuilder(receiver)
                val (params, body) = findLambda(call)
                val env = bindParams(state.entity.rowBinding, params)
                val selectedType = baseTypeArgs(
                    call.tpe,
                    "sqala.static.dsl.statement.dml.Insert"
                ).flatMap(_.headOption).getOrElse(
                    queryError("could not determine the insert column types")
                )
                val elements = projectionTerms(body, selectedType, "insert")
                val selectedColumns = elements.map: element =>
                    columnReferenceName(element, env, state.entity, "insert")
                if selectedColumns.isEmpty then
                    semanticError("insert", "`insert` requires at least one column.", originOf(body))
                val duplicate = selectedColumns
                    .groupBy(identity)
                    .collectFirst { case (name, occurrences) if occurrences.length > 1 => name }
                duplicate.foreach: name =>
                    semanticError(
                        "insert",
                        s"""Column "$name" is specified more than once.""",
                        originOf(body)
                    )
                state.copy(
                    selectedColumns = selectedColumns,
                    selectedType = Some(selectedType)
                )
            case "values" =>
                val receiver = call.receiver.getOrElse(
                    queryError("expects an insert builder receiver for `values`")
                )
                val state = parseInsertBuilder(receiver)
                if state.mode.nonEmpty then
                    queryError("insert data source can only be specified once")
                val argument = call.argLists.flatten.headOption.getOrElse(
                    queryError("expects values for `values`")
                )
                val withColumns =
                    if state.selectedType.isEmpty then
                        state.copy(selectedColumns = state.entity.columns)
                    else state
                withColumns.copy(mode = Some(compileInsertValuesMode(withColumns, argument)))
            case "query" =>
                val receiver = call.receiver.getOrElse(
                    queryError("expects an insert builder receiver for `query`")
                )
                val state = parseInsertBuilder(receiver)
                if state.mode.nonEmpty then
                    queryError("insert data source can only be specified once")
                val queryTerm = call.argLists.flatten.headOption.getOrElse(
                    queryError("expects a query for `query`")
                )
                val queryState = withScopeOverride(None):
                    compileQuery(queryTerm, Map.empty, 0)
                val selectedColumns =
                    if state.selectedType.isDefined then state.selectedColumns
                    else state.entity.columns
                if shapeColumnCount(queryState.outputShape) != selectedColumns.length then
                    semanticError(
                        "query",
                        "The query must provide the same number of columns as the `insert` selection.",
                        originOf(queryTerm)
                    )
                val queryExpr = queryAstExpr(queryState.ast)
                val mode: Expr[SqlInsertMode] = '{
                    SqlInsertMode.Subquery($queryExpr)
                }
                state.copy(selectedColumns = selectedColumns, mode = Some(mode))
            case other =>
                queryError(s"received an unsupported insert builder method `$other`")

    private def buildInsertStatement(state: InsertBuilderState): Expr[SqlStatement] =
        val tableExpr: Expr[SqlTable.Ident] = '{
            SqlTable.Ident(${Expr(state.entity.tableName)}, None, None, None, None)
        }
        val columnsExpr = listOfStrings(state.selectedColumns)
        val modeExpr = state.mode match
            case Some(mode) =>
                mode
            case None =>
                '{
                    (throw new IllegalArgumentException(
                        "requirement failed: `insert` requires at least one row."
                    )): SqlInsertMode
                }
        '{
            SqlStatement.Insert($tableExpr, $columnsExpr, $modeExpr): SqlStatement
        }

    private final case class CompiledUpdatePair(
        pair: Expr[SqlUpdateSetPair],
        columnName: String,
        origin: ExprOrigin
    )

    private def compileUpdatePairs(
        body: Term,
        env: Map[Symbol, RowTree[ScalarExpr]],
        entity: DmlEntityInfo
    ): List[CompiledUpdatePair] =
        val elements = projectionTerms(body, body.tpe.widen, "set")
        elements.map: element =>
            val assignmentOrigin = originOf(element)
            val call = decomposeCall(dereference(element)).getOrElse(
                queryError("expects a column assignment for `set`")
            )
            if call.name != ":=" then
                queryError("expects a column assignment for `set`")
            val arguments = explicitCallArguments(call)
            val left = arguments.headOption.getOrElse(
                queryError("expects a target column for `:=`")
            )
            val right = arguments.lift(1).getOrElse(
                queryError("expects an assigned value for `:=`")
            )
            val columnName = columnReferenceName(left, env, entity, "set")
            val metadata = expressionMetadata(
                env,
                "set",
                0
            )
            val valueCompiled =
                if isQueryTerm(dereference(right)) then
                    compileSubqueryExpr(right, metadata, originOf(right))
                else compileExpr(right, metadata)
            validateSimpleClause(valueCompiled, metadata)
            val pair: Expr[SqlUpdateSetPair] = '{
                SqlUpdateSetPair(${Expr(columnName)}, ${valueCompiled.expr})
            }
            CompiledUpdatePair(pair, columnName, assignmentOrigin)

    private final case class UpdateBuilderState(
        entity: DmlEntityInfo,
        setPairs: List[Expr[SqlUpdateSetPair]],
        assignedColumns: List[String],
        where: Option[Expr[SqlExpr]]
    )

    private def parseUpdateBuilder(term: Term): UpdateBuilderState =
        val normalized = normalizeTerm(term, Map.empty)
        val call = decomposeCall(dereference(normalized))
            .getOrElse(queryError("received an unsupported update builder"))
        call.name match
            case "update" =>
                val entityType = baseTypeArgs(
                    normalized.tpe,
                    "sqala.static.dsl.statement.dml.Update"
                ).flatMap(_.headOption).getOrElse(
                    queryError("could not determine the update entity type")
                )
                aliasCount = '{ 1 }
                val entity = dmlEntityInfo(entityType, '{ "t1" })
                UpdateBuilderState(entity, Nil, Nil, None)
            case "set" =>
                val receiver = call.receiver.getOrElse(
                    queryError("expects an update builder receiver for `set`")
                )
                val state = parseUpdateBuilder(receiver)
                val (params, body) = findLambda(call)
                val env = bindParams(state.entity.rowBinding, params)
                val pairs = withCallbackParams(freshScope(), params):
                    compileUpdatePairs(body, env, state.entity)
                val seen = scala.collection.mutable.Set.empty[String]
                pairs.foreach: pair =>
                    if state.assignedColumns.contains(pair.columnName) || !seen.add(pair.columnName) then
                        semanticError(
                            "set",
                            s"""Column "${pair.columnName}" is specified more than once.""",
                            pair.origin
                        )
                state.copy(
                    setPairs = state.setPairs ++ pairs.map(_.pair),
                    assignedColumns = state.assignedColumns ++ pairs.map(_.columnName)
                )
            case "where" =>
                val receiver = call.receiver.getOrElse(
                    queryError("expects an update builder receiver for `where`")
                )
                val state = parseUpdateBuilder(receiver)
                val condition = compileEntityWhere(call, state.entity)
                state.copy(where = Some(mergeConditions(state.where, condition)))
            case other =>
                queryError(s"received an unsupported update builder method `$other`")

    private def buildUpdateStatement(state: UpdateBuilderState): Expr[SqlStatement] =
        state.setPairs match
            case Nil =>
                '{
                    (throw new IllegalArgumentException(
                        "requirement failed: `update` requires at least one `set` assignment."
                    )): SqlStatement
                }
            case head :: tail =>
                val setPairsExpr: Expr[NonEmptyList[SqlUpdateSetPair]] =
                    nonEmptyListOf(head, tail)
                val whereExpr = optionOf(state.where)
                val tableExpr = entityTableIdent(state.entity)
                '{
                    SqlStatement.Update($tableExpr, $setPairsExpr, $whereExpr): SqlStatement
                }

    private final case class DeleteBuilderState(
        entity: DmlEntityInfo,
        where: Option[Expr[SqlExpr]]
    )

    private def parseDeleteBuilder(term: Term): DeleteBuilderState =
        val normalized = normalizeTerm(term, Map.empty)
        val call = decomposeCall(dereference(normalized))
            .getOrElse(queryError("received an unsupported delete builder"))
        call.name match
            case "delete" =>
                val entityType = baseTypeArgs(
                    normalized.tpe,
                    "sqala.static.dsl.statement.dml.Delete"
                ).flatMap(_.headOption).getOrElse(
                    queryError("could not determine the delete entity type")
                )
                aliasCount = '{ 1 }
                DeleteBuilderState(dmlEntityInfo(entityType, '{ "t1" }), None)
            case "where" =>
                val receiver = call.receiver.getOrElse(
                    queryError("expects a delete builder receiver for `where`")
                )
                val state = parseDeleteBuilder(receiver)
                val condition = compileEntityWhere(call, state.entity)
                state.copy(where = Some(mergeConditions(state.where, condition)))
            case other =>
                queryError(s"received an unsupported delete builder method `$other`")

    private def buildDeleteStatement(state: DeleteBuilderState): Expr[SqlStatement] =
        val tableExpr = entityTableIdent(state.entity)
        val whereExpr = optionOf(state.where)
        '{
            SqlStatement.Delete($tableExpr, $whereExpr): SqlStatement
        }

    def compileStatementAst(statement: Expr[Any]): Expr[SqlStatement] =
        val term = statement.asTerm
        val tpe = term.tpe.widen.dealias
        if baseTypeArgs(tpe, "sqala.static.dsl.statement.dml.Insert").isDefined then
            buildInsertStatement(parseInsertBuilder(term))
        else if baseTypeArgs(tpe, "sqala.static.dsl.statement.dml.Update").isDefined then
            buildUpdateStatement(parseUpdateBuilder(term))
        else if baseTypeArgs(tpe, "sqala.static.dsl.statement.dml.Delete").isDefined then
            buildDeleteStatement(parseDeleteBuilder(term))
        else
            queryError("received an unsupported statement expression")

    private def compileMap(
        term: Term,
        call: Call,
        distinct: Boolean,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val state = compileQuery(receiverOf(call), outerEnv, level)
        val (params, body) = findLambda(call)
        val env = outerEnv ++ bindParams(state.currentRow, params)
        val resultType = queryRowType(term.tpe)
            .getOrElse(queryError("could not determine the mapped row type"))
        val operation = if distinct then "mapDistinct" else "map"
        val grouped = state.grouping.nonEmpty
        withCallbackParams(state.scopeId, params):
            val metadata = expressionMetadata(
                env,
                operation,
                level,
                grouping = state.grouping,
                inMapProjection = true
            )
            val projected = compileProjectionValue(body, env, resultType, metadata)
            val leaves = flattenRow(projected)
            val projectedKind = combineKind(leaves.map(_.kind))
            val nextSize =
                if grouped then
                    validateGroupedProjection(leaves, operation, level)
                    QuerySize.ManyRows
                else
                    evaluateMapProjectionSize(leaves, operation, level)
            val (shape, selectExpr) = projectRow(projected, operation)
            val mappedRow =
                if distinct then replaceRowLeafKinds(projected, ExprKind.Distinct(level))
                else projected
            val currentAst = selectAstOf(state)
            val ast: Expr[SqlQuery.Select] =
                if distinct then
                    '{
                        val current = $currentAst
                        current.copy(
                            select = $selectExpr,
                            quantifier = Some(SqlQuantifier.Distinct)
                        )
                    }
                else
                    '{
                        val current = $currentAst
                        current.copy(select = $selectExpr)
                    }
            state.copy(
                ast = QueryAst.Select(ast),
                currentRow = mappedRow,
                outputShape = shape,
                size = nextSize,
                projectionKind = projectedKind,
                outerKind = combineOuterKind(state, projectedKind, level),
                mapped = true,
                distinctProjection = distinct,
                isSetQuery = false,
                usesAggregate = hasAgg(projectedKind),
                usesWindow = hasWindow(projectedKind)
            )

    private def orderByUpdater(
        itemsExpr: Expr[List[SqlOrderingItem]],
        test: Option[Expr[Boolean]]
    ): Expr[List[SqlOrderingItem] => List[SqlOrderingItem]] =
        test match
            case Some(condition) =>
                '{
                    (current: List[SqlOrderingItem]) =>
                        if $condition then current ++ $itemsExpr else current
                }
            case None =>
                '{ (current: List[SqlOrderingItem]) => current ++ $itemsExpr }

    private def updateSelectOrderBy(
        ast: Expr[SqlQuery.Select],
        itemsExpr: Expr[List[SqlOrderingItem]],
        test: Option[Expr[Boolean]]
    ): Expr[SqlQuery.Select] =
        val updater = orderByUpdater(itemsExpr, test)
        '{
            val current = $ast
            current.copy(orderBy = $updater(current.orderBy))
        }

    private def updateSetOrderBy(
        ast: Expr[SqlQuery.Set],
        itemsExpr: Expr[List[SqlOrderingItem]],
        test: Option[Expr[Boolean]]
    ): Expr[SqlQuery.Set] =
        val updater = orderByUpdater(itemsExpr, test)
        '{
            val current = $ast
            current.copy(orderBy = $updater(current.orderBy))
        }

    private def updateOrderBy(
        ast: QueryAst,
        itemsExpr: Expr[List[SqlOrderingItem]],
        test: Option[Expr[Boolean]]
    ): QueryAst =
        ast match
            case QueryAst.Select(select) =>
                QueryAst.Select(updateSelectOrderBy(select, itemsExpr, test))
            case QueryAst.Set(set) =>
                QueryAst.Set(updateSetOrderBy(set, itemsExpr, test))
            case QueryAst.With(withAst, finalAst) =>
                val updatedFinal = updateOrderBy(finalAst, itemsExpr, test)
                val updatedWith: Expr[SqlQuery.With] = '{
                    val current = $withAst
                    current.copy(query = ${queryAstExpr(updatedFinal)})
                }
                QueryAst.With(updatedWith, updatedFinal)

    private final case class SortAnalysis(
        size: QuerySize,
        outerKind: ExprKind,
        usesAggregate: Boolean,
        usesWindow: Boolean
    )

    private def sortKindSite(
        items: List[CompiledOrdering],
        state: QueryState,
        kindPredicate: ExprKind => Boolean,
        leafSite: ScalarExpr => Option[ExprOrigin]
    ): Option[ExprOrigin] =
        val compiledItems = items.map(_.expr)
        compiledItems.iterator
            .flatMap(item => findKindSite(item, kind => kindPredicate(kind)).map(_.origin))
            .nextOption()
            .orElse(
                flattenRow(state.currentRow).iterator
                    .filter(leaf => kindPredicate(leaf.kind))
                    .flatMap(leaf => leafSite(leaf).orElse(leaf.origin))
                    .nextOption()
            )

    private def analyzeMappedSort(
        state: QueryState,
        items: List[CompiledOrdering],
        operation: String,
        level: Int
    ): QuerySize =
        val combined = combineKind(state.projectionKind :: items.map(_.expr.kind))
        def failSortSite(
            predicate: ExprKind => Boolean,
            leafSite: ScalarExpr => Option[ExprOrigin]
        ): Nothing =
            val site = sortKindSite(items, state, predicate, leafSite)
                .getOrElse(items.head.expr.origin)
            semanticError(operation, columnGroupingMessage(site), site)
        if hasTopLevelWindow(combined) && !hasTopLevelAggregate(combined) then
            QuerySize.ManyRows
        else if hasAgg(combined) then
            if hasUngroupedColumn(combined) then
                failSortSite(kind => hasUngroupedColumn(kind), _.ungroupedSite)
            else if hasColumnAtLevel(combined, level) then
                failSortSite(
                    kind => hasColumnAtLevel(kind, level),
                    _.columnSiteAt(level)
                )
            else
                aggregatedProjectionSize(combined, level)
        else if hasUngroupedColumn(combined) then
            failSortSite(kind => hasUngroupedColumn(kind), _.ungroupedSite)
        else
            QuerySize.ManyRows

    private def analyzeSortBy(
        state: QueryState,
        items: List[CompiledOrdering],
        operation: String,
        level: Int
    ): SortAnalysis =
        val compiledItems = items.map(_.expr)
        val sortKind = combineKind(compiledItems.map(_.kind))
        val nextSize =
            if state.grouping.nonEmpty then
                compiledItems.foreach: item =>
                    if isBareValue(item.kind) then
                        semanticError(operation, "Scalar values are not allowed in `sortBy`.", item.origin)
                    failOnGroupedKind(
                        item,
                        kind =>
                            hasUngroupedColumn(kind) ||
                                hasColumnAtLevel(kind, level),
                        operation
                    )
                    failOnKind(
                        item,
                        kind => aggNested(kind),
                        operation,
                        "Aggregate function calls cannot be nested."
                    )
                state.size
            else if state.distinctProjection then
                compiledItems.foreach: item =>
                    if item.kind != ExprKind.Distinct(level) then
                        semanticError(
                            operation,
                            "For `mapDistinct`, `sortBy` expressions must appear in `map`.",
                            item.origin
                        )
                state.size
            else if state.isSetQuery then
                compiledItems.foreach: item =>
                    if item.kind != ExprKind.Column(level) then
                        semanticError(
                            operation,
                            "Only current level columns can be used in `sortBy` of a set query.",
                            item.origin
                        )
                state.size
            else if state.mapped then
                compiledItems.foreach: item =>
                    if isBareValue(item.kind) then
                        semanticError(operation, "Scalar values are not allowed in `sortBy`.", item.origin)
                    failOnKind(
                        item,
                        kind => aggNested(kind),
                        operation,
                        "Aggregate function calls cannot be nested."
                    )
                val inferred = analyzeMappedSort(state, items, operation, level)
                if state.size == QuerySize.OneRow then QuerySize.OneRow else inferred
            else
                compiledItems.foreach: item =>
                    if isBareValue(item.kind) then
                        semanticError(operation, "Scalar values are not allowed in `sortBy`.", item.origin)
                    failOnKind(
                        item,
                        kind => hasAgg(kind),
                        operation,
                        "Aggregate functions are not allowed in `sortBy`."
                    )
                    failOnGroupedKind(
                        item,
                        kind => hasUngroupedColumn(kind),
                        operation
                    )
                    failOnKind(
                        item,
                        kind => aggNested(kind),
                        operation,
                        "Aggregate function calls cannot be nested."
                    )
                state.size
        SortAnalysis(
            nextSize,
            combineOuterKindRaw(state.outerKind, sortKind, level),
            state.usesAggregate || hasAgg(sortKind),
            state.usesWindow || hasWindow(sortKind)
        )

    private def compileSortByImpl(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int,
        state: QueryState,
        test: Option[Expr[Boolean]],
        validateOnly: Boolean,
        markUnconditional: Boolean,
        participatesInCardinality: Boolean
    ): QueryState =
        val (params, body) = findLambda(call)
        val env = outerEnv ++ bindParams(state.currentRow, params)
        withCallbackParams(state.scopeId, params):
            val metadata = expressionMetadata(
                env,
                call.name,
                level,
                grouping = state.grouping
            )
            val items = compileOrderingExprs(body, metadata)
            val analysis = analyzeSortBy(state, items, call.name, level)
            if validateOnly then state
            else
                val itemsExpr = listOf(items.map(_.item))
                val ast = updateOrderBy(state.ast, itemsExpr, test)
                val appliedSize =
                    if !participatesInCardinality || test.nonEmpty then state.size
                    else analysis.size
                state.copy(
                    ast = ast,
                    size = appliedSize,
                    outerKind = analysis.outerKind,
                    hasSortBy = markUnconditional || state.hasSortBy,
                    usesAggregate = analysis.usesAggregate,
                    usesWindow = analysis.usesWindow
                )

    private def compileSortBy(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val state = compileQuery(receiverOf(call), outerEnv, level)
        compileSortByImpl(
            call,
            outerEnv,
            level,
            state,
            None,
            validateOnly = false,
            markUnconditional = true,
            participatesInCardinality = true
        )

    private def compileSortByIf(
        call: Call,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val testTerm = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError("expects a condition for `sortByIf`"))
        val state = compileQuery(receiverOf(call), outerEnv, level)
        constantBoolean(testTerm) match
            case Some(true) =>
                compileSortByImpl(
                    call,
                    outerEnv,
                    level,
                    state,
                    None,
                    validateOnly = false,
                    markUnconditional = true,
                    participatesInCardinality = false
                )
            case Some(false) =>
                compileSortByImpl(
                    call,
                    outerEnv,
                    level,
                    state,
                    None,
                    validateOnly = true,
                    markUnconditional = false,
                    participatesInCardinality = false
                )
            case None =>
                val test = testTerm.asExprOf[Boolean]
                compileSortByImpl(
                    call,
                    outerEnv,
                    level,
                    state,
                    Some(test),
                    validateOnly = false,
                    markUnconditional = false,
                    participatesInCardinality = false
                )

    private def limitUpdater(
        kind: LimitKind,
        limitExpr: Expr[SqlExpr]
    ): Expr[Option[SqlLimit] => Option[SqlLimit]] =
        kind match
            case LimitKind.Take =>
                '{
                    (current: Option[SqlLimit]) =>
                        QueryCompiler.minFetch(current, $limitExpr, SqlFetchMode.Only)
                }
            case LimitKind.TakeWithTies =>
                '{
                    (current: Option[SqlLimit]) =>
                        QueryCompiler.minFetch(current, $limitExpr, SqlFetchMode.WithTies)
                }
            case LimitKind.Drop =>
                '{
                    (current: Option[SqlLimit]) =>
                        QueryCompiler.addOffset(current, $limitExpr)
                }

    private def updateSelectLimit(
        ast: Expr[SqlQuery.Select],
        kind: LimitKind,
        limitExpr: Expr[SqlExpr]
    ): Expr[SqlQuery.Select] =
        val updater = limitUpdater(kind, limitExpr)
        '{
            val current = $ast
            current.copy(limit = $updater(current.limit))
        }

    private def updateSetLimit(
        ast: Expr[SqlQuery.Set],
        kind: LimitKind,
        limitExpr: Expr[SqlExpr]
    ): Expr[SqlQuery.Set] =
        val updater = limitUpdater(kind, limitExpr)
        '{
            val current = $ast
            current.copy(limit = $updater(current.limit))
        }

    private def updateLimit(
        ast: QueryAst,
        kind: LimitKind,
        limitExpr: Expr[SqlExpr]
    ): QueryAst =
        ast match
            case QueryAst.Select(select) =>
                QueryAst.Select(updateSelectLimit(select, kind, limitExpr))
            case QueryAst.Set(set) =>
                QueryAst.Set(updateSetLimit(set, kind, limitExpr))
            case QueryAst.With(withAst, finalAst) =>
                val updatedFinal = updateLimit(finalAst, kind, limitExpr)
                val updatedWith: Expr[SqlQuery.With] = '{
                    val current = $withAst
                    current.copy(query = ${queryAstExpr(updatedFinal)})
                }
                QueryAst.With(updatedWith, updatedFinal)

    private def compileLimit(
        term: Term,
        call: Call,
        kind: LimitKind,
        outerEnv: Map[Symbol, RowTree[ScalarExpr]],
        level: Int
    ): QueryState =
        val state = compileQuery(receiverOf(call), outerEnv, level)
        if kind == LimitKind.TakeWithTies && !state.hasSortBy then
            semanticError(
                call.name,
                "`takeWithTies` requires `sortBy` on the same query.",
                originOf(term)
            )
        val argument = call.argLists.headOption.flatMap(_.headOption)
            .getOrElse(queryError(s"expects an integer argument for `${call.name}`"))
        constantIntValue(argument).foreach: value =>
            if value < 0 then
                val message = s"`${call.name}` must not be negative."
                semanticError(call.name, message, originOf(argument))
        val compiledLimit = compileExpr(
            argument,
            expressionMetadata(outerEnv, call.name, level)
        )
        val nextSize = kind match
            case LimitKind.Take =>
                constantIntValue(argument) match
                    case Some(0) | Some(1) =>
                        QuerySize.OneRow
                    case _ =>
                        state.size
            case LimitKind.TakeWithTies =>
                QuerySize.ManyRows
            case LimitKind.Drop =>
                state.size
        state.copy(
            ast = updateLimit(state.ast, kind, compiledLimit.expr),
            size = nextSize,
            outerKind = combineOuterKind(state, compiledLimit.kind, level)
        )

    private def projectionFieldTerm(parent: Term, name: String): Option[Term] =
        try
            val tpe = parent.tpe.widen.dealias.simplified
            val fieldSymbol = tpe.typeSymbol.caseFields.find(_.name == name)
            fieldSymbol.map(symbol => Select(parent, symbol))
        catch
            case _: Throwable =>
                None

    private def resolvedRowTerms(
        parentTerm: Term,
        row: RowTree[ScalarExpr]
    ): Option[List[(Term, ScalarExpr)]] =
        def loop(current: Term, currentRow: RowTree[ScalarExpr]): Option[List[(Term, ScalarExpr)]] =
            currentRow match
                case RowTree.Leaf(scalar) =>
                    Some(List(current -> scalar))
                case RowTree.Struct(fields) =>
                    fields.foldLeft(Option(List.empty[(Term, ScalarExpr)])):
                        (acc, field) =>
                            val (name, child) = field
                            for
                                currentTerms <- acc
                                fieldTerm <- projectionFieldTerm(current, name)
                                childTerms <- loop(fieldTerm, child)
                            yield currentTerms ++ childTerms
                case RowTree.TupleValue(elements) =>
                    elements.zipWithIndex.foldLeft(Option(List.empty[(Term, ScalarExpr)])):
                        (acc, element) =>
                            val (child, index) = element
                            for
                                currentTerms <- acc
                                fieldTerm <- projectionFieldTerm(current, s"_${index + 1}")
                                childTerms <- loop(fieldTerm, child)
                            yield currentTerms ++ childTerms
        loop(parentTerm, row)

    private def rebuildResolvedRow(
        row: RowTree[ScalarExpr],
        compiled: Iterator[ScalarExpr]
    ): RowTree[ScalarExpr] =
        row.map(_ => compiled.next())

    private def fallbackResolvedProjectionRow(
        row: RowTree[ScalarExpr],
        parentTerm: Term,
        metadata: ExpressionMetadata
    ): RowTree[ScalarExpr] =
        val parentOrigin = originWithTermDisplay(parentTerm)
        val updated = row.map: scalar =>
            val ungrouped = scalar.ungroupedSite.orElse(Some(parentOrigin))
            scalar.copy(
                origin = scalar.origin.orElse(Some(parentOrigin)),
                ungroupedSite = ungrouped,
                columnSite = scalar.columnSite.orElse(Some(parentOrigin)),
                columnSites =
                    if scalar.columnSites.nonEmpty then scalar.columnSites
                    else columnLevels(scalar.kind).map(level => level -> parentOrigin).toMap
            )
        if metadata.grouping.nonEmpty then
            flattenRow(updated)
                .find(leaf => hasUngroupedColumn(leaf.kind))
                .foreach: leaf =>
                    val origin = leaf.ungroupedSite.orElse(leaf.origin).getOrElse(parentOrigin)
                    semanticError(metadata.operation, columnGroupingMessage(origin), origin)
        updated

    private def compileResolvedProjectionRow(
        row: RowTree[ScalarExpr],
        parentTerm: Term,
        metadata: ExpressionMetadata
    ): RowTree[ScalarExpr] =
        val parentOrigin = originWithTermDisplay(parentTerm)
        def applyParentDisplay(origin: ExprOrigin): ExprOrigin =
            val withDisplay = parentOrigin.displayText.fold(origin)(text => originWithDisplay(origin, text))
            if hasSourcePosition(parentOrigin.pos) then withDisplay.copy(pos = parentOrigin.pos)
            else withDisplay
        resolvedRowTerms(parentTerm, row) match
            case Some(terms) =>
                val compiledLeaves = terms.map: (leafTerm, scalar) =>
                    val compiled = compileExpr(leafTerm, metadata)
                    val leaf = scalarFromCompiled(compiled, scalar.valueType, scalar.columnName)
                    leaf.copy(
                        origin = leaf.origin.map(applyParentDisplay),
                        ungroupedSite = leaf.ungroupedSite.map(applyParentDisplay),
                        columnSite = leaf.columnSite.map(applyParentDisplay),
                        columnSites = leaf.columnSites.map:
                            (level, origin) => level -> applyParentDisplay(origin)
                    )
                rebuildResolvedRow(row, compiledLeaves.iterator)
            case None =>
                fallbackResolvedProjectionRow(row, parentTerm, metadata)

    private def compileProjectionValue(
        term: Term,
        env: Map[Symbol, RowTree[ScalarExpr]],
        valueType: TypeRepr,
        metadata: ExpressionMetadata
    ): RowTree[ScalarExpr] =
        withInlineCallSite(term):
            compileProjectionValueInner(term, env, valueType, metadata)

    private def compileProjectionValueInner(
        term: Term,
        env: Map[Symbol, RowTree[ScalarExpr]],
        valueType: TypeRepr,
        metadata: ExpressionMetadata
    ): RowTree[ScalarExpr] =
        val stripped = dereference(term)
        resolveRow(stripped, env) match
            case Some(row @ RowTree.Struct(_)) =>
                compileResolvedProjectionRow(row, stripped, metadata)
            case Some(row @ RowTree.TupleValue(_)) =>
                compileResolvedProjectionRow(row, stripped, metadata)
            case Some(RowTree.Leaf(_)) | None =>
                compileCompositeRow(
                    term,
                    valueType,
                    metadata,
                    allowTuple = true,
                    tupleErrorMessage = "",
                    compileChild = (element, fieldType) =>
                        compileProjectionValue(element, env, fieldType, metadata),
                    compileLeaf = (leafTerm, leafType) =>
                        val compiled = compileExpr(leafTerm, metadata)
                        RowTree.Leaf(scalarFromCompiled(compiled, leafType))
                )