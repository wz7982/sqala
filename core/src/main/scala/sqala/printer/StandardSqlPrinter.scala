package sqala.printer

import sqala.ast.expr.*
import sqala.ast.group.{SqlGroup, SqlGroupingItem}
import sqala.ast.limit.{SqlFetch, SqlFetchMode, SqlFetchUnit, SqlLimit}
import sqala.ast.order.{SqlNullsOrdering, SqlOrdering, SqlOrderingItem}
import sqala.ast.quantifier.SqlQuantifier
import sqala.ast.statement.*
import sqala.ast.table.*
import sqala.ast.token.SqlUnsafeCustomToken
import sqala.ast.window.*
import sqala.util.|>

/**
 * Converts an AST into a dialect-specific SQL string.
 *
 * Subclasses customize quoting, escaping, and database-specific syntax
 * by overriding the relevant members and methods.
 *
 * `standardEscapeStrings` controls string literal escaping: `true` treats
 * backslashes literally (standard behavior, e.g. PostgreSQL, Oracle);
 * `false` uses backslashes as escape characters (e.g. MySQL).
 */
trait StandardSqlPrinter:
    /**
     * controls string literal escaping
     */
    val standardEscapeStrings: Boolean

    /**
     * The internal buffer that accumulates the generated output.
     */
    val sqlBuilder: StringBuilder = StringBuilder()

    /**
     * The character used as the left-hand quote for identifiers (default `"`).
     */
    val leftQuote: Char = '"'

    /**
     * The character used as the right-hand quote for identifiers (default `"`).
     */
    val rightQuote: Char = '"'

    /**
     * The number of spaces per indentation level.
     */
    val indent: Int = 4

    /**
     * The current indentation depth (mutable).
     */
    var spaceNum: Int = 0

    /**
     * Returns the complete generated string.
     */
    def sql: String =
        sqlBuilder.toString

    /**
     * Dispatches a statement to its specific printer method.
     */
    def printStatement(statement: SqlStatement): Unit =
        statement match
            case update: SqlStatement.Update =>
                printUpdateStatement(update)
            case insert: SqlStatement.Insert =>
                printInsertStatement(insert)
            case delete: SqlStatement.Delete =>
                printDeleteStatement(delete)
            case upsert: SqlStatement.Upsert =>
                printUpsertStatement(upsert)
            case truncate: SqlStatement.Truncate =>
                printTruncateStatement(truncate)

    /**
     * Prints a `SET` assignment pair in an `UPDATE` statement.
     */
    def printUpdateSetPair(pair: SqlUpdateSetPair): Unit =
        printIdent(pair.column)
        sqlBuilder.append(" = ")
        printExpr(pair.value)

    /**
     * Prints an `UPDATE` statement.
     */
    def printUpdateStatement(statement: SqlStatement.Update): Unit =
        sqlBuilder.append("UPDATE ")
        printTable(statement.table)

        sqlBuilder.append(" SET ")
        printList(statement.setPairs.toList)(printUpdateSetPair)

        for i <- statement.where do
            sqlBuilder.append(" WHERE ")
            printExpr(i)

    /**
     * Prints the data source mode for an `INSERT` statement.
     */
    def printInsertMode(mode: SqlInsertMode): Unit =
        mode match
            case SqlInsertMode.Values(values) =>
                sqlBuilder.append("VALUES ")
                printList(values.toList.map(SqlExpr.Tuple(_)))(printExpr)
            case SqlInsertMode.Subquery(query) =>
                printQuery(query)

    /**
     * Prints an `INSERT` statement.
     */
    def printInsertStatement(statement: SqlStatement.Insert): Unit =
        sqlBuilder.append("INSERT INTO ")
        printTable(statement.table)

        if statement.columns.nonEmpty then
            sqlBuilder.append(" (")
            printList(statement.columns)(printIdent)
            sqlBuilder.append(")")

        sqlBuilder.append(" ")
        printInsertMode(statement.mode)

    /**
     * Prints a `DELETE` statement.
     */
    def printDeleteStatement(statement: SqlStatement.Delete): Unit =
        sqlBuilder.append("DELETE FROM ")
        printTable(statement.table)

        for i <- statement.where do
            sqlBuilder.append(" WHERE ")
            printExpr(i)

    /**
     * Prints a `MERGE` (upsert) statement.
     */
    def printUpsertStatement(statement: SqlStatement.Upsert): Unit =
        sqlBuilder.append("MERGE INTO ")
        val table = statement.table.copy(alias = Some(SqlTableAlias("t1", Nil)))
        printTable(table)
        sqlBuilder.append("\n")

        sqlBuilder.append("USING (")
        sqlBuilder.append("\n")
        val query = SqlQuery.Select(
            None,
            statement.values.zip(statement.columns).map((v, c) => SqlSelectItem.Expr(v, Some(c))),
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
        push()
        printQuery(query)
        pull()
        sqlBuilder.append("\n")
        sqlBuilder.append(")")
        sqlBuilder.append(" ")
        printTableAlias(SqlTableAlias("t2", Nil))
        sqlBuilder.append("\n")

        sqlBuilder.append("ON (")
        for index <- statement.primaryKeys.toList.indices do
            printIdent("t1")
            sqlBuilder.append(".")
            printIdent(statement.primaryKeys.toList(index))
            sqlBuilder.append(" = ")
            printIdent("t2")
            sqlBuilder.append(".")
            printIdent(statement.primaryKeys.toList(index))
            if index < statement.primaryKeys.toList.size - 1 then
                sqlBuilder.append(" AND ")
        sqlBuilder.append(")")
        sqlBuilder.append("\n")

        sqlBuilder.append("WHEN MATCHED THEN UPDATE SET ")
        printList(statement.updateColumns.toList): u =>
            printIdent("t1")
            sqlBuilder.append(".")
            printIdent(u)
            sqlBuilder.append(" = ")
            printIdent("t2")
            sqlBuilder.append(".")
            printIdent(u)
        sqlBuilder.append("\n")

        sqlBuilder.append("WHEN NOT MATCHED THEN INSERT (")
        printList(statement.columns.toList): c =>
            printIdent(c)
        sqlBuilder.append(")")
        sqlBuilder.append("\n")

        sqlBuilder.append("VALUES (")
        printList(statement.values.toList)(printExpr)
        sqlBuilder.append(")")

    /**
     * Prints a `TRUNCATE` statement.
     */
    def printTruncateStatement(statement: SqlStatement.Truncate): Unit =
        sqlBuilder.append("TRUNCATE TABLE ")
        printTable(statement.table)

    /**
     * Dispatches a query to its specific printer method and appends any row-level locks.
     */
    def printQuery(query: SqlQuery): Unit =
        query match
            case select: SqlQuery.Select =>
                printSelectQuery(select)
            case set: SqlQuery.Set =>
                printSetQuery(set)
            case values: SqlQuery.Values =>
                printValuesQuery(values)
            case `with`: SqlQuery.With =>
                printWithQuery(`with`)

    /**
     * Prints a quantifier.
     */
    def printQuantifier(quantifier: SqlQuantifier): Unit =
        quantifier match
            case SqlQuantifier.All =>
                sqlBuilder.append("ALL")
            case SqlQuantifier.Distinct =>
                sqlBuilder.append("DISTINCT")
            case SqlQuantifier.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints a `SELECT` query with all its clause.
     */
    def printSelectQuery(query: SqlQuery.Select): Unit =
        printSpace()
        sqlBuilder.append("SELECT")

        query.quantifier.foreach: q =>
            sqlBuilder.append(" ")
            printQuantifier(q)

        sqlBuilder.append("\n")
        printList(query.select.toList, ",\n")(printSelectItem |> printWithSpace)

        if query.from.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("FROM\n")
            printList(query.from, ",\n")(printTable |> printWithSpace)

        for w <- query.where do
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("WHERE\n")
            w |> printWithSpace(printExpr)

        for g <- query.groupBy do
            sqlBuilder.append("\n")
            printSpace()
            printGroup(g)

        for h <- query.having do
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("HAVING\n")
            h |> printWithSpace(printExpr)

        if query.window.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("WINDOW\n")
            printList(query.window, ",\n")(printWindowItem |> printWithSpace)

        for q <- query.qualify do
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("QUALIFY\n")
            q |> printWithSpace(printExpr)

        if query.orderBy.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("ORDER BY\n")
            printList(query.orderBy, ",\n")(printOrderingItem |> printWithSpace)

        for l <- query.limit do
            sqlBuilder.append("\n")
            printSpace()
            printLimit(l)

        for l <- query.lock do
            sqlBuilder.append("\n")
            printSpace()
            printLock(l)

    /**
     * Prints a set operator keyword.
     */
    def printSetOperator(operator: SqlSetOperator): Unit =
        operator match
            case SqlSetOperator.Intersect(_) =>
                sqlBuilder.append("INTERSECT")
            case SqlSetOperator.Union(_) =>
                sqlBuilder.append("UNION")
            case SqlSetOperator.Except(_) =>
                sqlBuilder.append("EXCEPT")

        for q <- operator.quantifier do
            sqlBuilder.append(" ")
            printQuantifier(q)

    /**
     * Prints a set operation between two queries.
     */
    def printSetQuery(query: SqlQuery.Set): Unit =
        printSpace()
        sqlBuilder.append("(\n")
        push()
        printQuery(query.left)
        pull()
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")
        sqlBuilder.append("\n")

        printSpace()
        printSetOperator(query.operator)
        for c <- query.corresponding do
            sqlBuilder.append(" CORRESPONDING")
            if c.columnNames.nonEmpty then
                sqlBuilder.append(" BY (")
                printList(c.columnNames.toList)(printIdent)
                sqlBuilder.append(")")
        sqlBuilder.append("\n")

        printSpace()
        sqlBuilder.append("(\n")
        push()
        printQuery(query.right)
        pull()
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")

        if query.orderBy.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("ORDER BY\n")
            printList(query.orderBy, ",\n")(printOrderingItem |> printWithSpace)

        for l <- query.limit do
            sqlBuilder.append("\n")
            printSpace()
            printLimit(l)

    /**
     * Prints a `VALUES` clause.
     */
    def printValuesQuery(query: SqlQuery.Values): Unit =
        printSpace()
        sqlBuilder.append("VALUES ")
        printList(query.values.toList.map(SqlExpr.Tuple(_)))(printExpr)

        if query.orderBy.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("ORDER BY\n")
            printList(query.orderBy, ",\n")(printOrderingItem |> printWithSpace)

        for l <- query.limit do
            sqlBuilder.append("\n")
            printSpace()
            printLimit(l)

    /**
     * Prints a common table expression item in a `WITH` clause.
     */
    def printWithItem(item: SqlWithItem): Unit =
        printSpace()
        printIdent(item.name)

        if item.columnNames.nonEmpty then
            sqlBuilder.append("(")
            printList(item.columnNames.toList)(c => printIdent(c))
            sqlBuilder.append(")")

        sqlBuilder.append(" AS ")
        push()
        sqlBuilder.append("(")
        sqlBuilder.append("\n")
        printQuery(item.query)
        sqlBuilder.append("\n")
        pull()
        printSpace()
        sqlBuilder.append(")")

    /**
     * Prints a `WITH` (common table expression) query.
     */
    def printWithQuery(query: SqlQuery.With): Unit =
        printSpace()
        sqlBuilder.append("WITH")
        if query.withRecursive then
            sqlBuilder.append(" ")
            printCteRecursive()
        sqlBuilder.append("\n")

        printList(query.withItems.toList, ",\n")(printWithItem)
        sqlBuilder.append("\n")

        printQuery(query.query)

    /**
     * Dispatches an expression to its specific printer method.
     */
    def printExpr(expr: SqlExpr): Unit =
        expr match
            case column: SqlExpr.Column =>
                printColumnExpr(column)
            case SqlExpr.NullLiteral =>
                printNullLiteralExpr()
            case SqlExpr.InlinedLiteral(typedNullLiteral: SqlExpr.TypedNullLiteral) =>
                printInlinedTypedNullLiteralExpr(typedNullLiteral)
            case typedNullLiteral: SqlExpr.TypedNullLiteral =>
                printTypedNullLiteralExpr(typedNullLiteral)
            case SqlExpr.InlinedLiteral(stringLiteral: SqlExpr.StringLiteral) =>
                printInlinedStringLiteralExpr(stringLiteral)
            case stringLiteral: SqlExpr.StringLiteral =>
                printStringLiteralExpr(stringLiteral)
            case SqlExpr.InlinedLiteral(numberLiteral: SqlExpr.NumberLiteral[?]) =>
                printInlinedNumberLiteralExpr(numberLiteral)
            case SqlExpr.NumberLiteral(n: Int) =>
                printIntLiteralExpr(n)
            case SqlExpr.NumberLiteral(n: Long) =>
                printLongLiteralExpr(n)
            case SqlExpr.NumberLiteral(n: Float) =>
                printFloatLiteralExpr(n)
            case SqlExpr.NumberLiteral(n: Double) =>
                printDoubleLiteralExpr(n)
            case SqlExpr.NumberLiteral(n: BigDecimal) =>
                printBigDecimalLiteralExpr(n)
            case numberLiteral: SqlExpr.NumberLiteral[?] =>
                printNumberLiteralExpr(numberLiteral)
            case SqlExpr.InlinedLiteral(booleanLiteral: SqlExpr.BooleanLiteral) =>
                printInlinedBooleanLiteralExpr(booleanLiteral)
            case booleanLiteral: SqlExpr.BooleanLiteral =>
                printBooleanLiteralExpr(booleanLiteral)
            case SqlExpr.InlinedLiteral(timeLiteral: SqlExpr.TimeLiteral) =>
                printInlinedTimeLiteralExpr(timeLiteral)
            case timeLiteral: SqlExpr.TimeLiteral =>
                printTimeLiteralExpr(timeLiteral)
            case SqlExpr.InlinedLiteral(intervalLiteral: SqlExpr.IntervalLiteral) =>
                printInlinedIntervalLiteralExpr(intervalLiteral)
            case intervalLiteral: SqlExpr.IntervalLiteral =>
                printIntervalLiteralExpr(intervalLiteral)
            case tuple: SqlExpr.Tuple =>
                printTupleExpr(tuple)
            case array: SqlExpr.Array =>
                printArrayExpr(array)
            case unary: SqlExpr.Unary =>
                printUnaryExpr(unary)
            case binary: SqlExpr.Binary =>
                printBinaryExpr(binary)
            case jsonTest: SqlExpr.JsonTest =>
                printJsonTestExpr(jsonTest)
            case in: SqlExpr.In =>
                printInExpr(in)
            case between: SqlExpr.Between =>
                printBetweenExpr(between)
            case like: SqlExpr.Like =>
                printLikeExpr(like)
            case similarTo: SqlExpr.SimilarTo =>
                printSimilarToExpr(similarTo)
            case `case`: SqlExpr.Case =>
                printCaseExpr(`case`)
            case simpleCase: SqlExpr.SimpleCase =>
                printSimpleCaseExpr(simpleCase)
            case coalesce: SqlExpr.Coalesce =>
                printCoalesceExpr(coalesce)
            case nullIf: SqlExpr.NullIf =>
                printNullIfExpr(nullIf)
            case cast: SqlExpr.Cast =>
                printCastExpr(cast)
            case window: SqlExpr.Window =>
                printWindowExpr(window)
            case subquery: SqlExpr.Subquery =>
                printSubqueryExpr(subquery)
            case existsPredicate: SqlExpr.ExistsPredicate =>
                printExistsPredicateExpr(existsPredicate)
            case quantifiedComparisonPredicate: SqlExpr.QuantifiedComparisonPredicate =>
                printQuantifiedComparisonPredicateExpr(quantifiedComparisonPredicate)
            case SqlExpr.GraphElementPredicate(part) =>
                printGraphElementPredicate(part)
            case grouping: SqlExpr.Grouping =>
                printGroupingExpr(grouping)
            case identFunc: SqlExpr.IdentFunc =>
                printIdentFuncExpr(identFunc)
            case substringFunc: SqlExpr.SubstringFunc =>
                printSubstringFuncExpr(substringFunc)
            case trimFunc: SqlExpr.TrimFunc =>
                printTrimFuncExpr(trimFunc)
            case overlayFunc: SqlExpr.OverlayFunc =>
                printOverlayFuncExpr(overlayFunc)
            case positionFunc: SqlExpr.PositionFunc =>
                printPositionFuncExpr(positionFunc)
            case extractFunc: SqlExpr.ExtractFunc =>
                printExtractFuncExpr(extractFunc)
            case jsonSerializeFunc: SqlExpr.JsonSerializeFunc =>
                printJsonSerializeFuncExpr(jsonSerializeFunc)
            case jsonParseFunc: SqlExpr.JsonParseFunc =>
                printJsonParseFuncExpr(jsonParseFunc)
            case jsonQueryFunc: SqlExpr.JsonQueryFunc =>
                printJsonQueryFuncExpr(jsonQueryFunc)
            case jsonValueFunc: SqlExpr.JsonValueFunc =>
                printJsonValueFuncExpr(jsonValueFunc)
            case jsonObjectFunc: SqlExpr.JsonObjectFunc =>
                printJsonObjectFuncExpr(jsonObjectFunc)
            case jsonArrayFunc: SqlExpr.JsonArrayFunc =>
                printJsonArrayFuncExpr(jsonArrayFunc)
            case jsonExistsFunc: SqlExpr.JsonExistsFunc =>
                printJsonExistsFuncExpr(jsonExistsFunc)
            case countAsteriskFunc: SqlExpr.CountAsteriskFunc =>
                printCountAsteriskFuncExpr(countAsteriskFunc)
            case listAggFunc: SqlExpr.ListAggFunc =>
                printListAggFuncExpr(listAggFunc)
            case jsonObjectAggFunc: SqlExpr.JsonObjectAggFunc =>
                printJsonObjectAggFuncExpr(jsonObjectAggFunc)
            case jsonArrayAggFunc: SqlExpr.JsonArrayAggFunc =>
                printJsonArrayAggFuncExpr(jsonArrayAggFunc)
            case nullsTreatmentFunc: SqlExpr.NullsTreatmentFunc =>
                printNullsTreatmentFuncExpr(nullsTreatmentFunc)
            case nthValueFunc: SqlExpr.NthValueFunc =>
                printNthValueFuncExpr(nthValueFunc)
            case generalFunc: SqlExpr.GeneralFunc =>
                printGeneralFuncExpr(generalFunc)
            case matchPhase: SqlExpr.MatchPhase =>
                printMatchPhaseExpr(matchPhase)
            case custom: SqlExpr.UnsafeCustom =>
                printUnsafeCustomExpr(custom)

    /**
     * Prints an operand, wrapping it in parentheses when it binds no tighter
     * than `boundary`.
     *
     * `boundary` is the precedence of the surrounding construct: the comparison
     * tier for predicate subjects and patterns, the `=` tier for `BETWEEN`
     * bounds. The test is `<=` rather than `<` because an operand at the same
     * precedence would otherwise be absorbed by the surrounding operator, as in
     * `a BETWEEN 1 AND 2 + z`, or left adjacent to a non-associative comparison,
     * as in `a IN (1, 2) = z`.
     */
    private def printOperand(child: SqlExpr, boundary: Int): Unit =
        val needBrackets =
            if boundary == 0 then
                child.precedence < 100
            else
                child.precedence <= boundary

        if needBrackets then
            sqlBuilder.append("(")
            printExpr(child)
            sqlBuilder.append(")")
        else
            printExpr(child)

    /**
     * Prints a column reference expression.
     */
    def printColumnExpr(expr: SqlExpr.Column): Unit =
        for n <- expr.tableName do
            printIdent(n)
            sqlBuilder.append(".")

        printIdent(expr.columnName)

    /**
     * Prints a null literal.
     */
    def printNullLiteralExpr(): Unit =
        sqlBuilder.append("NULL")

    /**
     * Prints an inlined typed null literal expression.
     */
    def printInlinedTypedNullLiteralExpr(expr: SqlExpr.TypedNullLiteral): Unit =
        sqlBuilder.append("CAST(")
        printNullLiteralExpr()
        sqlBuilder.append(" AS ")
        printType(expr.`type`)
        sqlBuilder.append(")")

    /**
     * Prints a typed null literal expression.
     */
    def printTypedNullLiteralExpr(expr: SqlExpr.TypedNullLiteral): Unit =
        printInlinedTypedNullLiteralExpr(expr)

    /**
     * Prints an inlined string literal expression.
     */
    def printInlinedStringLiteralExpr(expr: SqlExpr.StringLiteral): Unit =
        printChars(expr.string)

    /**
     * Prints a string literal expression.
     */
    def printStringLiteralExpr(expr: SqlExpr.StringLiteral): Unit =
        printInlinedStringLiteralExpr(expr)

    /**
     * Prints an inlined numeric literal expression.
     */
    def printInlinedNumberLiteralExpr(expr: SqlExpr.NumberLiteral[?]): Unit =
        expr.number match
            case d: Double if d.isNaN || d.isInfinite =>
                throw new PrintException(s"Non-finite number cannot be printed as a SQL literal: $d.")
            case f: Float if f.isNaN || f.isInfinite =>
                throw new PrintException(s"Non-finite number cannot be printed as a SQL literal: $f.")
            case n =>
                sqlBuilder.append(n)

    /**
     * Prints an `Int` literal expression.
     */
    def printIntLiteralExpr(n: Int): Unit =
        printNumberLiteralExpr(SqlExpr.NumberLiteral(n))

    /**
     * Prints a `Long` literal expression.
     */
    def printLongLiteralExpr(n: Long): Unit =
        printNumberLiteralExpr(SqlExpr.NumberLiteral(n))

    /**
     * Prints a `Float` literal expression.
     */
    def printFloatLiteralExpr(n: Float): Unit =
        printNumberLiteralExpr(SqlExpr.NumberLiteral(n))

    /**
     * Prints a `Double` literal expression.
     */
    def printDoubleLiteralExpr(n: Double): Unit =
        printNumberLiteralExpr(SqlExpr.NumberLiteral(n))

    /**
     * Prints a `BigDecimal` literal expression.
     */
    def printBigDecimalLiteralExpr(n: BigDecimal): Unit =
        printNumberLiteralExpr(SqlExpr.NumberLiteral(n))

    /**
     * Prints a numeric literal expression.
     *
     * This is the fallback for numeric types that do not have a dedicated
     * method, such as `Short`, `Byte`, and `BigInt`.
     */
    def printNumberLiteralExpr(expr: SqlExpr.NumberLiteral[?]): Unit =
        printInlinedNumberLiteralExpr(expr)

    /**
     * Prints an inlined boolean literal expression.
     */
    def printInlinedBooleanLiteralExpr(expr: SqlExpr.BooleanLiteral): Unit =
        if expr.boolean then
            sqlBuilder.append("TRUE")
        else
            sqlBuilder.append("FALSE")

    /**
     * Prints a boolean literal expression.
     */
    def printBooleanLiteralExpr(expr: SqlExpr.BooleanLiteral): Unit =
        printInlinedBooleanLiteralExpr(expr)

    /**
     * Prints a time type keyword.
     */
    def printTimeType(`type`: SqlTimeType): Unit =
        `type` match
            case SqlTimeType.Timestamp(mode) =>
                sqlBuilder.append("TIMESTAMP")

                for m <- mode do
                    sqlBuilder.append(" ")
                    printTimeZoneMode(m)
            case SqlTimeType.Date =>
                sqlBuilder.append("DATE")
            case SqlTimeType.Time(mode) =>
                sqlBuilder.append("TIME")

                for m <- mode do
                    sqlBuilder.append(" ")
                    printTimeZoneMode(m)

    /**
     * Prints an inlined time literal expression.
     */
    def printInlinedTimeLiteralExpr(expr: SqlExpr.TimeLiteral): Unit =
        printTimeType(expr.`type`)
        sqlBuilder.append(" ")
        printChars(expr.time)

    /**
     * Prints a time literal expression.
     */
    def printTimeLiteralExpr(expr: SqlExpr.TimeLiteral): Unit =
        printInlinedTimeLiteralExpr(expr)

    /**
     * Prints a time unit keyword.
     */
    def printTimeUnit(unit: SqlTimeUnit): Unit =
        unit match
            case SqlTimeUnit.Year =>
                sqlBuilder.append("YEAR")
            case SqlTimeUnit.Month =>
                sqlBuilder.append("MONTH")
            case SqlTimeUnit.Day =>
                sqlBuilder.append("DAY")
            case SqlTimeUnit.Hour =>
                sqlBuilder.append("HOUR")
            case SqlTimeUnit.Minute =>
                sqlBuilder.append("MINUTE")
            case SqlTimeUnit.Second =>
                sqlBuilder.append("SECOND")
            case SqlTimeUnit.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints an interval field specification.
     */
    def printIntervalField(field: SqlIntervalField): Unit =
        field match
            case SqlIntervalField.To(start, end) =>
                printTimeUnit(start)
                sqlBuilder.append(" TO ")
                printTimeUnit(end)
            case SqlIntervalField.Single(unit) =>
                printTimeUnit(unit)

    /**
     * Prints an inlined interval literal expression.
     */
    def printInlinedIntervalLiteralExpr(expr: SqlExpr.IntervalLiteral): Unit =
        sqlBuilder.append("INTERVAL ")
        printChars(expr.value)
        sqlBuilder.append(" ")
        printIntervalField(expr.field)

    /**
     * Prints an interval literal expression.
     */
    def printIntervalLiteralExpr(expr: SqlExpr.IntervalLiteral): Unit =
        printInlinedIntervalLiteralExpr(expr)

    /**
     * Prints a tuple expression.
     */
    def printTupleExpr(expr: SqlExpr.Tuple): Unit =
        sqlBuilder.append("(")
        printList(expr.items.toList)(printExpr)
        sqlBuilder.append(")")

    /**
     * Prints an array expression.
     */
    def printArrayExpr(expr: SqlExpr.Array): Unit =
        sqlBuilder.append("ARRAY[")
        printList(expr.items.toList)(printExpr)
        sqlBuilder.append("]")

    /**
     * Prints a unary operator symbol.
     */
    def printUnaryOperator(operator: SqlUnaryOperator): Unit =
        operator match
            case SqlUnaryOperator.Positive =>
                sqlBuilder.append("+")
            case SqlUnaryOperator.Negative =>
                sqlBuilder.append("-")
            case SqlUnaryOperator.Not =>
                sqlBuilder.append("NOT")
            case SqlUnaryOperator.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints a unary expression.
     */
    def printUnaryExpr(expr: SqlExpr.Unary): Unit =
        printUnaryOperator(expr.operator)
        sqlBuilder.append("(")
        printExpr(expr.expr)
        sqlBuilder.append(")")

    /**
     * Prints a binary operator symbol.
     */
    def printBinaryOperator(operator: SqlBinaryOperator): Unit =
        operator match
            case SqlBinaryOperator.Times =>
                sqlBuilder.append("*")
            case SqlBinaryOperator.Div =>
                sqlBuilder.append("/")
            case SqlBinaryOperator.Plus =>
                sqlBuilder.append("+")
            case SqlBinaryOperator.Minus =>
                sqlBuilder.append("-")
            case SqlBinaryOperator.Concat =>
                sqlBuilder.append("||")
            case SqlBinaryOperator.Equal =>
                sqlBuilder.append("=")
            case SqlBinaryOperator.NotEqual =>
                sqlBuilder.append("<>")
            case SqlBinaryOperator.IsDistinctFrom(withNot) =>
                sqlBuilder.append("IS ")
                if withNot then
                    sqlBuilder.append("NOT ")
                sqlBuilder.append("DISTINCT FROM")
            case SqlBinaryOperator.Is(withNot) =>
                sqlBuilder.append("IS")
                if withNot then
                    sqlBuilder.append(" NOT")
            case SqlBinaryOperator.GreaterThan =>
                sqlBuilder.append(">")
            case SqlBinaryOperator.GreaterThanEqual =>
                sqlBuilder.append(">=")
            case SqlBinaryOperator.LessThan =>
                sqlBuilder.append("<")
            case SqlBinaryOperator.LessThanEqual =>
                sqlBuilder.append("<=")
            case SqlBinaryOperator.Overlaps =>
                sqlBuilder.append("OVERLAPS")
            case SqlBinaryOperator.And =>
                sqlBuilder.append("AND")
            case SqlBinaryOperator.Or =>
                sqlBuilder.append("OR")
            case SqlBinaryOperator.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints a binary expression.
     */
    def printBinaryExpr(expr: SqlExpr.Binary): Unit =
        def hasBracketsLeft(parent: SqlExpr.Binary, child: SqlExpr): Boolean =
            child.precedence < parent.operator.precedence ||
            parent.operator.precedence == 0 && child.precedence < 100 ||
            child.precedence == parent.operator.precedence &&
                parent.operator.precedence == SqlBinaryOperator.Equal.precedence

        if hasBracketsLeft(expr, expr.left) then
            sqlBuilder.append("(")
            printExpr(expr.left)
            sqlBuilder.append(")")
        else
            printExpr(expr.left)

        sqlBuilder.append(" ")
        printBinaryOperator(expr.operator)
        sqlBuilder.append(" ")

        printOperand(expr.right, expr.operator.precedence)

    /**
     * Prints a JSON node type keyword.
     */
    def printJsonNodeType(`type`: SqlJsonNodeType): Unit =
        `type` match
            case SqlJsonNodeType.Value =>
                sqlBuilder.append("VALUE")
            case SqlJsonNodeType.Object =>
                sqlBuilder.append("OBJECT")
            case SqlJsonNodeType.Array =>
                sqlBuilder.append("ARRAY")
            case SqlJsonNodeType.Scalar =>
                sqlBuilder.append("SCALAR")

    /**
     * Prints a JSON test expression.
     */
    def printJsonTestExpr(expr: SqlExpr.JsonTest): Unit =
        printOperand(expr.expr, SqlBinaryOperator.Equal.precedence)
        if expr.withNot then sqlBuilder.append(" IS NOT JSON")
        else sqlBuilder.append(" IS JSON")

        for t <- expr.nodeType do
            sqlBuilder.append(" ")
            printJsonNodeType(t)

        for u <- expr.uniquenessMode do
            sqlBuilder.append(" ")
            printJsonUniquenessMode(u)

    /**
     * Prints a right operand of an in expression.
     */
    def printInRightOperand(operand: SqlInRightOperand): Unit =
        operand match
            case SqlInRightOperand.Values(values) =>
                printExpr(SqlExpr.Tuple(values))
            case SqlInRightOperand.Subquery(query) =>
                push()
                sqlBuilder.append("(\n")
                printQuery(query)
                pull()
                sqlBuilder.append("\n")
                printSpace()
                sqlBuilder.append(")")

    /**
     * Prints an in expression.
     */
    def printInExpr(expr: SqlExpr.In): Unit =
        printOperand(expr.expr, SqlBinaryOperator.Equal.precedence)
        if expr.withNot then sqlBuilder.append(" NOT")
        sqlBuilder.append(" IN ")
        printInRightOperand(expr.in)

    /**
     * Prints a between expression.
     */
    def printBetweenExpr(expr: SqlExpr.Between): Unit =
        printOperand(expr.expr, SqlBinaryOperator.Equal.precedence)
        if expr.withNot then sqlBuilder.append(" NOT")
        sqlBuilder.append(" BETWEEN ")

        printOperand(expr.start, SqlBinaryOperator.Equal.precedence)

        sqlBuilder.append(" AND ")

        printOperand(expr.end, SqlBinaryOperator.Equal.precedence)

    /**
     * Prints a like expression.
     */
    def printLikeExpr(expr: SqlExpr.Like): Unit =
        printOperand(expr.expr, SqlBinaryOperator.Equal.precedence)

        sqlBuilder.append(" ")
        if expr.withNot then
            sqlBuilder.append("NOT ")
        sqlBuilder.append("LIKE")
        sqlBuilder.append(" ")

        printOperand(expr.pattern, SqlBinaryOperator.Equal.precedence)

        for e <- expr.escape do
            sqlBuilder.append(" ESCAPE ")
            printExpr(e)

    /**
     * Prints a similar-to expression.
     */
    def printSimilarToExpr(expr: SqlExpr.SimilarTo): Unit =
        printOperand(expr.expr, SqlBinaryOperator.Equal.precedence)

        sqlBuilder.append(" ")
        if expr.withNot then
            sqlBuilder.append("NOT ")
        sqlBuilder.append("SIMILAR TO")
        sqlBuilder.append(" ")

        printOperand(expr.pattern, SqlBinaryOperator.Equal.precedence)

        for e <- expr.escape do
            sqlBuilder.append(" ESCAPE ")
            printExpr(e)

    /**
     * Prints a when-then branch.
     */
    def printCaseBranch(branch: SqlCaseBranch): Unit =
        sqlBuilder.append("WHEN ")
        printExpr(branch.when)
        sqlBuilder.append(" THEN ")
        printExpr(branch.`then`)

    /**
     * Prints a case expression.
     */
    def printCaseExpr(expr: SqlExpr.Case): Unit =
        sqlBuilder.append("CASE")

        for b <- expr.branches.toList do
            sqlBuilder.append(" ")
            printCaseBranch(b)

        for d <- expr.default do
            sqlBuilder.append(" ELSE ")
            printExpr(d)

        sqlBuilder.append(" END")

    /**
     * Prints a simple case expression.
     */
    def printSimpleCaseExpr(expr: SqlExpr.SimpleCase): Unit =
        sqlBuilder.append("CASE ")
        printExpr(expr.expr)

        for b <- expr.branches.toList do
            sqlBuilder.append(" ")
            printCaseBranch(b)

        for d <- expr.default do
            sqlBuilder.append(" ELSE ")
            printExpr(d)

        sqlBuilder.append(" END")

    /**
     * Prints a coalesce expression.
     */
    def printCoalesceExpr(expr: SqlExpr.Coalesce): Unit =
        sqlBuilder.append("COALESCE(")
        printList(expr.items.toList)(printExpr)
        sqlBuilder.append(")")

    /**
     * Prints a null-if expression.
     */
    def printNullIfExpr(expr: SqlExpr.NullIf): Unit =
        sqlBuilder.append("NULLIF(")
        printExpr(expr.expr)
        sqlBuilder.append(", ")
        printExpr(expr.test)
        sqlBuilder.append(")")

    /**
     * Prints a cast expression.
     */
    def printCastExpr(expr: SqlExpr.Cast): Unit =
        sqlBuilder.append("CAST(")
        printExpr(expr.expr)
        sqlBuilder.append(" AS ")
        printType(expr.`type`)
        sqlBuilder.append(")")

    /**
     * Prints a timezone mode keyword.
     */
    def printTimeZoneMode(mode: SqlTimeZoneMode): Unit =
        mode match
            case SqlTimeZoneMode.With =>
                sqlBuilder.append("WITH TIME ZONE")
            case SqlTimeZoneMode.Without =>
                sqlBuilder.append("WITHOUT TIME ZONE")

    /**
     * Prints a data type name.
     */
    def printType(`type`: SqlType): Unit =
        `type` match
            case SqlType.Varchar(maxLength) =>
                sqlBuilder.append("VARCHAR")

                for l <- maxLength do
                    sqlBuilder.append("(")
                    sqlBuilder.append(l)
                    sqlBuilder.append(")")
            case SqlType.Int =>
                sqlBuilder.append("INTEGER")
            case SqlType.Long =>
                sqlBuilder.append("BIGINT")
            case SqlType.Float =>
                sqlBuilder.append("REAL")
            case SqlType.Double =>
                sqlBuilder.append("DOUBLE PRECISION")
            case SqlType.Decimal(precision) =>
                sqlBuilder.append("DECIMAL")

                for (p, s) <- precision do
                    sqlBuilder.append("(")
                    sqlBuilder.append(p)
                    sqlBuilder.append(", ")
                    sqlBuilder.append(s)
                    sqlBuilder.append(")")
            case SqlType.Date =>
                sqlBuilder.append("DATE")
            case SqlType.Timestamp(mode) =>
                sqlBuilder.append("TIMESTAMP")

                for m <- mode do
                    sqlBuilder.append(" ")
                    printTimeZoneMode(m)
            case SqlType.Time(mode) =>
                sqlBuilder.append("TIME")

                for m <- mode do
                    sqlBuilder.append(" ")
                    printTimeZoneMode(m)
            case SqlType.Json =>
                sqlBuilder.append("JSON")
            case SqlType.Boolean =>
                sqlBuilder.append("BOOLEAN")
            case SqlType.Interval =>
                sqlBuilder.append("INTERVAL")
            case SqlType.Geometry =>
                sqlBuilder.append("GEOMETRY")
            case SqlType.Point =>
                sqlBuilder.append("POINT")
            case SqlType.LineString =>
                sqlBuilder.append("LINESTRING")
            case SqlType.Polygon =>
                sqlBuilder.append("POLYGON")
            case SqlType.MultiPoint =>
                sqlBuilder.append("MULTIPOINT")
            case SqlType.MultiLineString =>
                sqlBuilder.append("MULTILINESTRING")
            case SqlType.MultiPolygon =>
                sqlBuilder.append("MULTIPOLYGON")
            case SqlType.GeometryCollection =>
                sqlBuilder.append("GEOMETRYCOLLECTION")
            case SqlType.Array(arrayType) =>
                printType(arrayType)
                sqlBuilder.append("[]")
            case SqlType.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints a encoding keyword.
     */
    def printEncoding(encoding: SqlEncoding): Unit =
        encoding match
            case SqlEncoding.Utf8 =>
                sqlBuilder.append("UTF8")
            case SqlEncoding.Utf16 =>
                sqlBuilder.append("UTF16")
            case SqlEncoding.Utf32 =>
                sqlBuilder.append("UTF32")
            case SqlEncoding.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints a window function expression.
     */
    def printWindowExpr(expr: SqlExpr.Window): Unit =
        printExpr(expr.expr)
        sqlBuilder.append(" OVER ")
        printWindow(expr.window)

    /**
     * Prints a window frame bound.
     */
    def printWindowFrameBound(bound: SqlWindowFrameBound): Unit =
        bound match
            case SqlWindowFrameBound.CurrentRow =>
                sqlBuilder.append("CURRENT ROW")
            case SqlWindowFrameBound.UnboundedFollowing =>
                sqlBuilder.append("UNBOUNDED FOLLOWING")
            case SqlWindowFrameBound.UnboundedPreceding =>
                sqlBuilder.append("UNBOUNDED PRECEDING")
            case SqlWindowFrameBound.Following(n) =>
                printExpr(n)
                sqlBuilder.append(" FOLLOWING")
            case SqlWindowFrameBound.Preceding(n) =>
                printExpr(n)
                sqlBuilder.append(" PRECEDING")

    /**
     * Prints a window frame unit keyword.
     */
    def printWindowFrameUnit(unit: SqlWindowFrameUnit): Unit =
        unit match
            case SqlWindowFrameUnit.Rows =>
                sqlBuilder.append("ROWS")
            case SqlWindowFrameUnit.Range =>
                sqlBuilder.append("RANGE")
            case SqlWindowFrameUnit.Groups =>
                sqlBuilder.append("GROUPS")

    /**
     * Prints a window frame exclusion mode.
     */
    def printWindowFrameExcludeMode(mode: SqlWindowFrameExcludeMode): Unit =
        mode match
            case SqlWindowFrameExcludeMode.CurrentRow =>
                sqlBuilder.append("CURRENT ROW")
            case SqlWindowFrameExcludeMode.Group =>
                sqlBuilder.append("GROUP")
            case SqlWindowFrameExcludeMode.Ties =>
                sqlBuilder.append("TIES")
            case SqlWindowFrameExcludeMode.NoOthers =>
                sqlBuilder.append("NO OTHERS")

    /**
     * Prints a window frame specification.
     */
    def printWindowFrame(frame: SqlWindowFrame): Unit =
        if frame.measures.nonEmpty then
            sqlBuilder.append("MEASURES ")
            printList(frame.measures)(printRowPatternMeasureItem)
            sqlBuilder.append(" ")

        printWindowFrameUnit(frame.unit)
        sqlBuilder.append(" ")

        frame match
            case SqlWindowFrame.Start(_, _, start, _, _) =>
                printWindowFrameBound(start)
            case SqlWindowFrame.Between(_, _, start, end, _, _) =>
                sqlBuilder.append("BETWEEN ")
                printWindowFrameBound(start)
                sqlBuilder.append(" AND ")
                printWindowFrameBound(end)

        for e <- frame.excludeMode do
            sqlBuilder.append(" EXCLUDE ")
            printWindowFrameExcludeMode(e)

        for p <- frame.rowPattern do
            sqlBuilder.append(" ")
            printRowPattern(p)

    /**
     * Prints a window specification.
     */
    def printWindow(window: SqlWindow): Unit =
        window match
            case SqlWindow.Named(name) =>
                printIdent(name)
            case window: SqlWindow.Inlined =>
                sqlBuilder.append("(")

                for n <- window.existingWindowName do
                    printIdent(n)
                    if window.partitionBy.nonEmpty || window.orderBy.nonEmpty || window.frame.nonEmpty
                    then sqlBuilder.append(" ")

                if window.partitionBy.nonEmpty then
                    sqlBuilder.append("PARTITION BY ")
                    printList(window.partitionBy)(printExpr)

                if window.orderBy.nonEmpty then
                    if window.partitionBy.nonEmpty then
                        sqlBuilder.append(" ")
                    sqlBuilder.append("ORDER BY ")
                    printList(window.orderBy)(printOrderingItem)

                for f <- window.frame do
                    if window.partitionBy.nonEmpty || window.orderBy.nonEmpty then
                        sqlBuilder.append(" ")
                    printWindowFrame(f)

                sqlBuilder.append(")")

    /**
     * Prints a window item.
     */
    def printWindowItem(item: SqlWindowItem): Unit =
        printIdent(item.name)
        sqlBuilder.append(" AS ")
        printWindow(item.window)

    /**
     * Prints a subquery expression.
     */
    def printSubqueryExpr(expr: SqlExpr.Subquery): Unit =
        push()
        sqlBuilder.append("(\n")
        printQuery(expr.query)
        pull()
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")

    /**
     * Prints an exists predicate expression.
     */
    def printExistsPredicateExpr(expr: SqlExpr.ExistsPredicate): Unit =
        sqlBuilder.append("EXISTS")
        printSubqueryExpr(SqlExpr.Subquery(expr.query))

    /**
     * Prints a quantified comparison operator.
     */
    def printQuantifiedCompareOperator(operator: SqlQuantifiedComparisonOperator): Unit =
        operator match
            case SqlQuantifiedComparisonOperator.Equal =>
                sqlBuilder.append("=")
            case SqlQuantifiedComparisonOperator.NotEqual =>
                sqlBuilder.append("<>")
            case SqlQuantifiedComparisonOperator.GreaterThan =>
                sqlBuilder.append(">")
            case SqlQuantifiedComparisonOperator.GreaterThanEqual =>
                sqlBuilder.append(">=")
            case SqlQuantifiedComparisonOperator.LessThan =>
                sqlBuilder.append("<")
            case SqlQuantifiedComparisonOperator.LessThanEqual =>
                sqlBuilder.append("<=")
            case SqlQuantifiedComparisonOperator.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints a subquery quantifier keyword.
     */
    def printSubqueryQuantifier(quantifier: SqlSubqueryQuantifier): Unit =
        quantifier match
            case SqlSubqueryQuantifier.Any =>
                sqlBuilder.append("ANY")
            case SqlSubqueryQuantifier.All =>
                sqlBuilder.append("ALL")

    /**
     * Prints a quantified comparison predicate expression.
     */
    def printQuantifiedComparisonPredicateExpr(expr: SqlExpr.QuantifiedComparisonPredicate): Unit =
        printOperand(expr.expr, expr.operator.precedence)
        sqlBuilder.append(" ")
        printQuantifiedCompareOperator(expr.operator)
        sqlBuilder.append(" ")
        printSubqueryQuantifier(expr.quantifier)
        printSubqueryExpr(SqlExpr.Subquery(expr.query))

    /**
     * Prints a grouping expression.
     */
    def printGroupingExpr(expr: SqlExpr.Grouping): Unit =
        sqlBuilder.append("GROUPING(")
        printList(expr.items.toList)(printExpr)
        sqlBuilder.append(")")

    /**
     * Prints an identity function expression.
     */
    def printIdentFuncExpr(expr: SqlExpr.IdentFunc): Unit =
        printFuncName(expr.name)

    /**
     * Prints a substring function expression.
     */
    def printSubstringFuncExpr(expr: SqlExpr.SubstringFunc): Unit =
        sqlBuilder.append("SUBSTRING(")
        printExpr(expr.expr)

        sqlBuilder.append(" FROM ")
        printExpr(expr.from)

        for f <- expr.`for` do
            sqlBuilder.append(" FOR ")
            printExpr(f)

        sqlBuilder.append(")")

    /**
     * Prints a trim mode keyword.
     */
    def printTrimMode(mode: SqlTrimMode): Unit =
        mode match
            case SqlTrimMode.Both =>
                sqlBuilder.append("BOTH")
            case SqlTrimMode.Leading =>
                sqlBuilder.append("LEADING")
            case SqlTrimMode.Trailing =>
                sqlBuilder.append("TRAILING")

    /**
     * Prints a `TRIM` specification.
     */
    def printTrim(trim: SqlTrim): Unit =
        for m <- trim.mode do
            printTrimMode(m)

        for e <- trim.value do
            if trim.mode.nonEmpty then
                sqlBuilder.append(" ")

            printExpr(e)

    /**
     * Prints a trim function expression.
     */
    def printTrimFuncExpr(expr: SqlExpr.TrimFunc): Unit =
        sqlBuilder.append("TRIM(")

        for t <- expr.trim do
            printTrim(t)
            sqlBuilder.append(" FROM ")

        printExpr(expr.expr)
        sqlBuilder.append(")")

    /**
     * Prints an overlay function expression.
     */
    def printOverlayFuncExpr(expr: SqlExpr.OverlayFunc): Unit =
        sqlBuilder.append("OVERLAY(")
        printExpr(expr.expr)

        sqlBuilder.append(" PLACING ")
        printExpr(expr.placing)

        sqlBuilder.append(" FROM ")
        printExpr(expr.from)

        for f <- expr.`for` do
            sqlBuilder.append(" FOR ")
            printExpr(f)

        sqlBuilder.append(")")

    /**
     * Prints a position function expression.
     */
    def printPositionFuncExpr(expr: SqlExpr.PositionFunc): Unit =
        sqlBuilder.append("POSITION(")
        printExpr(expr.expr)

        sqlBuilder.append(" IN ")
        printExpr(expr.in)

        sqlBuilder.append(")")

    /**
     * Prints an extract function expression.
     */
    def printExtractFuncExpr(expr: SqlExpr.ExtractFunc): Unit =
        sqlBuilder.append("EXTRACT(")
        printTimeUnit(expr.unit)

        sqlBuilder.append(" FROM ")
        printExpr(expr.expr)

        sqlBuilder.append(")")

    /**
     * Prints a JSON serialize function expression.
     */
    def printJsonSerializeFuncExpr(expr: SqlExpr.JsonSerializeFunc): Unit =
        sqlBuilder.append("JSON_SERIALIZE(")
        printExpr(expr.expr)

        for o <- expr.output do
            sqlBuilder.append(" ")
            printJsonOutput(o)

        sqlBuilder.append(")")

    /**
     * Prints a JSON parse function expression.
     */
    def printJsonParseFuncExpr(expr: SqlExpr.JsonParseFunc): Unit =
        sqlBuilder.append("JSON(")
        printExpr(expr.expr)

        for i <- expr.input do
            sqlBuilder.append(" ")
            printJsonInput(i)

        for u <- expr.uniquenessMode do
            sqlBuilder.append(" ")
            printJsonUniquenessMode(u)

        sqlBuilder.append(")")

    /**
     * Prints a JSON query function expression.
     */
    def printJsonQueryFuncExpr(expr: SqlExpr.JsonQueryFunc): Unit =
        sqlBuilder.append("JSON_QUERY(")
        printExpr(expr.expr)
        sqlBuilder.append(", ")
        printExpr(expr.path)

        if expr.passingItems.nonEmpty then
            sqlBuilder.append(" PASSING ")
            printList(expr.passingItems)(printJsonPassingItem)

        for o <- expr.output do
            sqlBuilder.append(" ")
            printJsonOutput(o)

        for w <- expr.wrapper do
            sqlBuilder.append(" ")
            printJsonQueryWrapperBehavior(w)

        for q <- expr.quotes do
            sqlBuilder.append(" ")
            printJsonQueryQuotesBehavior(q)

        for e <- expr.onEmpty do
            sqlBuilder.append(" ")
            printJsonQueryEmptyBehavior(e)

        for e <- expr.onError do
            sqlBuilder.append(" ")
            printJsonQueryErrorBehavior(e)

        sqlBuilder.append(")")

    /**
     * Prints a JSON value function expression.
     */
    def printJsonValueFuncExpr(expr: SqlExpr.JsonValueFunc): Unit =
        sqlBuilder.append("JSON_VALUE(")
        printExpr(expr.expr)
        sqlBuilder.append(", ")
        printExpr(expr.path)

        if expr.passingItems.nonEmpty then
            sqlBuilder.append(" PASSING ")
            printList(expr.passingItems)(printJsonPassingItem)

        for o <- expr.output do
            sqlBuilder.append(" ")
            printJsonOutput(o)

        for e <- expr.onEmpty do
            sqlBuilder.append(" ")
            printJsonValueEmptyBehavior(e)

        for e <- expr.onError do
            sqlBuilder.append(" ")
            printJsonValueErrorBehavior(e)

        sqlBuilder.append(")")

    /**
     * Prints a key and value pair.
     */
    def printJsonObjectItem(item: SqlJsonObjectItem): Unit =
        printExpr(item.key)
        sqlBuilder.append(" VALUE ")
        printExpr(item.value)

    /**
     * Prints a JSON object function expression.
     */
    def printJsonObjectFuncExpr(expr: SqlExpr.JsonObjectFunc): Unit =
        sqlBuilder.append("JSON_OBJECT(")
        printList(expr.items)(printJsonObjectItem)

        for n <- expr.nullConstructor do
            sqlBuilder.append(" ")
            printJsonNullConstructor(n)

        for u <- expr.uniquenessMode do
            sqlBuilder.append(" ")
            printJsonUniquenessMode(u)

        for o <- expr.output do
            sqlBuilder.append(" ")
            printJsonOutput(o)

        sqlBuilder.append(")")

    /**
     * Prints an array element.
     */
    def printJsonArrayItem(item: SqlJsonArrayItem): Unit =
        printExpr(item.value)

        for i <- item.input do
            sqlBuilder.append(" ")
            printJsonInput(i)

    /**
     * Prints a JSON array function expression.
     */
    def printJsonArrayFuncExpr(expr: SqlExpr.JsonArrayFunc): Unit =
        sqlBuilder.append("JSON_ARRAY(")
        printList(expr.items)(printJsonArrayItem)

        for n <- expr.nullConstructor do
            sqlBuilder.append(" ")
            printJsonNullConstructor(n)

        for o <- expr.output do
            sqlBuilder.append(" ")
            printJsonOutput(o)

        sqlBuilder.append(")")

    /**
     * Prints a JSON exists function expression.
     */
    def printJsonExistsFuncExpr(expr: SqlExpr.JsonExistsFunc): Unit =
        sqlBuilder.append("JSON_EXISTS(")
        printExpr(expr.expr)
        sqlBuilder.append(", ")
        printExpr(expr.path)

        if expr.passingItems.nonEmpty then
            sqlBuilder.append(" PASSING ")
            printList(expr.passingItems)(printJsonPassingItem)

        for e <- expr.onError do
            sqlBuilder.append(" ")
            printJsonExistsErrorBehavior(e)

        sqlBuilder.append(")")

    /**
     * Prints a JSON input format clause.
     */
    def printJsonInput(input: SqlJsonInput): Unit =
        sqlBuilder.append("FORMAT JSON")

        for e <- input.encoding do
            sqlBuilder.append(" ENCODING ")
            printEncoding(e)

    /**
     * Prints a JSON output format clause.
     */
    def printJsonOutputFormat(format: SqlJsonOutputFormat): Unit =
        sqlBuilder.append("FORMAT JSON")

        for e <- format.encoding do
            sqlBuilder.append(" ENCODING ")
            printEncoding(e)

    /**
     * Prints a JSON output returning clause.
     */
    def printJsonOutput(output: SqlJsonOutput): Unit =
        sqlBuilder.append("RETURNING ")
        printType(output.`type`)

        for f <- output.format do
            sqlBuilder.append(" ")
            printJsonOutputFormat(f)

    /**
     * Prints a JSON uniqueness mode keyword.
     */
    def printJsonUniquenessMode(mode: SqlJsonUniquenessMode): Unit =
        mode match
            case SqlJsonUniquenessMode.With =>
                sqlBuilder.append("WITH UNIQUE KEYS")
            case SqlJsonUniquenessMode.Without =>
                sqlBuilder.append("WITHOUT UNIQUE KEYS")

    /**
     * Prints a JSON passing argument.
     */
    def printJsonPassingItem(passing: SqlJsonPassingItem): Unit =
        printExpr(passing.expr)
        sqlBuilder.append(" AS ")
        printIdent(passing.alias)

    /**
     * Prints a JSON null construction behavior.
     */
    def printJsonNullConstructor(constructor: SqlJsonNullConstructor): Unit =
        constructor match
            case SqlJsonNullConstructor.Null =>
                sqlBuilder.append("NULL ON NULL")
            case SqlJsonNullConstructor.Absent =>
                sqlBuilder.append("ABSENT ON NULL")

    /**
     * Prints a JSON query wrapper behavior mode keyword.
     */
    def printJsonQueryWrapperBehaviorMode(mode: SqlJsonQueryWrapperBehaviorMode): Unit =
        mode match
            case SqlJsonQueryWrapperBehaviorMode.Conditional =>
                sqlBuilder.append("CONDITIONAL")
            case SqlJsonQueryWrapperBehaviorMode.Unconditional =>
                sqlBuilder.append("UNCONDITIONAL")

    /**
     * Prints a JSON query wrapper behavior.
     */
    def printJsonQueryWrapperBehavior(behavior: SqlJsonQueryWrapperBehavior): Unit =
        behavior match
            case SqlJsonQueryWrapperBehavior.Without(array) =>
                sqlBuilder.append("WITHOUT")

                if array then
                    sqlBuilder.append(" ARRAY")

                sqlBuilder.append(" WRAPPER")
            case SqlJsonQueryWrapperBehavior.With(mode, array) =>
                sqlBuilder.append("WITH")

                for m <- mode do
                    sqlBuilder.append(" ")
                    printJsonQueryWrapperBehaviorMode(m)

                if array then
                    sqlBuilder.append(" ARRAY")

                sqlBuilder.append(" WRAPPER")

    /**
     * Prints a JSON query quotes behavior mode keyword.
     */
    def printJsonQueryQuotesBehaviorMode(mode: SqlJsonQueryQuotesBehaviorMode): Unit =
        mode match
            case SqlJsonQueryQuotesBehaviorMode.Keep =>
                sqlBuilder.append("KEEP")
            case SqlJsonQueryQuotesBehaviorMode.Omit =>
                sqlBuilder.append("OMIT")

    /**
     * Prints a JSON query quotes behavior.
     */
    def printJsonQueryQuotesBehavior(behavior: SqlJsonQueryQuotesBehavior): Unit =
        printJsonQueryQuotesBehaviorMode(behavior.mode)
        sqlBuilder.append(" QUOTES")

        if behavior.withOnScalarString then
            sqlBuilder.append(" ON SCALAR STRING")

    /**
     * Prints a JSON query empty behavior.
     */
    def printJsonQueryEmptyBehavior(behavior: SqlJsonQueryEmptyBehavior): Unit =
        behavior match
            case SqlJsonQueryEmptyBehavior.Error =>
                sqlBuilder.append("ERROR")
            case SqlJsonQueryEmptyBehavior.Null =>
                sqlBuilder.append("NULL")
            case SqlJsonQueryEmptyBehavior.EmptyObject =>
                sqlBuilder.append("EMPTY OBJECT")
            case SqlJsonQueryEmptyBehavior.EmptyArray =>
                sqlBuilder.append("EMPTY ARRAY")
            case SqlJsonQueryEmptyBehavior.Default(expr) =>
                sqlBuilder.append("DEFAULT ")
                printExpr(expr)

        sqlBuilder.append(" ON EMPTY")

    /**
     * Prints a JSON query error behavior.
     */
    def printJsonQueryErrorBehavior(behavior: SqlJsonQueryErrorBehavior): Unit =
        behavior match
            case SqlJsonQueryErrorBehavior.Error =>
                sqlBuilder.append("ERROR")
            case SqlJsonQueryErrorBehavior.Null =>
                sqlBuilder.append("NULL")
            case SqlJsonQueryErrorBehavior.EmptyObject =>
                sqlBuilder.append("EMPTY OBJECT")
            case SqlJsonQueryErrorBehavior.EmptyArray =>
                sqlBuilder.append("EMPTY ARRAY")
            case SqlJsonQueryErrorBehavior.Default(expr) =>
                sqlBuilder.append("DEFAULT ")
                printExpr(expr)

        sqlBuilder.append(" ON ERROR")

    /**
     * Prints a JSON value empty behavior.
     */
    def printJsonValueEmptyBehavior(behavior: SqlJsonValueEmptyBehavior): Unit =
        behavior match
            case SqlJsonValueEmptyBehavior.Error =>
                sqlBuilder.append("ERROR")
            case SqlJsonValueEmptyBehavior.Null =>
                sqlBuilder.append("NULL")
            case SqlJsonValueEmptyBehavior.Default(expr) =>
                sqlBuilder.append("DEFAULT ")
                printExpr(expr)

        sqlBuilder.append(" ON EMPTY")

    /**
     * Prints a JSON value error behavior.
     */
    def printJsonValueErrorBehavior(behavior: SqlJsonValueErrorBehavior): Unit =
        behavior match
            case SqlJsonValueErrorBehavior.Error =>
                sqlBuilder.append("ERROR")
            case SqlJsonValueErrorBehavior.Null =>
                sqlBuilder.append("NULL")
            case SqlJsonValueErrorBehavior.Default(expr) =>
                sqlBuilder.append("DEFAULT ")
                printExpr(expr)

        sqlBuilder.append(" ON ERROR")

    /**
     * Prints a JSON exists error behavior.
     */
    def printJsonExistsErrorBehavior(behavior: SqlJsonExistsErrorBehavior): Unit =
        behavior match
            case SqlJsonExistsErrorBehavior.Error =>
                sqlBuilder.append("ERROR")
            case SqlJsonExistsErrorBehavior.True =>
                sqlBuilder.append("TRUE")
            case SqlJsonExistsErrorBehavior.False =>
                sqlBuilder.append("FALSE")
            case SqlJsonExistsErrorBehavior.Unknown =>
                sqlBuilder.append("UNKNOWN")

        sqlBuilder.append(" ON ERROR")

    /**
     * Prints a within-group ordering clause.
     */
    def printFuncWithinGroup(withinGroup: List[SqlOrderingItem]): Unit =
        sqlBuilder.append("WITHIN GROUP (ORDER BY ")
        printList(withinGroup)(printOrderingItem)
        sqlBuilder.append(")")

    /**
     * Prints a filter clause for aggregate functions.
     */
    def printFuncFilter(filter: SqlExpr): Unit =
        sqlBuilder.append("FILTER (WHERE ")
        printExpr(filter)
        sqlBuilder.append(")")

    /**
     * Prints a count-asterisk function expression.
     */
    def printCountAsteriskFuncExpr(expr: SqlExpr.CountAsteriskFunc): Unit =
        sqlBuilder.append("COUNT(")

        for n <- expr.tableName do
            printIdent(n)
            sqlBuilder.append(".")

        sqlBuilder.append("*)")

        for f <- expr.filter do
            sqlBuilder.append(" ")
            printFuncFilter(f)

    /**
     * Prints a `LISTAGG` count mode keyword.
     */
    def printListAggCountMode(mode: SqlListAggCountMode): Unit =
        mode match
            case SqlListAggCountMode.With =>
                sqlBuilder.append("WITH COUNT")
            case SqlListAggCountMode.Without =>
                sqlBuilder.append("WITHOUT COUNT")

    /**
     * Prints a `LISTAGG` on overflow behavior.
     */
    def printListAggOnOverflow(onOverflow: SqlListAggOnOverflow): Unit =
        sqlBuilder.append("ON OVERFLOW ")

        onOverflow match
            case SqlListAggOnOverflow.Error =>
                sqlBuilder.append("ERROR")
            case SqlListAggOnOverflow.Truncate(expr, mode) =>
                sqlBuilder.append("TRUNCATE ")
                printExpr(expr)
                sqlBuilder.append(" ")
                printListAggCountMode(mode)

    /**
     * Prints a list of items separated by a delimiter.
     */
    def printListAggFuncExpr(expr: SqlExpr.ListAggFunc): Unit =
        sqlBuilder.append("LISTAGG(")

        expr.quantifier.foreach: q =>
            printQuantifier(q)
            sqlBuilder.append(" ")

        printExpr(expr.expr)
        sqlBuilder.append(", ")
        printExpr(expr.separator)

        for o <- expr.onOverflow do
            sqlBuilder.append(" ")
            printListAggOnOverflow(o)

        sqlBuilder.append(")")

        if expr.withinGroup.nonEmpty then
            sqlBuilder.append(" ")
            printFuncWithinGroup(expr.withinGroup)

        for f <- expr.filter do
            sqlBuilder.append(" ")
            printFuncFilter(f)

    /**
     * Prints a JSON object aggregate function expression.
     */
    def printJsonObjectAggFuncExpr(expr: SqlExpr.JsonObjectAggFunc): Unit =
        sqlBuilder.append("JSON_OBJECTAGG(")
        printExpr(expr.item.key)
        sqlBuilder.append(" VALUE ")
        printExpr(expr.item.value)

        for n <- expr.nullConstructor do
            sqlBuilder.append(" ")
            printJsonNullConstructor(n)

        for u <- expr.uniquenessMode do
            sqlBuilder.append(" ")
            printJsonUniquenessMode(u)

        for o <- expr.output do
            sqlBuilder.append(" ")
            printJsonOutput(o)

        sqlBuilder.append(")")

        for f <- expr.filter do
            sqlBuilder.append(" ")
            printFuncFilter(f)

    /**
     * Prints a JSON array aggregate function expression.
     */
    def printJsonArrayAggFuncExpr(expr: SqlExpr.JsonArrayAggFunc): Unit =
        sqlBuilder.append("JSON_ARRAYAGG(")
        printExpr(expr.item.value)

        for i <- expr.item.input do
            sqlBuilder.append(" ")
            printJsonInput(i)

        if expr.orderBy.nonEmpty then
            sqlBuilder.append(" ORDER BY ")
            printList(expr.orderBy)(printOrderingItem)

        for n <- expr.nullConstructor do
            sqlBuilder.append(" ")
            printJsonNullConstructor(n)

        for o <- expr.output do
            sqlBuilder.append(" ")
            printJsonOutput(o)

        sqlBuilder.append(")")

        for f <- expr.filter do
            sqlBuilder.append(" ")
            printFuncFilter(f)

    /**
     * Prints a window nulls treatment mode.
     */
    def printWindowNullsMode(mode: SqlWindowNullsMode): Unit =
        mode match
            case SqlWindowNullsMode.Respect =>
                sqlBuilder.append("RESPECT NULLS")
            case SqlWindowNullsMode.Ignore =>
                sqlBuilder.append("IGNORE NULLS")

    /**
     * Prints a nulls treatment function expression.
     */
    def printNullsTreatmentFuncExpr(expr: SqlExpr.NullsTreatmentFunc): Unit =
        printFuncName(expr.name)
        sqlBuilder.append("(")
        printList(expr.args)(printExpr)
        sqlBuilder.append(")")

        for m <- expr.nullsMode do
            sqlBuilder.append(" ")
            printWindowNullsMode(m)

    /**
     * Prints an `NTH_VALUE` from-mode keyword.
     */
    def printNthValueFromMode(mode: SqlNthValueFromMode): Unit =
        mode match
            case SqlNthValueFromMode.First =>
                sqlBuilder.append("FROM FIRST")
            case SqlNthValueFromMode.Last =>
                sqlBuilder.append("FROM LAST")

    /**
     * Prints an nth-value function expression.
     */
    def printNthValueFuncExpr(expr: SqlExpr.NthValueFunc): Unit =
        sqlBuilder.append("NTH_VALUE(")
        printList(List(expr.expr, expr.row))(printExpr)
        sqlBuilder.append(")")

        for m <- expr.fromMode do
            sqlBuilder.append(" ")
            printNthValueFromMode(m)

        for m <- expr.nullsMode do
            sqlBuilder.append(" ")
            printWindowNullsMode(m)

    /**
     * Prints a general function expression.
     */
    def printGeneralFuncExpr(expr: SqlExpr.GeneralFunc): Unit =
        printFuncName(expr.name)
        sqlBuilder.append("(")

        expr.quantifier.foreach: q =>
            printQuantifier(q)
            sqlBuilder.append(" ")

        printList(expr.args)(printExpr)

        if expr.orderBy.nonEmpty then
            sqlBuilder.append(" ORDER BY ")
            printList(expr.orderBy)(printOrderingItem)

        sqlBuilder.append(")")

        if expr.withinGroup.nonEmpty then
            sqlBuilder.append(" ")
            printFuncWithinGroup(expr.withinGroup)

        for f <- expr.filter do
            sqlBuilder.append(" ")
            printFuncFilter(f)

    /**
     * Prints a `MATCH_RECOGNIZE` phase qualifier keyword.
     */
    def printMatchPhase(phase: SqlMatchPhase): Unit =
        phase match
            case SqlMatchPhase.Final =>
                sqlBuilder.append("FINAL")
            case SqlMatchPhase.Running =>
                sqlBuilder.append("RUNNING")

    /**
     * Prints a match phase expression.
     */
    def printMatchPhaseExpr(expr: SqlExpr.MatchPhase): Unit =
        printMatchPhase(expr.phase)
        sqlBuilder.append(" ")
        printExpr(expr.expr)

    /**
     * Prints a custom expression.
     */
    def printUnsafeCustomExpr(expr: SqlExpr.UnsafeCustom): Unit =
        sqlBuilder.append("(")
        printUnsafeCustomTokens(expr.tokens)
        sqlBuilder.append(")")

    /**
     * Prints a table alias.
     */
    def printTableAlias(alias: SqlTableAlias): Unit =
        sqlBuilder.append("AS ")
        printIdent(alias.alias)

        if alias.columnAliases.nonEmpty then
            sqlBuilder.append("(")
            printList(alias.columnAliases)(i => printIdent(i))
            sqlBuilder.append(")")

    /**
     * Prints a temporal period between mode keyword.
     */
    def printTablePeriodBetweenMode(mode: SqlTablePeriodBetweenMode): Unit =
        mode match
            case SqlTablePeriodBetweenMode.Asymmetric =>
                sqlBuilder.append("ASYMMETRIC")
            case SqlTablePeriodBetweenMode.Symmetric =>
                sqlBuilder.append("SYMMETRIC")

    /**
     * Prints a `TABLESAMPLE` mode keyword.
     */
    def printTableSampleMode(mode: SqlTableSampleMode): Unit =
        mode match
            case SqlTableSampleMode.Bernoulli =>
                sqlBuilder.append("BERNOULLI")
            case SqlTableSampleMode.System =>
                sqlBuilder.append("SYSTEM")

    /**
     * Prints a `TABLESAMPLE` clause.
     */
    def printTableSample(sample: SqlTableSample): Unit =
        sqlBuilder.append("TABLESAMPLE ")
        printTableSampleMode(sample.mode)
        sqlBuilder.append(" (")
        printExpr(sample.percentage)
        sqlBuilder.append(")")

        for r <- sample.repeatable do
            sqlBuilder.append(" REPEATABLE (")
            printExpr(r)
            sqlBuilder.append(")")

    /**
     * Prints a temporal period specification for system-versioned tables.
     */
    def printTablePeriodForMode(mode: SqlTablePeriodForMode): Unit =
        mode match
            case SqlTablePeriodForMode.SystemTimeAsOf(expr) =>
                sqlBuilder.append("FOR SYSTEM_TIME AS OF ")
                printExpr(expr)
            case SqlTablePeriodForMode.SystemTimeBetween(mode, start, end) =>
                sqlBuilder.append("FOR SYSTEM_TIME BETWEEN ")

                for m <- mode do
                    printTablePeriodBetweenMode(m)
                    sqlBuilder.append(" ")

                printOperand(start, SqlBinaryOperator.Equal.precedence)
                sqlBuilder.append(" AND ")
                printOperand(end, SqlBinaryOperator.Equal.precedence)
            case SqlTablePeriodForMode.SystemTimeFrom(from, to) =>
                sqlBuilder.append("FOR SYSTEM_TIME FROM ")
                printExpr(from)
                sqlBuilder.append(" TO ")
                printExpr(to)

    /**
     * Prints an identifier table reference.
     */
    def printIdentTable(table: SqlTable.Ident): Unit =
        printIdent(table.name)

        for p <- table.periodForMode do
            sqlBuilder.append(" ")
            printTablePeriodForMode(p)

        for a <- table.alias do
            sqlBuilder.append(" ")
            printTableAlias(a)

        for m <- table.matchRecognize do
            printMatchRecognize(m)

        for s <- table.sample do
            sqlBuilder.append(" ")
            printTableSample(s)

    /**
     * Prints a function table reference.
     */
    def printFuncTable(table: SqlTable.Func): Unit =
        if table.withLateral then sqlBuilder.append("LATERAL ")
        printFuncName(table.name)
        sqlBuilder.append("(")
        printList(table.args)(printExpr)
        sqlBuilder.append(")")

        if table.withOrdinality then
            sqlBuilder.append(" WITH ORDINALITY")

        for a <- table.alias do
            sqlBuilder.append(" ")
            printTableAlias(a)

        for m <- table.matchRecognize do
            printMatchRecognize(m)

    /**
     * Prints a subquery table reference.
     */
    def printSubqueryTable(table: SqlTable.Subquery): Unit =
        if table.withLateral then sqlBuilder.append("LATERAL ")
        sqlBuilder.append("(\n")
        push()
        printQuery(table.query)
        pull()
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")

        for a <- table.alias do
            sqlBuilder.append(" ")
            printTableAlias(a)

        for m <- table.matchRecognize do
            printMatchRecognize(m)

    /**
     * Prints a column definition within a `JSON_TABLE` expression.
     */
    def printJsonColumn(column: SqlJsonColumn): Unit =
        column match
            case SqlJsonColumn.Ordinality(name) =>
                printIdent(name)
                sqlBuilder.append(" FOR ORDINALITY")
            case column: SqlJsonColumn.Column =>
                printIdent(column.name)
                sqlBuilder.append(" ")
                printType(column.`type`)

                for f <- column.format do
                    sqlBuilder.append(" ")
                    printJsonOutputFormat(f)

                for p <- column.path do
                    sqlBuilder.append(" PATH ")
                    printExpr(p)

                for w <- column.wrapper do
                    sqlBuilder.append(" ")
                    printJsonQueryWrapperBehavior(w)

                for q <- column.quotes do
                    sqlBuilder.append(" ")
                    printJsonQueryQuotesBehavior(q)

                for b <- column.onEmpty do
                    sqlBuilder.append(" ")
                    printJsonQueryEmptyBehavior(b)

                for b <- column.onError do
                    sqlBuilder.append(" ")
                    printJsonQueryErrorBehavior(b)
            case exists: SqlJsonColumn.Exists =>
                printIdent(exists.name)
                sqlBuilder.append(" ")
                printType(exists.`type`)
                sqlBuilder.append(" EXISTS")

                for p <- exists.path do
                    sqlBuilder.append(" PATH ")
                    printExpr(p)

                for b <- exists.onError do
                    sqlBuilder.append(" ")
                    printJsonExistsErrorBehavior(b)
            case nested: SqlJsonColumn.Nested =>
                sqlBuilder.append("NESTED PATH ")
                printExpr(nested.path)

                for a <- nested.pathAlias do
                    sqlBuilder.append(" AS ")
                    printIdent(a)

                sqlBuilder.append(" COLUMNS(\n")
                push()
                printList(nested.columns.toList, ",\n"): i =>
                    printSpace()
                    printJsonColumn(i)
                pull()
                sqlBuilder.append("\n")
                printSpace()
                sqlBuilder.append(")")

    /**
     * Prints a JSON table error behavior.
     */
    def printJsonErrorBehavior(behavior: SqlJsonErrorBehavior): Unit =
        behavior match
            case SqlJsonErrorBehavior.Error =>
                sqlBuilder.append("ERROR")
            case SqlJsonErrorBehavior.Empty =>
                sqlBuilder.append("EMPTY")
            case SqlJsonErrorBehavior.EmptyArray =>
                sqlBuilder.append("EMPTY ARRAY")

        sqlBuilder.append(" ON ERROR")

    /**
     * Prints a JSON table reference.
     */
    def printJsonTable(table: SqlTable.Json): Unit =
        if table.withLateral then sqlBuilder.append("LATERAL ")
        sqlBuilder.append("JSON_TABLE(\n")
        push()
        printSpace()
        printExpr(table.expr)
        sqlBuilder.append(", ")
        printExpr(table.path)

        for a <- table.pathAlias do
            sqlBuilder.append(" AS ")
            printIdent(a)

        if table.passingItems.nonEmpty then
            sqlBuilder.append(" PASSING ")
            printList(table.passingItems)(printJsonPassingItem)

        sqlBuilder.append(" COLUMNS(\n")
        push()
        printList(table.columns.toList, ",\n"): i =>
            printSpace()
            printJsonColumn(i)
        pull()
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")

        for b <- table.onError do
            sqlBuilder.append("\n")
            printSpace()
            printJsonErrorBehavior(b)

        pull()
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")

        for a <- table.alias do
            sqlBuilder.append(" ")
            printTableAlias(a)

        for m <- table.matchRecognize do
            printMatchRecognize(m)

    /**
     * Prints a graph pattern.
     */
    def printGraphPattern(pattern: SqlGraphPattern): Unit =
        for n <- pattern.name do
            printIdent(n)
            sqlBuilder.append(" = ")

        for p <- pattern.prefix do
            printGraphPathPrefix(p)
            sqlBuilder.append(" ")

        printGraphPatternTerm(pattern.term)

    /**
     * Prints a graph edge symbol.
     */
    def printGraphSymbol(symbol: SqlGraphSymbol): Unit =
        symbol match
            case SqlGraphSymbol.Dash =>
                sqlBuilder.append("-")
            case SqlGraphSymbol.Tilde =>
                sqlBuilder.append("~")
            case SqlGraphSymbol.LeftArrow =>
                sqlBuilder.append("<-")
            case SqlGraphSymbol.RightArrow =>
                sqlBuilder.append("->")
            case SqlGraphSymbol.LeftTildeArrow =>
                sqlBuilder.append("<~")
            case SqlGraphSymbol.RightTildeArrow =>
                sqlBuilder.append("~>")
            case SqlGraphSymbol.LeftRightArrow =>
                sqlBuilder.append("<->")

    /**
     * Prints a graph repeatable match mode keyword.
     */
    def printGraphRepeatableMode(mode: SqlGraphRepeatableMode): Unit =
        mode match
            case SqlGraphRepeatableMode.Element =>
                sqlBuilder.append("ELEMENT")
            case SqlGraphRepeatableMode.ElementBindings =>
                sqlBuilder.append("ELEMENT BINDINGS")
            case SqlGraphRepeatableMode.Elements =>
                sqlBuilder.append("ELEMENTS")

    /**
     * Prints a graph different match mode keyword.
     */
    def printGraphDifferentMode(mode: SqlGraphDifferentMode): Unit =
        mode match
            case SqlGraphDifferentMode.Edge =>
                sqlBuilder.append("EDGE")
            case SqlGraphDifferentMode.EdgeBindings =>
                sqlBuilder.append("EDGE BINDINGS")
            case SqlGraphDifferentMode.Edges =>
                sqlBuilder.append("EDGES")

    /**
     * Prints a graph pattern term.
     */
    def printGraphPatternTerm(term: SqlGraphPatternTerm): Unit =
        def printChild(node: SqlGraphPatternTerm, parent: SqlGraphPatternTerm): Unit =
            if node.precedence <= parent.precedence && node.ordinal != parent.ordinal then
                sqlBuilder.append("(")
                printGraphPatternTerm(node)
                sqlBuilder.append(")")
            else
                printGraphPatternTerm(node)

        term match
            case SqlGraphPatternTerm.Quantified(inner, quantifier) =>
                printChild(inner, term)
                printGraphQuantifier(quantifier)
            case SqlGraphPatternTerm.Vertex(name, label, where) =>
                sqlBuilder.append("(")

                for n <- name do
                    printIdent(n)

                for l <- label do
                    if name.isDefined then
                        sqlBuilder.append(" ")

                    sqlBuilder.append("IS ")
                    printGraphLabel(l)

                for w <- where do
                    if name.isDefined || label.isDefined then
                        sqlBuilder.append(" ")

                    sqlBuilder.append("WHERE ")
                    printExpr(w)

                sqlBuilder.append(")")
            case SqlGraphPatternTerm.Edge(leftSymbol, name, label, where, rightSymbol) =>
                printGraphSymbol(leftSymbol)
                sqlBuilder.append("[")

                for n <- name do
                    printIdent(n)

                for l <- label do
                    if name.isDefined then
                        sqlBuilder.append(" ")

                    sqlBuilder.append("IS ")
                    printGraphLabel(l)

                for w <- where do
                    if name.isDefined || label.isDefined then
                        sqlBuilder.append(" ")

                    sqlBuilder.append("WHERE ")
                    printExpr(w)

                sqlBuilder.append("]")

                printGraphSymbol(rightSymbol)
            case SqlGraphPatternTerm.Concatenation(left, right) =>
                printChild(left, term)
                sqlBuilder.append(" ")
                printChild(right, term)
            case SqlGraphPatternTerm.Union(left, right) =>
                printChild(left, term)
                sqlBuilder.append(" | ")
                printChild(right, term)
            case SqlGraphPatternTerm.Alternation(left, right) =>
                printChild(left, term)
                sqlBuilder.append(" |+| ")
                printChild(right, term)
            case SqlGraphPatternTerm.Parenthesized(subpathVariable, prefix, term, where) =>
                sqlBuilder.append("(")

                for v <- subpathVariable do
                    printIdent(v)
                    sqlBuilder.append(" = ")

                for p <- prefix do
                    printGraphPathPrefix(p)
                    sqlBuilder.append(" ")

                printGraphPatternTerm(term)

                for w <- where do
                    sqlBuilder.append(" WHERE ")
                    printExpr(w)

                sqlBuilder.append(")")
            case SqlGraphPatternTerm.Simplified(pattern) =>
                printGraphSimplifiedPattern(pattern)

    /**
     * Prints a graph pattern quantifier.
     */
    def printGraphQuantifier(quantifier: SqlGraphQuantifier): Unit =
        quantifier match
            case SqlGraphQuantifier.Asterisk =>
                sqlBuilder.append("*")
            case SqlGraphQuantifier.Question =>
                sqlBuilder.append("?")
            case SqlGraphQuantifier.Plus =>
                sqlBuilder.append("+")
            case SqlGraphQuantifier.Between(start, end) =>
                sqlBuilder.append("{")

                for s <- start do
                    printExpr(s)

                sqlBuilder.append(",")

                for e <- end do
                    printExpr(e)

                sqlBuilder.append("}")
            case SqlGraphQuantifier.Quantity(quantity) =>
                sqlBuilder.append("{")
                printExpr(quantity)
                sqlBuilder.append("}")

    /**
     * Prints a graph label.
     */
    def printGraphLabel(label: SqlGraphLabel): Unit =
        def printChild(node: SqlGraphLabel, parent: SqlGraphLabel): Unit =
            if node.precedence <= parent.precedence && node.ordinal != parent.ordinal then
                sqlBuilder.append("(")
                printGraphLabel(node)
                sqlBuilder.append(")")
            else
                printGraphLabel(node)

        label match
            case SqlGraphLabel.Label(name) =>
                printIdent(name)
            case SqlGraphLabel.Percent =>
                sqlBuilder.append("%")
            case SqlGraphLabel.Negation(label) =>
                sqlBuilder.append("!(")
                printGraphLabel(label)
                sqlBuilder.append(")")
            case SqlGraphLabel.Conjunction(left, right) =>
                printChild(left, label)
                sqlBuilder.append(" & ")
                printChild(right, label)
            case SqlGraphLabel.Union(left, right) =>
                printChild(left, label)
                sqlBuilder.append(" | ")
                printChild(right, label)

    /**
     * Prints a graph match mode.
     */
    def printGraphMatchMode(mode: SqlGraphMatchMode): Unit =
        mode match
            case SqlGraphMatchMode.Repeatable(mode) =>
                sqlBuilder.append("REPEATABLE ")
                printGraphRepeatableMode(mode)
            case SqlGraphMatchMode.Different(mode) =>
                sqlBuilder.append("DIFFERENT ")
                printGraphDifferentMode(mode)

    /**
     * Prints a graph rows mode.
     */
    def printGraphRowsMode(mode: SqlGraphRowsMode): Unit =
        mode match
            case SqlGraphRowsMode.Match =>
                sqlBuilder.append("ONE ROW PER MATCH")
            case SqlGraphRowsMode.Vertex(name, inPaths) =>
                sqlBuilder.append("ONE ROW PER VERTEX (")
                printIdent(name)
                sqlBuilder.append(")")

                if inPaths.nonEmpty then
                    sqlBuilder.append(" IN (")
                    printList(inPaths)(printIdent)
                    sqlBuilder.append(")")
            case SqlGraphRowsMode.Step(vertex1, edge, vertex2, inPaths) =>
                sqlBuilder.append("ONE ROW PER STEP (")
                printIdent(vertex1)
                sqlBuilder.append(", ")
                printIdent(edge)
                sqlBuilder.append(", ")
                printIdent(vertex2)
                sqlBuilder.append(")")

                if inPaths.nonEmpty then
                    sqlBuilder.append(" IN (")
                    printList(inPaths)(printIdent)
                    sqlBuilder.append(")")

    /**
     * Prints a graph export mode.
     */
    def printGraphExportMode(mode: SqlGraphExportMode): Unit =
        mode match
            case SqlGraphExportMode.AllSingletons(exceptPatterns) =>
                sqlBuilder.append("EXPORT ALL SINGLETONS")
                if exceptPatterns.nonEmpty then
                    sqlBuilder.append(" EXCEPT (")
                    printList(exceptPatterns)(printIdent)
                    sqlBuilder.append(")")
            case SqlGraphExportMode.Singletons(patterns) =>
                sqlBuilder.append("EXPORT SINGLETONS (")
                printList(patterns.toList)(printIdent)
                sqlBuilder.append(")")
            case SqlGraphExportMode.NoSingletons =>
                sqlBuilder.append("EXPORT NO SINGLETONS")

    /**
     * Prints a graph path mode keyword.
     */
    def printGraphPathMode(mode: SqlGraphPathMode): Unit =
        mode match
            case SqlGraphPathMode.Walk =>
                sqlBuilder.append("WALK")
            case SqlGraphPathMode.Trail =>
                sqlBuilder.append("TRAIL")
            case SqlGraphPathMode.Simple =>
                sqlBuilder.append("SIMPLE")
            case SqlGraphPathMode.Acyclic =>
                sqlBuilder.append("ACYCLIC")

    /**
     * Prints a graph path pattern prefix.
     */
    def printGraphPathPrefix(prefix: SqlGraphPathPrefix): Unit =
        def printPaths(withPaths: Boolean): Unit =
            if withPaths then sqlBuilder.append(" PATHS")

        def printModeAndPaths(mode: Option[SqlGraphPathMode], withPaths: Boolean): Unit =
            for m <- mode do
                sqlBuilder.append(" ")
                printGraphPathMode(m)
            printPaths(withPaths)

        prefix match
            case SqlGraphPathPrefix.Mode(mode, paths) =>
                printGraphPathMode(mode)
                printPaths(paths)
            case SqlGraphPathPrefix.All(mode, paths) =>
                sqlBuilder.append("ALL")
                printModeAndPaths(mode, paths)
            case SqlGraphPathPrefix.Any(count, mode, paths) =>
                sqlBuilder.append("ANY")
                for c <- count do
                    sqlBuilder.append(" ")
                    printExpr(c)
                printModeAndPaths(mode, paths)
            case SqlGraphPathPrefix.AllShortest(mode, paths) =>
                sqlBuilder.append("ALL SHORTEST")
                printModeAndPaths(mode, paths)
            case SqlGraphPathPrefix.AnyShortest(mode, paths) =>
                sqlBuilder.append("ANY SHORTEST")
                printModeAndPaths(mode, paths)
            case SqlGraphPathPrefix.Shortest(count, mode, paths) =>
                sqlBuilder.append("SHORTEST ")
                printExpr(count)
                printModeAndPaths(mode, paths)
            case SqlGraphPathPrefix.ShortestGroups(count, mode, paths) =>
                sqlBuilder.append("SHORTEST")
                for c <- count do
                    sqlBuilder.append(" ")
                    printExpr(c)
                printModeAndPaths(mode, paths)
                sqlBuilder.append(" GROUPS")

    /**
     * Prints a simplified path pattern expression with its outer delimiters.
     */
    def printGraphSimplifiedPattern(pattern: SqlGraphSimplifiedPattern): Unit =
        val (prefix, suffix) =
            pattern.direction match
                case SqlGraphSimplifiedDirection.Left =>
                    ("<-/", "/-")
                case SqlGraphSimplifiedDirection.Undirected =>
                    ("~/", "/~")
                case SqlGraphSimplifiedDirection.Right =>
                    ("-/", "/->")
                case SqlGraphSimplifiedDirection.LeftOrUndirected =>
                    ("<~/", "/~")
                case SqlGraphSimplifiedDirection.UndirectedOrRight =>
                    ("~/", "/~>")
                case SqlGraphSimplifiedDirection.LeftOrRight =>
                    ("<-/", "/->")
                case SqlGraphSimplifiedDirection.AnyDirection =>
                    ("-/", "/-")

        sqlBuilder.append(prefix)
        printGraphSimplifiedTerm(pattern.contents)
        sqlBuilder.append(suffix)

    /**
     * Prints the contents of a simplified path pattern expression.
     */
    def printGraphSimplifiedTerm(contents: SqlGraphSimplifiedTerm): Unit =
        def printChild(node: SqlGraphSimplifiedTerm, parent: SqlGraphSimplifiedTerm): Unit =
            if node.precedence <= parent.precedence && node.ordinal != parent.ordinal then
                sqlBuilder.append("(")
                printGraphSimplifiedTerm(node)
                sqlBuilder.append(")")
            else
                printGraphSimplifiedTerm(node)

        contents match
            case SqlGraphSimplifiedTerm.Label(name) =>
                printIdent(name)
            case SqlGraphSimplifiedTerm.Parenthesized(inner) =>
                sqlBuilder.append("(")
                printGraphSimplifiedTerm(inner)
                sqlBuilder.append(")")
            case SqlGraphSimplifiedTerm.Negation(inner) =>
                sqlBuilder.append("!")
                printChild(inner, contents)
            case SqlGraphSimplifiedTerm.Override(direction, inner) =>
                direction match
                    case SqlGraphSimplifiedDirection.Left =>
                        sqlBuilder.append("<")
                        printChild(inner, contents)
                    case SqlGraphSimplifiedDirection.Undirected =>
                        sqlBuilder.append("~")
                        printChild(inner, contents)
                    case SqlGraphSimplifiedDirection.Right =>
                        printChild(inner, contents)
                        sqlBuilder.append(">")
                    case SqlGraphSimplifiedDirection.LeftOrUndirected =>
                        sqlBuilder.append("<~")
                        printChild(inner, contents)
                    case SqlGraphSimplifiedDirection.UndirectedOrRight =>
                        sqlBuilder.append("~")
                        printChild(inner, contents)
                        sqlBuilder.append(">")
                    case SqlGraphSimplifiedDirection.LeftOrRight =>
                        sqlBuilder.append("<")
                        printChild(inner, contents)
                        sqlBuilder.append(">")
                    case SqlGraphSimplifiedDirection.AnyDirection =>
                        sqlBuilder.append("-")
                        printChild(inner, contents)
            case SqlGraphSimplifiedTerm.Conjunction(left, right) =>
                printChild(left, contents)
                sqlBuilder.append(" & ")
                printChild(right, contents)
            case SqlGraphSimplifiedTerm.Concatenation(left, right) =>
                printChild(left, contents)
                sqlBuilder.append(" ")
                printChild(right, contents)
            case SqlGraphSimplifiedTerm.Quantified(inner, quantifier) =>
                printChild(inner, contents)
                printGraphQuantifier(quantifier)
            case SqlGraphSimplifiedTerm.Questioned(inner) =>
                printChild(inner, contents)
                sqlBuilder.append("?")
            case SqlGraphSimplifiedTerm.Union(left, right) =>
                printChild(left, contents)
                sqlBuilder.append(" | ")
                printChild(right, contents)
            case SqlGraphSimplifiedTerm.Alternation(left, right) =>
                printChild(left, contents)
                sqlBuilder.append(" |+| ")
                printChild(right, contents)

    /**
     * Prints a graph element predicate.
     */
    def printGraphElementPredicate(part: SqlGraphElementPredicatePart): Unit =
        def printIsPart(element: String, withNot: Boolean, keyword: String): Unit =
            printIdent(element)
            sqlBuilder.append(" IS ")
            if withNot then sqlBuilder.append("NOT ")
            sqlBuilder.append(keyword)

        part match
            case SqlGraphElementPredicatePart.Directed(element, withNot) =>
                printIsPart(element, withNot, "DIRECTED")
            case SqlGraphElementPredicatePart.Labeled(element, label, withNot) =>
                printIsPart(element, withNot, "LABELED ")
                printGraphLabel(label)
            case SqlGraphElementPredicatePart.SourceOf(element, edge, withNot) =>
                printIsPart(element, withNot, "SOURCE OF ")
                printIdent(edge)
            case SqlGraphElementPredicatePart.DestinationOf(element, edge, withNot) =>
                printIsPart(element, withNot, "DESTINATION OF ")
                printIdent(edge)
            case SqlGraphElementPredicatePart.Bound(element, variable, withNot) =>
                printIsPart(element, withNot, "BOUND")
                for v <- variable do
                    sqlBuilder.append(" AS ")
                    printIdent(v)
            case SqlGraphElementPredicatePart.AllDifferent(elements) =>
                sqlBuilder.append("ALL_DIFFERENT(")
                printList(elements.toList, ", ")(printIdent)
                sqlBuilder.append(")")
            case SqlGraphElementPredicatePart.Same(elements) =>
                sqlBuilder.append("SAME(")
                printList(elements.toList, ", ")(printIdent)
                sqlBuilder.append(")")
            case SqlGraphElementPredicatePart.PropertyExists(element, property) =>
                sqlBuilder.append("PROPERTY_EXISTS(")
                printIdent(element)
                sqlBuilder.append(", ")
                printIdent(property)
                sqlBuilder.append(")")

    /**
     * Prints a graph table reference.
     */
    def printGraphTable(table: SqlTable.Graph): Unit =
        if table.withLateral then sqlBuilder.append("LATERAL ")
        sqlBuilder.append("GRAPH_TABLE(\n")
        push()
        printSpace()
        printIdent(table.name)
        sqlBuilder.append("\n")

        printSpace()
        sqlBuilder.append("MATCH")
        for m <- table.matchMode do
            sqlBuilder.append(" ")
            printGraphMatchMode(m)

        sqlBuilder.append("\n")
        printList(table.patterns.toList, ",\n")(printGraphPattern |> printWithSpace)

        for k <- table.keep do
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("KEEP ")
            printGraphPathPrefix(k)

        for w <- table.where do
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("WHERE\n")
            w |> printWithSpace(printExpr)

        for r <- table.rowsMode do
            sqlBuilder.append("\n")
            printSpace()
            printGraphRowsMode(r)

        if table.columns.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("COLUMNS(\n")
            printList(table.columns, ",\n")(printSelectItem |> printWithSpace)
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append(")")

        for e <- table.exportMode do
            sqlBuilder.append("\n")
            printSpace()
            printGraphExportMode(e)

        pull()
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")

        for a <- table.alias do
            sqlBuilder.append(" ")
            printTableAlias(a)

        for m <- table.matchRecognize do
            printMatchRecognize(m)

    /**
     * Prints a join type keyword.
     */
    def printJoinType(`type`: SqlJoinType): Unit =
        `type` match
            case SqlJoinType.Inner =>
                sqlBuilder.append("INNER JOIN")
            case SqlJoinType.Left =>
                sqlBuilder.append("LEFT OUTER JOIN")
            case SqlJoinType.Right =>
                sqlBuilder.append("RIGHT OUTER JOIN")
            case SqlJoinType.Full =>
                sqlBuilder.append("FULL OUTER JOIN")
            case SqlJoinType.Cross =>
                sqlBuilder.append("CROSS JOIN")
            case SqlJoinType.UnsafeCustom(tokens) =>
                printUnsafeCustomTokens(tokens)

    /**
     * Prints a join condition.
     */
    def printJoinCondition(condition: SqlJoinCondition): Unit =
        condition match
            case SqlJoinCondition.On(onCondition) =>
                sqlBuilder.append("ON ")
                printExpr(onCondition)
            case SqlJoinCondition.Using(usingCondition) =>
                sqlBuilder.append("USING (")
                printList(usingCondition.toList): n =>
                    printIdent(n)
                sqlBuilder.append(")")

    /**
     * Prints a join table reference.
     */
    def printJoinTable(table: SqlTable.Join): Unit =
        printTable(table.left)
        sqlBuilder.append("\n")
        printSpace()
        printJoinType(table.joinType)
        sqlBuilder.append(" ")

        table.right match
            case _: SqlTable.Join =>
                sqlBuilder.append("(")
                sqlBuilder.append("\n")
                push()
                printSpace()
                printTable(table.right)
                pull()
                sqlBuilder.append("\n")
                printSpace()
                sqlBuilder.append(")")
            case _ =>
                printTable(table.right)

        for c <- table.condition do
            sqlBuilder.append(" ")
            printJoinCondition(c)

    /**
     * Dispatches a table node to its specific printer method.
     */
    def printTable(table: SqlTable): Unit =
        table match
            case ident: SqlTable.Ident =>
                printIdentTable(ident)
            case func: SqlTable.Func =>
                printFuncTable(func)
            case subquery: SqlTable.Subquery =>
                printSubqueryTable(subquery)
            case json: SqlTable.Json =>
                printJsonTable(json)
            case graph: SqlTable.Graph =>
                printGraphTable(graph)
            case join: SqlTable.Join =>
                printJoinTable(join)

    /**
     * Prints a row pattern `MEASURES` item.
     */
    def printRowPatternMeasureItem(item: SqlRowPatternMeasureItem): Unit =
        printExpr(item.expr)
        sqlBuilder.append(" AS ")
        printIdent(item.alias)

    /**
     * Prints an empty match mode keyword for `MATCH_RECOGNIZE`.
     */
    def printRecognizePatternEmptyMatchMode(mode: SqlRecognizePatternEmptyMatchMode): Unit =
        mode match
            case SqlRecognizePatternEmptyMatchMode.ShowEmptyMatches =>
                sqlBuilder.append("SHOW EMPTY MATCHES")
            case SqlRecognizePatternEmptyMatchMode.OmitEmptyMatches =>
                sqlBuilder.append("OMIT EMPTY MATCHES")
            case SqlRecognizePatternEmptyMatchMode.WithUnmatchedRows =>
                sqlBuilder.append("WITH UNMATCHED ROWS")

    /**
     * Prints a rows-per-match mode for `MATCH_RECOGNIZE`.
     */
    def printRecognizePatternRowsMode(mode: SqlRecognizePatternRowsMode): Unit =
        mode match
            case SqlRecognizePatternRowsMode.OneRow =>
                sqlBuilder.append("ONE ROW PER MATCH")
            case SqlRecognizePatternRowsMode.AllRows(mode) =>
                sqlBuilder.append("ALL ROWS PER MATCH")

                for em <- mode do
                    sqlBuilder.append(" ")
                    printRecognizePatternEmptyMatchMode(em)

    /**
     * Prints a match-recognize clause.
     */
    def printMatchRecognize(matchRecognize: SqlMatchRecognize): Unit =
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append("MATCH_RECOGNIZE(")
        push()

        if matchRecognize.partitionBy.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("PARTITION BY\n")
            printList(matchRecognize.partitionBy, ",\n")(printExpr |> printWithSpace)

        if matchRecognize.orderBy.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("ORDER BY\n")
            printList(matchRecognize.orderBy, ",\n")(printOrderingItem |> printWithSpace)

        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append("MEASURES\n")
        printList(matchRecognize.measures.toList, ",\n")(printRowPatternMeasureItem |> printWithSpace)

        for m <- matchRecognize.rowsMode do
            sqlBuilder.append("\n")
            printSpace()
            printRecognizePatternRowsMode(m)

        pull()
        sqlBuilder.append("\n")
        printRowPattern(matchRecognize.rowPattern)
        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append(")")

        for a <- matchRecognize.alias do
            sqlBuilder.append(" ")
            printTableAlias(a)

    /**
     * Prints a select item.
     */
    def printSelectItem(item: SqlSelectItem): Unit =
        item match
            case SqlSelectItem.Asterisk(table) =>
                for n <- table do
                    printIdent(n)
                    sqlBuilder.append(".")

                sqlBuilder.append("*")
            case SqlSelectItem.Expr(expr, alias) =>
                printExpr(expr)

                for a <- alias do
                    sqlBuilder.append(" AS ")
                    printIdent(a)

    /**
     * Prints a `GROUP BY` clause.
     */
    def printGroup(group: SqlGroup): Unit =
        sqlBuilder.append("GROUP BY")

        for q <- group.quantifier do
            sqlBuilder.append(" ")
            printQuantifier(q)

        sqlBuilder.append("\n")
        printList(group.items.toList, ",\n")(printGroupingItem |> printWithSpace)

    /**
     * Prints a grouping item.
     */
    def printGroupingItem(item: SqlGroupingItem): Unit =
        item match
            case SqlGroupingItem.EmptyGroup =>
                sqlBuilder.append("()")
            case SqlGroupingItem.Expr(item) =>
                printExpr(item)
            case SqlGroupingItem.Cube(items) =>
                sqlBuilder.append("CUBE(")
                printList(items.toList)(printExpr)
                sqlBuilder.append(")")
            case SqlGroupingItem.Rollup(items) =>
                sqlBuilder.append("ROLLUP(")
                printList(items.toList)(printExpr)
                sqlBuilder.append(")")
            case SqlGroupingItem.GroupingSets(items) =>
                sqlBuilder.append("GROUPING SETS(")
                printList(items.toList)(printGroupingItem)
                sqlBuilder.append(")")

    /**
     * Prints an ordering direction keyword.
     */
    def printOrdering(ordering: SqlOrdering): Unit =
        ordering match
            case SqlOrdering.Asc =>
                sqlBuilder.append("ASC")
            case SqlOrdering.Desc =>
                sqlBuilder.append("DESC")

    /**
     * Prints a nulls ordering keyword.
     */
    def printNullsOrdering(ordering: SqlNullsOrdering): Unit =
        sqlBuilder.append("NULLS ")

        ordering match
            case SqlNullsOrdering.First =>
                sqlBuilder.append("FIRST")
            case SqlNullsOrdering.Last =>
                sqlBuilder.append("LAST")

    /**
     * Prints an ordering item.
     */
    def printOrderingItem(item: SqlOrderingItem): Unit =
        item match
            case SqlOrderingItem.Expr(expr, ordering, nullsOrdering) =>
                printExpr(expr)

                val order =
                    ordering match
                        case None | Some(SqlOrdering.Asc) =>
                            SqlOrdering.Asc
                        case _ =>
                            SqlOrdering.Desc

                sqlBuilder.append(" ")
                printOrdering(order)

                for n <- nullsOrdering do
                    sqlBuilder.append(" ")
                    printNullsOrdering(n)
            case SqlOrderingItem.PathOrder(ordering) =>
                sqlBuilder.append("PATH ORDER ")
                printOrdering(ordering.getOrElse(SqlOrdering.Asc))

    /**
     * Prints a fetch unit keyword.
     */
    def printFetchUnit(unit: SqlFetchUnit): Unit =
        unit match
            case SqlFetchUnit.RowCount =>
                sqlBuilder.append("ROWS")
            case SqlFetchUnit.Percentage =>
                sqlBuilder.append("PERCENT ROWS")

    /**
     * Prints a fetch mode keyword.
     */
    def printFetchMode(mode: SqlFetchMode): Unit =
        mode match
            case SqlFetchMode.Only =>
                sqlBuilder.append("ONLY")
            case SqlFetchMode.WithTies =>
                sqlBuilder.append("WITH TIES")

    /**
     * Prints a `FETCH` clause.
     */
    def printFetch(fetch: SqlFetch): Unit =
        sqlBuilder.append("FETCH NEXT ")
        printExpr(fetch.limit)

        sqlBuilder.append(" ")
        printFetchUnit(fetch.unit)

        sqlBuilder.append(" ")
        printFetchMode(fetch.mode)

    /**
     * Prints a limit/offset clause.
     */
    def printLimit(limit: SqlLimit): Unit =
        for o <- limit.offset do
            sqlBuilder.append("OFFSET ")
            printExpr(o)
            sqlBuilder.append(" ROWS")

        for f <- limit.fetch do
            if limit.offset.isDefined then
                sqlBuilder.append(" ")

            printFetch(f)

    /**
     * Prints a lock wait mode keyword.
     */
    def printLockWaitMode(mode: SqlLockWaitMode): Unit =
        mode match
            case SqlLockWaitMode.NoWait =>
                sqlBuilder.append("NOWAIT")
            case SqlLockWaitMode.Wait(n) =>
                sqlBuilder.append("WAIT ")
                printExpr(n)
            case SqlLockWaitMode.SkipLocked =>
                sqlBuilder.append("SKIP LOCKED")

    /**
     * Prints a row-level lock clause.
     */
    def printLock(lock: SqlLock): Unit =
        lock match
            case SqlLock.Update(_) =>
                sqlBuilder.append("FOR UPDATE")
            case SqlLock.Share(_) =>
                sqlBuilder.append("FOR SHARE")

        for w <- lock.waitMode do
            sqlBuilder.append(" ")
            printLockWaitMode(w)

    /**
     * Prints the recursive keyword for a common table expression.
     */
    def printCteRecursive(): Unit =
        sqlBuilder.append("RECURSIVE")

    /**
     * Prints a row pattern quantifier.
     */
    def printRowPatternQuantifier(quantifier: SqlRowPatternQuantifier): Unit =
        quantifier match
            case SqlRowPatternQuantifier.Asterisk(false) =>
                sqlBuilder.append("*")
            case SqlRowPatternQuantifier.Asterisk(true) =>
                sqlBuilder.append("*?")
            case SqlRowPatternQuantifier.Plus(false) =>
                sqlBuilder.append("+")
            case SqlRowPatternQuantifier.Plus(true) =>
                sqlBuilder.append("+?")
            case SqlRowPatternQuantifier.Question(false) =>
                sqlBuilder.append("?")
            case SqlRowPatternQuantifier.Question(true) =>
                sqlBuilder.append("??")
            case SqlRowPatternQuantifier.Between(start, end, withQuestion) =>
                sqlBuilder.append("{")

                for s <- start do
                    printExpr(s)

                sqlBuilder.append(",")

                for e <- end do
                    printExpr(e)

                sqlBuilder.append("}")

                if withQuestion then
                    sqlBuilder.append("?")
            case SqlRowPatternQuantifier.Quantity(quantity) =>
                sqlBuilder.append("{")
                printExpr(quantity)
                sqlBuilder.append("}")

    /**
     * Prints a row pattern term.
     */
    def printRowPatternTerm(term: SqlRowPatternTerm): Unit =
        def printChild(node: SqlRowPatternTerm, parent: SqlRowPatternTerm): Unit =
            if node.precedence <= parent.precedence && node.ordinal != parent.ordinal then
                sqlBuilder.append("(")
                printRowPatternTerm(node)
                sqlBuilder.append(")")
            else
                printRowPatternTerm(node)

        term match
            case SqlRowPatternTerm.Pattern(name, _) =>
                printIdent(name)
            case SqlRowPatternTerm.Circumflex(_) =>
                sqlBuilder.append("^")
            case SqlRowPatternTerm.Dollar(_) =>
                sqlBuilder.append("$")
            case SqlRowPatternTerm.Exclusion(term, _) =>
                sqlBuilder.append("{-")
                printRowPatternTerm(term)
                sqlBuilder.append("-}")
            case SqlRowPatternTerm.Permute(terms, _) =>
                sqlBuilder.append("PERMUTE(")
                printList(terms.toList)(printRowPatternTerm)
                sqlBuilder.append(")")
            case SqlRowPatternTerm.Concatenation(left, right, quantifier) =>
                if quantifier.isDefined then
                    sqlBuilder.append("(")

                printChild(left, term)
                sqlBuilder.append(" ")
                printChild(right, term)

                if quantifier.isDefined then
                    sqlBuilder.append(")")
            case SqlRowPatternTerm.Union(left, right, quantifier) =>
                if quantifier.isDefined then
                    sqlBuilder.append("(")

                printChild(left, term)
                sqlBuilder.append(" | ")
                printChild(right, term)

                if quantifier.isDefined then
                    sqlBuilder.append(")")

        for q <- term.quantifier do
            printRowPatternQuantifier(q)

    /**
     * Prints a row sub-set item.
     */
    def printRowPatternSubsetItem(item: SqlRowPatternSubsetItem): Unit =
        printIdent(item.name)
        sqlBuilder.append(" = (")
        printList(item.patternNames.toList)(i => printIdent(i))
        sqlBuilder.append(")")

    /**
     * Prints a row pattern define item.
     */
    def printRowPatternDefineItem(item: SqlRowPatternDefineItem): Unit =
        printIdent(item.name)
        sqlBuilder.append(" AS ")
        printExpr(item.expr)

    /**
     * Prints a row pattern strategy.
     */
    def printRowPatternStrategy(strategy: SqlRowPatternStrategy): Unit =
        strategy match
            case SqlRowPatternStrategy.Initial =>
                sqlBuilder.append("INITIAL")
            case SqlRowPatternStrategy.Seek =>
                sqlBuilder.append("SEEK")

    /**
     * Prints a row pattern skip mode.
     */
    def printRowPatternSkipMode(mode: SqlRowPatternSkipMode): Unit =
        mode match
            case SqlRowPatternSkipMode.ToNextRow =>
                sqlBuilder.append("SKIP TO NEXT ROW")
            case SqlRowPatternSkipMode.PastLastRow =>
                sqlBuilder.append("SKIP PAST LAST ROW")
            case SqlRowPatternSkipMode.ToFirst(name) =>
                sqlBuilder.append("SKIP TO FIRST ")
                printIdent(name)
            case SqlRowPatternSkipMode.ToLast(name) =>
                sqlBuilder.append("SKIP TO LAST ")
                printIdent(name)
            case SqlRowPatternSkipMode.To(name) =>
                sqlBuilder.append("SKIP TO ")
                printIdent(name)

    /**
     * Prints a row pattern.
     */
    def printRowPattern(pattern: SqlRowPattern): Unit =
        push()

        for m <- pattern.afterMatchMode do
            printSpace()
            sqlBuilder.append("AFTER MATCH ")
            printRowPatternSkipMode(m)
            sqlBuilder.append("\n")

        printSpace()

        for s <- pattern.strategy do
            printRowPatternStrategy(s)
            sqlBuilder.append(" ")

        sqlBuilder.append("PATTERN (")
        printRowPatternTerm(pattern.pattern)
        sqlBuilder.append(")")

        if pattern.subset.nonEmpty then
            sqlBuilder.append("\n")
            printSpace()
            sqlBuilder.append("SUBSET\n")
            printList(pattern.subset, ",\n")(printRowPatternSubsetItem |> printWithSpace)

        sqlBuilder.append("\n")
        printSpace()
        sqlBuilder.append("DEFINE\n")
        printList(pattern.define.toList, ",\n")(printRowPatternDefineItem |> printWithSpace)

        pull()

    /**
     * Prints unsafe custom tokens, gluing punctuation to its operand:
     * a space is kept only between two word boundaries.
     */
    def printUnsafeCustomTokens(tokens: List[SqlUnsafeCustomToken]): Unit =
        var pendingSpace = false
        var openEnded = false
        for token <- tokens do
            val (closes, opens) = token match
                case SqlUnsafeCustomToken.Keyword(keyword) =>
                    (keyword.startsWith(")") || keyword.startsWith(","), keyword.endsWith("("))
                case SqlUnsafeCustomToken.Expr(_) => (false, false)
            if pendingSpace && !openEnded && !closes then
                sqlBuilder.append(" ")
            printUnsafeCustomToken(token)
            openEnded = opens
            pendingSpace = true

    /**
     * Prints a unsafe custom token.
     */
    def printUnsafeCustomToken(token: SqlUnsafeCustomToken): Unit =
        token match
            case SqlUnsafeCustomToken.Keyword(keyword) =>
                for c <- keyword do
                    sqlBuilder.append(c)
            case SqlUnsafeCustomToken.Expr(expr) =>
                printExpr(expr)

    /**
     * Prints a quoted identifier with proper escaping.
     */
    def printIdent(ident: String): Unit =
        if ident.isEmpty then
            throw new PrintException("An identifier cannot be empty.")

        sqlBuilder.append(leftQuote)

        for c <- ident do
            if c == rightQuote then
                sqlBuilder.append(rightQuote)

            sqlBuilder.append(c)

        sqlBuilder.append(rightQuote)

    /**
     * Prints a function name.
     */
    private def printFuncName(ident: String): Unit =
        if ident.isEmpty then
            throw new PrintException("An identifier cannot be empty.")

        val plainStart = (c: Char) =>
            (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
        val plainRest = (c: Char) => plainStart(c) || (c >= '0' && c <= '9')
 
        if plainStart(ident.head) && ident.tail.forall(plainRest) then
            sqlBuilder.append(ident)
        else
            printIdent(ident)

    /**
     * Prints a quoted string literal with single-quote and backslash escaping.
     */
    def printChars(chars: String): Unit =
        sqlBuilder.append("'")

        for c <- chars do
            if c == '\'' then
                sqlBuilder.append('\'')

            if c == '\\' && !standardEscapeStrings then
                sqlBuilder.append('\\')

            sqlBuilder.append(c)

        sqlBuilder.append("'")

    /**
     * Prints a list of items separated by a delimiter.
     */
    def printList[T](list: List[T], separator: String = ", ")(printer: T => Unit): Unit =
        for i <- list.indices do
            printer(list(i))

            if i < list.size - 1 then
                sqlBuilder.append(separator)

    /**
     * Prints the current indentation whitespace.
     */
    def printSpace(): Unit =
        val spaceString = (0 until spaceNum).map(_ => " ").mkString
        sqlBuilder.append(spaceString)

    /**
     * Increases the indentation depth by one level.
     */
    def push(): Unit =
        spaceNum += indent

    /**
     * Decreases the indentation depth by one level.
     */
    def pull(): Unit =
        spaceNum -= indent

    /**
     * Invokes the given printer function at the next indentation level.
     */
    def printWithSpace[T](f: T => Unit)(x: T): Unit =
        push()
        printSpace()
        f(x)
        pull()