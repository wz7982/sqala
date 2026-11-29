package sqala.printer

import sqala.ast.expr.*
import sqala.ast.order.SqlNullsOrdering.{First, Last}
import sqala.ast.order.SqlOrdering.{Asc, Desc}
import sqala.ast.order.{SqlOrdering, SqlOrderingItem}
import sqala.util.NonEmptyList

/**
 * SQL Server dialect printer.
 */
class SqlserverPrinter(override val standardEscapeStrings: Boolean) extends StandardSqlPrinter:
    override val leftQuote: Char = '['

    override val rightQuote: Char = ']'

    override def printCteRecursive(): Unit =
        ()

    override def printInlinedStringLiteralExpr(expr: SqlExpr.StringLiteral): Unit =
        sqlBuilder.append("N")
        printChars(expr.string)

    override def printInlinedTimeLiteralExpr(expr: SqlExpr.TimeLiteral): Unit =
        expr.`type` match
            case SqlTimeType.Timestamp(Some(SqlTimeZoneMode.With)) =>
                val cast = SqlExpr.Cast(
                    SqlExpr.StringLiteral(expr.time),
                    SqlType.Timestamp(Some(SqlTimeZoneMode.With))
                )
                printExpr(cast)
            case SqlTimeType.Timestamp(_) =>
                val cast = SqlExpr.Cast(
                    SqlExpr.StringLiteral(expr.time),
                    SqlType.Timestamp(None)
                )
                printExpr(cast)
            case SqlTimeType.Date =>
                val cast = SqlExpr.Cast(
                    SqlExpr.StringLiteral(expr.time),
                    SqlType.Date
                )
                printExpr(cast)
            case _ =>
                super.printInlinedTimeLiteralExpr(expr)

    override def printType(`type`: SqlType): Unit =
        `type` match
            case SqlType.Varchar(None) =>
                sqlBuilder.append("NVARCHAR(MAX)")
            case SqlType.Varchar(Some(l)) =>
                sqlBuilder.append("NVARCHAR")
                sqlBuilder.append("(")
                sqlBuilder.append(l)
                sqlBuilder.append(")")
            case SqlType.Timestamp(Some(SqlTimeZoneMode.With)) =>
                sqlBuilder.append("DATETIMEOFFSET")
            case SqlType.Timestamp(_) =>
                sqlBuilder.append("DATETIME2")
            case _ =>
                super.printType(`type`)

    override def printListAggFuncExpr(expr: SqlExpr.ListAggFunc): Unit =
        if expr.onOverflow.nonEmpty || expr.filter.nonEmpty then
            super.printListAggFuncExpr(expr)
        else
            val func = SqlExpr.GeneralFunc(
                expr.quantifier,
                "STRING_AGG",
                expr.expr :: expr.separator :: Nil,
                Nil,
                expr.withinGroup,
                None
            )
            printExpr(func)

    override def printOrderingItem(orderBy: SqlOrderingItem): Unit =
        orderBy match
            case SqlOrderingItem.Expr(expr, ordering, nullsOrdering) =>
                def printOrdering(ordering: SqlOrdering): Unit =
                    ordering match
                        case Asc => sqlBuilder.append("ASC")
                        case Desc => sqlBuilder.append("DESC")

                val order = ordering match
                    case None | Some(Asc) => Asc
                    case _ => Desc

                val orderExpr =
                    SqlExpr.Case(
                        NonEmptyList(
                            SqlCaseBranch(
                                SqlExpr.Binary(expr, SqlBinaryOperator.Is(false), SqlExpr.NullLiteral),
                                SqlExpr.NumberLiteral(1)
                            ),
                            Nil
                        ),
                        Some(SqlExpr.NumberLiteral(0))
                    )

                (order, nullsOrdering) match
                    case (_, None) | (Asc, Some(First)) | (Desc, Some(Last)) =>
                        printExpr(expr)
                        sqlBuilder.append(" ")
                        printOrdering(order)
                    case (Asc, Some(Last)) | (Desc, Some(First)) =>
                        printExpr(orderExpr)
                        sqlBuilder.append(" ")
                        printOrdering(order)
                        sqlBuilder.append(", ")
                        printExpr(expr)
                        sqlBuilder.append(" ")
                        printOrdering(order)
            case _ =>
                super.printOrderingItem(orderBy)