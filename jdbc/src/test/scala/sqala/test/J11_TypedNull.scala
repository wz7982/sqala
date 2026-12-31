package sqala.test

import sqala.ast.expr.{SqlExpr, SqlTimeZoneMode, SqlType}
import sqala.jdbc.JdbcEncoder
import sqala.jdbc.printer.PostgresqlJdbcPrinter
import sqala.static.compiler.QueryCompiler
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{PreparedStatement, Types}
import scala.collection.mutable.ListBuffer

class J11_TypedNull extends munit.FunSuite:
    private def render(expr: SqlExpr): (String, List[Any]) =
        val printer = new PostgresqlJdbcPrinter(false)
        printer.printExpr(expr)
        printer.sql -> printer.args.toList.map(_.value: Any)

    test("typed null literals parameterize unless inlined"):
        assertEquals(
            render(SqlExpr.TypedNullLiteral(SqlType.Int)),
            ("?", List(None))
        )
        assertEquals(
            render(SqlExpr.InlinedLiteral(SqlExpr.TypedNullLiteral(SqlType.Int))),
            ("CAST(NULL AS INTEGER)", Nil)
        )

    test("static queries use typed null literals and honor inlining"):
        case class Item(id: Int)
        val query = QueryCompiler.compile(
            from[Item].map(_ =>
                (
                    a = Option.empty[Int],
                    b = (Option.empty[String]).asInlinedExpr
                )
            )
        )
        val printer = new PostgresqlJdbcPrinter(false)
        printer.printQuery(query.query)
        assert(printer.sql.contains("? AS \"c1\""), printer.sql)
        assert(printer.sql.contains("CAST(NULL AS VARCHAR) AS \"c2\""), printer.sql)
        assertEquals(printer.args.toList.map(_.value: Any), List(None))

    test("typed null encoder maps SQL types to JDBC types"):
        assertEquals(JdbcEncoder.jdbcType(SqlType.Varchar(None)), Types.VARCHAR)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Int), Types.INTEGER)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Long), Types.BIGINT)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Float), Types.REAL)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Double), Types.DOUBLE)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Decimal(None)), Types.DECIMAL)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Date), Types.DATE)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Timestamp(None)), Types.TIMESTAMP)
        assertEquals(
            JdbcEncoder.jdbcType(SqlType.Timestamp(Some(SqlTimeZoneMode.With))),
            Types.TIMESTAMP_WITH_TIMEZONE
        )
        assertEquals(JdbcEncoder.jdbcType(SqlType.Time(None)), Types.TIME)
        assertEquals(
            JdbcEncoder.jdbcType(SqlType.Time(Some(SqlTimeZoneMode.With))),
            Types.TIME_WITH_TIMEZONE
        )
        assertEquals(JdbcEncoder.jdbcType(SqlType.Boolean), Types.BOOLEAN)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Json), Types.OTHER)
        assertEquals(JdbcEncoder.jdbcType(SqlType.Array(SqlType.Int)), Types.ARRAY)

        val calls = ListBuffer.empty[(String, Int, Int)]
        val statement = Proxy.newProxyInstance(
            classOf[PreparedStatement].getClassLoader,
            Array(classOf[PreparedStatement]),
            new InvocationHandler:
                def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
                    if method.getName == "setNull" then
                        calls += ((method.getName, args(0).asInstanceOf[Int], args(1).asInstanceOf[Int]))
                    null.asInstanceOf[AnyRef]
        ).asInstanceOf[PreparedStatement]
        JdbcEncoder.typedNullArg(SqlType.Int).bind(statement, 1)
        assertEquals(calls.toList, List(("setNull", 1, Types.INTEGER)))