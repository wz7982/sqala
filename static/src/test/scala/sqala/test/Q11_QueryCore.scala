package sqala.test

import StaticFixture.*
import sqala.ast.expr.{SqlExpr, SqlType}
import sqala.ast.group.SqlGroupingItem
import sqala.ast.statement.{SqlQuery, SqlSelectItem}
import sqala.dialect.PostgresqlDialect
import sqala.metadata.{AsSqlExpr, column, table}
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*

import java.time.LocalDateTime
import scala.compiletime.testing.typeCheckErrors

case class QueryCompilerSummary(id: Int, name: String)

@table("accounts")
case class QueryCompilerAccount(@column("USER_ID") id: Int, name: String)

final class QueryCompilerCustomValue(val value: Int)

object QueryCompilerCustomValue:
    given AsSqlExpr[QueryCompilerCustomValue] with
        def sqlType: SqlType =
            SqlType.Int

        def asSqlExpr(x: QueryCompilerCustomValue, inlined: Boolean): SqlExpr =
            val expr: SqlExpr.NumberLiteral[Int] = SqlExpr.NumberLiteral(x.value)
            if inlined then SqlExpr.InlinedLiteral(expr) else expr

object FunctionAnnotationHelpers:
    @aggFunction("CUSTOM_AGG")
    def customAgg[T, S](x: T, sortBy: S): Option[T] =
        throw new CompileTimeOnlyError("customAgg")

    @aggFunction("CUSTOM_AGG")
    def customAggDistinct[T, S](x: T, sortBy: S): Option[T] =
        throw new CompileTimeOnlyError("customAggDistinct")

    @aggFunction("CUSTOM_PERCENTILE")
    def customPercentile[T, S](x: T, withinGroup: S): Option[T] =
        throw new CompileTimeOnlyError("customPercentile")

object QueryInlineHelpers:
    inline def next(x: Int): Int =
        x + 1

    inline def localAge(age: Int): Int =
        val nextAge = age + 1
        nextAge * 2

    inline def choose(flag: Boolean, a: Int, b: Int): Int =
        if flag then a else b

    inline def chooseGeneric[T](flag: Boolean, a: T, b: T): T =
        if flag then a else b

    inline def cast[T](x: T): T =
        x.asInstanceOf[T]

    inline def curried(x: Int)(y: Int): Int =
        x + y

    inline def nested(x: Int): Int =
        next(next(x))

    inline def baseline: Int =
        10

    inline def identityQuery(q: TableQuery[QueryCompilerAccount]): TableQuery[QueryCompilerAccount] =
        q

    extension (x: Int)
        inline def plusOne: Int =
            x + 1

    inline def tupleName(id: Int, name: String): String =
        name

    inline def matched(age: Int): Int =
        age match
            case 1 =>
                10
            case other if other > 20 =>
                other
            case _ =>
                0

class Q11_QueryCore extends munit.FunSuite:
    case class User(id: Int, name: String, age: Int)
    case class Post(id: Int, userId: Int, title: String)
    case class Event(start: LocalDateTime, finish: LocalDateTime)
    case class Money(amount: BigDecimal, qty: Int, ratio: Double, lng: Long)
    case class NullableItem(id: Int, score: Option[Long], name: Option[String])

    test("compiles a basic projection"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => u.name))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("compiles a filter and projection"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].filter(u => u.id === 1).map(u => u.name))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            )
        )

    test("from without map projects the whole row"):
        assertEquals(
            sql(QueryCompiler.compile(from[User])),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("table source compiles like an entity source"):
        assertEquals(
            sql(QueryCompiler.compile(from(tableRef[User]).filter(u => u.id === 1).map(u => u.name))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].join(tableRef[Post]).on((u, p) => u.id === p.userId).map((u, p) => (u.name, p.title)))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1",""",
                """    "t2"."title" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                """    INNER JOIN "post" AS "t2" ON "t1"."id" = "t2"."user_id""""
            )
        )

    test("compiles tuple and named tuple projections with sequential aliases"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (u.id, u.name)))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (x = u.id, y = u.name)))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("mapDistinct and whole row projection"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].mapDistinct(u => u.name))),
            lines(
                "SELECT DISTINCT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => u))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("sortBy supports modifiers, tuples, defaults and conditional clauses"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => u.age).sortBy(x => x.desc))),
            lines(
                "SELECT",
                """    "t1"."age" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "ORDER BY",
                """    "t1"."age" DESC"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .map(u => (id = u.id, age = u.age))
                        .sortBy(s => (s.id.ascNullsFirst, s.age.descNullsLast))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."age" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                "ORDER BY",
                """    "t1"."id" ASC NULLS FIRST,""",
                """    "t1"."age" DESC NULLS LAST"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].sortByIf(true)(u => u.id).sortByIf(false)(u => u.age)
                )
            ).endsWith("""    "t1"."id" ASC"""),
            true
        )

    test("filterIf and limit clauses"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .filterIf(true)(u => u.id === 1)
                        .filterIf(false)(u => u.name === "x")
                        .map(u => u.id)
                        .sortBy(x => x)
                        .take(10)
                        .drop(5)
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1""",
                "ORDER BY",
                """    "t1"."id" ASC""",
                "LIMIT 10 OFFSET 5"
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => u.id).drop(5))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "OFFSET 5"
            )
        )

    test("joins assign unique table aliases and combine conditions"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].join[Post].on((u, p) => u.id === p.userId)
                        .map((u, p) => (u.name, p.title))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1",""",
                """    "t2"."title" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                """    INNER JOIN "post" AS "t2" ON "t1"."id" = "t2"."user_id""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].join[Post].on((u, p) => u.id === p.userId).join[User].on((u, _, w) => u.id === w.id).map((u, p, w) => (u.name, p.title, w.name))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1",""",
                """    "t2"."title" AS "c2",""",
                """    "t3"."name" AS "c3"""",
                "FROM",
                """    "user" AS "t1"""",
                """    INNER JOIN "post" AS "t2" ON "t1"."id" = "t2"."user_id"""",
                """    INNER JOIN "user" AS "t3" ON "t1"."id" = "t3"."id""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].crossJoin[Post].map((u, p) => (u.name, p.title))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1",""",
                """    "t2"."title" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                """    CROSS JOIN "post" AS "t2""""
            )
        )

    test("subqueries allocate aliases after their inner query"):
        assertEquals(
            sql(QueryCompiler.compile(from(from[User].map(u => u.id)).map(x => x + 1))),
            lines(
                "SELECT",
                """    "t2"."c1" + 1 AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2""""
            )
        )

    test("nested named tuple projections resolve subquery columns"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(from[User].map(u => (x = u.id, a = u)))
                        .map(s => (s.a.name, s.x))
                )
            ),
            lines(
                "SELECT",
                """    "t2"."c3" AS "c1",""",
                """    "t2"."c1" AS "c2"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."id" AS "c2",""",
                """            "t1"."name" AS "c3",""",
                """            "t1"."age" AS "c4"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2""""
            )
        )

    test("join subquery alias order matches static"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].join(from[Post].map(p => p.id)).on((u, postId) => u.id === postId).map((u, postId) => (u.name, postId))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1",""",
                """    "t3"."c1" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                "    INNER JOIN (",
                "        SELECT",
                """            "t2"."id" AS "c1"""",
                "        FROM",
                """            "post" AS "t2"""",
                """    ) AS "t3" ON "t1"."id" = "t3"."c1""""
            )
        )

    test("nullable equality comparisons use IS [NOT] DISTINCT FROM"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[NullableItem].filter(n =>
                        n.score == 1L &&
                            n.id == Option(1) &&
                            n.name == "x" &&
                            n.score != 2L
                    )
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."score" AS "c2",""",
                """    "t1"."name" AS "c3"""",
                "FROM",
                """    "nullable_item" AS "t1"""",
                "WHERE",
                """    "t1"."score" IS NOT DISTINCT FROM 1 AND "t1"."id" IS NOT DISTINCT FROM 1 AND "t1"."name" IS NOT DISTINCT FROM 'x' AND "t1"."score" IS DISTINCT FROM 2"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[NullableItem].filter(n =>
                        n.score === 1L &&
                            n.name <> "x" &&
                            n.name === n.name
                    )
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."score" AS "c2",""",
                """    "t1"."name" AS "c3"""",
                "FROM",
                """    "nullable_item" AS "t1"""",
                "WHERE",
                """    "t1"."score" = 1 AND "t1"."name" <> 'x' AND "t1"."name" = "t1"."name""""
            )
        )

    test("comparison operators support standard and extension methods"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].filter(u =>
                        u.id == 1 &&
                            u.age != 2 &&
                            u.age < 30 &&
                            u.age <= 40 &&
                            u.age > 18 &&
                            u.age >= 10 &&
                            u.id === 5 &&
                            u.name == "z" &&
                            u.name <> "x" &&
                            u.name <=> "y"
                    )
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1 AND "t1"."age" <> 2 AND "t1"."age" < 30 AND "t1"."age" <= 40 AND "t1"."age" > 18 AND "t1"."age" >= 10 AND "t1"."id" = 5 AND "t1"."name" = 'z' AND "t1"."name" <> 'x' AND "t1"."name" IS NOT DISTINCT FROM 'y'"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].filter(u =>
                        u.name.contains("a") &&
                            u.name.startsWith("b") &&
                            u.name.endsWith("c") &&
                            u.name.like("d%")
                    )
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."name" LIKE '%a%' AND "t1"."name" LIKE 'b%' AND "t1"."name" LIKE '%c' AND "t1"."name" LIKE 'd%'"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[Event]
                        .filter(e => (e.start, e.finish).overlaps((e.start, e.finish)))
                        .map(e => e.start)
                )
            ),
            lines(
                "SELECT",
                """    "t1"."start" AS "c1"""",
                "FROM",
                """    "event" AS "t1"""",
                "WHERE",
                """    ("t1"."start", "t1"."finish") OVERLAPS ("t1"."start", "t1"."finish")"""
            )
        )

    test("expressions cover predicates, arithmetic and string operations"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .filter(u => u.id > 1 && u.name.like("A%"))
                        .filter(u => u.age.between(18, 30))
                        .filter(u => u.id.in(List(1, 2, 3)))
                        .map(u => u.age + 1)
                )
            ),
            lines(
                "SELECT",
                """    "t1"."age" + 1 AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" > 1 AND "t1"."name" LIKE 'A%' AND "t1"."age" BETWEEN 18 AND 30 AND "t1"."id" IN (1, 2, 3)"""
            )
        )

    test("case class projections and table metadata names"):
        assertEquals(
            sql(QueryCompiler.compile(from[QueryCompilerAccount].filter(a => a.id === 1).map(a => a.name))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "accounts" AS "t1"""",
                "WHERE",
                """    "t1"."USER_ID" = 1"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(from[User].map(u => QueryCompilerSummary(u.id, u.name))).map(s => s.name)
                )
            ),
            lines(
                "SELECT",
                """    "t2"."c2" AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."name" AS "c2"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2""""
            )
        )

    test("runtime values compile through AsSqlExpr instances"):
        val minAge = 18
        val limit = 10
        val flag = true
        val runtimeName = "Alice"
        assertEquals(
            sql(QueryCompiler.compile(from[User].filter(u => u.age > minAge).map(u => u.name))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."age" > 18"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (u.id, minAge)))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    18 AS "c2"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].filterIf(flag)(u => u.id === 1).take(limit))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1""",
                "LIMIT 10"
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => runtimeName))),
            lines(
                "SELECT",
                """    'Alice' AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("conditionally selected tuple expressions are rejected"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Item(id: Int, name: String)
val condition = true
def query = QueryCompiler.compile(
    from[Item].map(u => if condition then (u.id, u.name) else (u.id, u.name))
)
""")
        assert(errors.exists(_.message.contains("Expects a direct tuple with 2 elements for `map`")))

    test("non-serializable scalar result types are rejected"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
class NotSql(val value: Int)
case class Item(id: Int, name: String)
def query = QueryCompiler.compile(from[Item].filter(u => u.id === 1).map(_ => new NotSql(1)))
""")
        assert(errors.exists(_.message.contains("cannot be converted to a SQL value for `map`")), errors)
        assert(errors.exists(_.message.contains("define a `CustomField` instance")), errors)
        assert(errors.forall(!_.message.contains("Method `")), errors)

    test("takeWithTies and native string functions"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].sortBy(u => u.name).takeWithTies(5))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1"""",
                "ORDER BY",
                """    "t1"."name" ASC""",
                "FETCH NEXT 5 ROWS WITH TIES"
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .filter(u => u.name.toLowerCase.startsWith("a"))
                        .map(u => u.name.toUpperCase)
                )
            ),
            lines(
                "SELECT",
                """    UPPER("t1"."name") AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    LOWER("t1"."name") LIKE 'a%'"""
            )
        )

    test("table subqueries expose projected fields"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(from[User].map(u => (id = u.id, name = u.name)))
                        .filter(s => s.id === 1)
                        .map(s => s.name)
                )
            ),
            lines(
                "SELECT",
                """    "t2"."c2" AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."name" AS "c2"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2"""",
                "WHERE",
                """    "t2"."c1" = 1"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(from[User].map(u => (id = u.id, name = u.name))).map(t => t)
                )
            ),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1",""",
                """    "t2"."c2" AS "c2"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."name" AS "c2"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(from[User].map(u => u.name)).map(t => t)
                )
            ),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."name" AS "c1"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(
                        from(
                            from[User].map(u => (q = (x = u.id, name = u.name)))
                        ).map(t => t)
                    ).map(t => t.q.x)
                )
            ),
            lines(
                "SELECT",
                """    "t3"."c1" AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t2"."c1" AS "c1",""",
                """            "t2"."c2" AS "c2"""",
                "        FROM",
                "            (",
                "                SELECT",
                """                    "t1"."id" AS "c1",""",
                """                    "t1"."name" AS "c2"""",
                "                FROM",
                """                    "user" AS "t1"""",
                "            ) AS \"t2\"",
                "    ) AS \"t3\""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(
                        from[User].map(u => (pair = (u.id, u.name), age = u.age))
                    ).map(s => s.pair._1)
                )
            ),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."name" AS "c2",""",
                """            "t1"."age" AS "c3"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2""""
            )
        )

    test("aggregate functions compile to typed runtime expressions"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        (count(), count(u.id), countDistinct(u.name))
                    )
                )
            ),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1",""",
                """    COUNT("t1"."id") AS "c2",""",
                """    COUNT(DISTINCT "t1"."name") AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        (
                            sum(u.age),
                            avg(u.age),
                            max(u.age),
                            min(u.name),
                            anyValue(u.name),
                            covarPop(u.id, u.age),
                            regrSlope(u.id, u.age)
                        )
                    )
                )
            ),
            lines(
                "SELECT",
                """    SUM("t1"."age") AS "c1",""",
                """    AVG("t1"."age") AS "c2",""",
                """    MAX("t1"."age") AS "c3",""",
                """    MIN("t1"."name") AS "c4",""",
                """    ANY_VALUE("t1"."name") AS "c5",""",
                """    COVAR_POP("t1"."id", "t1"."age") AS "c6",""",
                """    REGR_SLOPE("t1"."id", "t1"."age") AS "c7"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        (
                            listAgg(u.name, ", ", u.id.desc),
                            percentileCont(0.5, u.age.asc)
                        )
                    )
                )
            ),
            lines(
                "SELECT",
                """    STRING_AGG("t1"."name", ', ' ORDER BY "t1"."id" DESC) AS "c1",""",
                """    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY "t1"."age" ASC) AS "c2"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("aggregate filter clauses combine conditions at runtime"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u => sum(u.age).filter(u.age > 0))
                )
            ),
            lines(
                "SELECT",
                """    SUM("t1"."age") FILTER (WHERE "t1"."age" > 0) AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        val minAge = 18
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        count().filter(u.age >= minAge).filter(u.name === "A")
                    )
                )
            ),
            lines(
                "SELECT",
                """    COUNT(*) FILTER (WHERE "t1"."age" >= 18 AND "t1"."name" = 'A') AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("BigDecimal implicit conversions compile correctly"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[Money]
                        .filter(m => m.amount > m.qty && m.amount > 1 && m.amount > 1.5 && m.amount > m.ratio)
                        .map(m =>
                            (
                                m.amount + m.qty,
                                m.amount + m.lng,
                                m.amount + m.ratio,
                                m.amount + 1
                            )
                        )
                )
            ),
            lines(
                "SELECT",
                """    "t1"."amount" + "t1"."qty" AS "c1",""",
                """    "t1"."amount" + "t1"."lng" AS "c2",""",
                """    "t1"."amount" + "t1"."ratio" AS "c3",""",
                """    "t1"."amount" + 1 AS "c4"""",
                "FROM",
                """    "money" AS "t1"""",
                "WHERE",
                """    "t1"."amount" > "t1"."qty" AND "t1"."amount" > 1 AND "t1"."amount" > 1.5 AND "t1"."amount" > "t1"."ratio""""
            )
        )

    test("scalar functions use annotation names and special AST nodes"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        (
                            upper(u.name),
                            lower(u.name),
                            substring(u.name, 2, 4),
                            overlay(u.name, "x", 1),
                            position("x", u.name),
                            abs(u.age),
                            mod(u.age, 2),
                            currentDate()
                        )
                    )
                )
            ),
            lines(
                "SELECT",
                """    UPPER("t1"."name") AS "c1",""",
                """    LOWER("t1"."name") AS "c2",""",
                """    SUBSTRING("t1"."name" FROM 2 FOR 4) AS "c3",""",
                """    OVERLAY("t1"."name" PLACING 'x' FROM 1) AS "c4",""",
                """    POSITION('x' IN "t1"."name") AS "c5",""",
                """    ABS("t1"."age") AS "c6",""",
                """    MOD("t1"."age", 2) AS "c7",""",
                """    CURRENT_DATE AS "c8"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("annotated functions honor withinGroup sortBy and Distinct conventions"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        (
                            FunctionAnnotationHelpers.customAgg(u.age, u.id.desc),
                            FunctionAnnotationHelpers.customAggDistinct(u.age, u.id.asc),
                            FunctionAnnotationHelpers.customPercentile(u.age, u.id.desc)
                        )
                    )
                )
            ),
            lines(
                "SELECT",
                """    CUSTOM_AGG("t1"."age" ORDER BY "t1"."id" DESC) AS "c1",""",
                """    CUSTOM_AGG(DISTINCT "t1"."age" ORDER BY "t1"."id" ASC) AS "c2",""",
                """    CUSTOM_PERCENTILE("t1"."age") WITHIN GROUP (ORDER BY "t1"."id" DESC) AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("aggregate filter rejects non-aggregate receivers and non-SQL arguments"):
        val filterErrors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Item(id: Int, age: Int)
def query = QueryCompiler.compile(from[Item].map(u => u.age.filter(true)))
""")
        assert(filterErrors.exists(_.message.contains("aggregate")))
        val argumentErrors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
class NotSql(val value: Int)
case class Item(id: Int, name: String)
def query = QueryCompiler.compile(from[Item].map(_ => countDistinct(new NotSql(1))))
""")
        assert(argumentErrors.exists(_.message.contains("cannot be converted to a SQL value")))

    test("query values bound to vals explain inline def reuse"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Item(id: Int)
val items = from[Item]
def query = QueryCompiler.compile(items.filter(u => u.id === 1))
""")
        assert(errors.exists(_.message.contains("Query method `items` is not supported yet.")), errors)
        assert(errors.exists(_.message.contains("define reusable queries with `inline def`")), errors)

    test("compile preserves concrete query subtypes"):
        val table: TableQuery[User] = QueryCompiler.compile(from[User])
        val selected: SelectQuery[String] = QueryCompiler.compile(from[User].map(u => u.name))
        val filtered: TableQuery[User] = QueryCompiler.compile(from[User].filter(u => u.id === 1))
        val sorted: SelectQuery[Int] = QueryCompiler.compile(from[User].map(u => u.age).sortBy(x => x))
        assert(table.isInstanceOf[TableQuery[?]])
        assert(selected.isInstanceOf[SelectQuery[?]])
        assert(filtered.isInstanceOf[TableQuery[?]])
        assert(sorted.isInstanceOf[SelectQuery[?]])
        val asBase: Query[String] = selected
        assertEquals(sql(asBase), sql(selected))

    test("external inline definitions expand inside query callbacks"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .filter(u => QueryInlineHelpers.next(u.age) === 20)
                        .map(u => QueryInlineHelpers.localAge(u.id))
                )
            ),
            lines(
                "SELECT",
                """    ("t1"."id" + 1) * 2 AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."age" + 1 = 20"""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from(from[User].map(u => (id = u.id, name = u.name)))
                        .map(row => QueryInlineHelpers.tupleName(row.id, row.name))
                )
            ),
            lines(
                "SELECT",
                """    "t2"."c2" AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."name" AS "c2"""",
                "        FROM",
                """            "user" AS "t1"""",
                """    ) AS "t2""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .filter(u => QueryInlineHelpers.matched(u.age) > 0)
                        .map(u =>
                            (
                                QueryInlineHelpers.chooseGeneric(u.id === 1, u.age, u.id),
                                QueryInlineHelpers.cast(QueryInlineHelpers.curried(u.id)(2)),
                                QueryInlineHelpers.nested(u.age),
                                QueryInlineHelpers.baseline,
                                {
                                    import QueryInlineHelpers.plusOne
                                    u.id.plusOne
                                }
                            )
                        )
                )
            ),
            lines(
                "SELECT",
                """    CASE WHEN "t1"."id" = 1 THEN "t1"."age" ELSE "t1"."id" END AS "c1",""",
                """    "t1"."id" + 2 AS "c2",""",
                """    "t1"."age" + 1 + 1 AS "c3",""",
                """    10 AS "c4",""",
                """    "t1"."id" + 1 AS "c5"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    CASE WHEN "t1"."age" = 1 THEN 10 WHEN "t1"."age" > 20 THEN "t1"."age" ELSE 0 END > 0"""
            )
        )

    test("local vals compile in query callbacks + level"):
        assertEquals(
            sql(
                QueryCompiler.compile {
                    val base = from[User]
                    val min = 18
                    val selected = base
                        .filter(u => {
                            val age = u.age
                            age > min
                        })
                    selected.map(u => {
                        val id = u.id
                        val name = u.name
                        val next = id + 1
                        (next, name)
                    })
                }
            ),
            lines(
                "SELECT",
                """    "t1"."id" + 1 AS "c1",""",
                """    "t1"."name" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."age" > 18"""
            )
        )

    test("SQL if expressions compile to CASE expressions"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .filter(u => if u.age >= 18 then true else u.id === 1)
                        .map(u => (u.id, if u.age > 30 then "senior" else "junior"))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    CASE WHEN "t1"."age" > 30 THEN 'senior' ELSE 'junior' END AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    CASE WHEN "t1"."age" >= 18 THEN TRUE ELSE "t1"."id" = 1 END"""
            )
        )

    test("Option map, flatMap, flatten and nested combinators compile scalar expressions"):
        val query = sql(
            QueryCompiler.compile(
                from[NullableItem].map(n =>
                    (
                        n.score.map(_ + 1),
                        n.name.map(_.length),
                        n.name.map(_.length).map(_ + 1),
                        n.name.flatMap(x => Some(x.length)),
                        Option(n.name).flatten,
                        Option(n.name).map(_.map(_.length)).flatten,
                        Option(n.name).flatMap(_.map(_.length))
                    )
                )
            )
        )
        assert(query.contains("\"t1\".\"score\" + 1 AS \"c1\""), query)
        assert(query.contains("CHAR_LENGTH(\"t1\".\"name\") AS \"c2\""), query)
        assert(query.contains("CHAR_LENGTH(\"t1\".\"name\") + 1 AS \"c3\""), query)
        assert(query.contains("CHAR_LENGTH(\"t1\".\"name\") AS \"c4\""), query)
        assert(query.contains("\"t1\".\"name\" AS \"c5\""), query)
        assert(query.contains("CHAR_LENGTH(\"t1\".\"name\") AS \"c6\""), query)
        assert(query.contains("CHAR_LENGTH(\"t1\".\"name\") AS \"c7\""), query)

    test("nullIf and Option.getOrElse compile to NULLIF and COALESCE"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[NullableItem].map(n =>
                        (
                            nullIf(n.id, 0),
                            nullIf(n.score, 0L),
                            nullIf(n.name, "x"),
                            n.score.getOrElse(0L),
                            n.name.getOrElse("anonymous")
                        )
                    )
                )
            ),
            lines(
                "SELECT",
                """    NULLIF("t1"."id", 0) AS "c1",""",
                """    NULLIF("t1"."score", 0) AS "c2",""",
                """    NULLIF("t1"."name", 'x') AS "c3",""",
                """    COALESCE("t1"."score", 0) AS "c4",""",
                """    COALESCE("t1"."name", 'anonymous') AS "c5"""",
                "FROM",
                """    "nullable_item" AS "t1""""
            )
        )

    test("manual Option lifting compiles inner SQL expressions"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        (
                            if u.age > 18 then Some(u.id) else None,
                            Option(u.name),
                            Some(u.age + 1),
                            Some(u.id).getOrElse(0)
                        )
                    )
                )
            ),
            lines(
                "SELECT",
                """    CASE WHEN "t1"."age" > 18 THEN "t1"."id" ELSE NULL END AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" + 1 AS "c3",""",
                """    COALESCE("t1"."id", 0) AS "c4"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].filter(u => Some(u.id).getOrElse(0) > 1)
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    COALESCE("t1"."id", 0) > 1"""
            )
        )

    test("nullIf rejects incompatible argument types"):
        val typeErrors = typeCheckErrors("""import sqala.static.dsl.*
val bad = nullIf(1, "x")
""")
        assert(
            typeErrors.exists(_.message.contains("Types Int and String are incompatible.")),
            typeErrors
        )
        val queryErrors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Item(id: Int)
def query = QueryCompiler.compile(from[Item].map(u => nullIf(u.id, "x")))
""")
        assert(queryErrors.nonEmpty, queryErrors)

    test("runtime if conditions still compile to SQL CASE expressions"):
        val flag = true
        val first = QueryCompiler.compile(
            from[User].map(u => if flag then u.name else "other")
        )
        assertEquals(
            sql(first),
            lines(
                "SELECT",
                """    CASE WHEN TRUE THEN "t1"."name" ELSE 'other' END AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        val dynamicFlag = sys.env.nonEmpty
        val second = QueryCompiler.compile(
            from[User].map(u => if dynamicFlag then u.name else "other")
        )
        val condition = if dynamicFlag then "TRUE" else "FALSE"
        assertEquals(
            sql(second),
            lines(
                "SELECT",
                s"""    CASE WHEN $condition THEN "t1"."name" ELSE 'other' END AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("SQL match expressions compile to simple and searched CASE expressions"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        u.name match
                            case "alice" =>
                                1
                            case "bob" =>
                                2
                            case _ =>
                                0
                    )
                )
            ),
            lines(
                "SELECT",
                """    CASE "t1"."name" WHEN 'alice' THEN 1 WHEN 'bob' THEN 2 ELSE 0 END AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        u.age match
                            case 1 | 2 =>
                                u.id
                            case other =>
                                other + 1
                    )
                )
            ),
            lines(
                "SELECT",
                """    CASE "t1"."age" WHEN 1 THEN "t1"."id" WHEN 2 THEN "t1"."id" ELSE "t1"."age" + 1 END AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        u.name match
                            case "alice" =>
                                u.id
                            case "bob" if u.age > 18 =>
                                u.age
                            case _ =>
                                0
                    )
                )
            ),
            lines(
                "SELECT",
                """    CASE WHEN "t1"."name" = 'alice' THEN "t1"."id" WHEN "t1"."name" = 'bob' AND "t1"."age" > 18 THEN "t1"."age" ELSE 0 END AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        u.age match
                            case age if age > 18 =>
                                u.name
                            case _ =>
                                "minor"
                    )
                )
            ),
            lines(
                "SELECT",
                """    CASE WHEN "t1"."age" > 18 THEN "t1"."name" ELSE 'minor' END AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("runtime match selectors still compile to SQL CASE expressions"):
        val selector = "alice"
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u =>
                        selector match
                            case "alice" =>
                                u.id
                            case "bob" =>
                                u.age
                            case _ =>
                                0
                    )
                )
            ),
            lines(
                "SELECT",
                """    CASE 'alice' WHEN 'alice' THEN "t1"."id" WHEN 'bob' THEN "t1"."age" ELSE 0 END AS "c1"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("query-level if expressions select branches at runtime"):
        val dynamicFlag = sys.env.nonEmpty
        val query = QueryCompiler.compile {
            val base = from[User]
            val source: TableQuery[User] =
                if dynamicFlag then base.filter(u => u.id === 1)
                else base.filter(u => u.id === 2)
            source.map(u => u.name)
        }
        val expected = if dynamicFlag then
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            )
        else
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 2"""
            )
        assertEquals(sql(query), expected)

    test("query-level match expressions select branches at runtime"):
        val choice = List(2).head
        val query = QueryCompiler.compile {
            val base = from[User]
            val source: TableQuery[User] =
                choice match
                    case 1 =>
                        base.filter(u => u.id === 1)
                    case other if other > 1 =>
                        base.filter(u => u.id === other)
                    case _ =>
                        base.filter(u => u.id === 0)
            source.map(u => u.name)
        }
        val expected = if choice == 1 then
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            )
        else
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 2"""
            )
        assertEquals(sql(query), expected)

    test("asInlinedExpr inlines literals in grouped expressions"):
        val compiled = QueryCompiler.compile(
            from[User]
                .groupBy(u => (u.age + 1).asInlinedExpr)
                .map(u => (u.age + 1).asInlinedExpr)
        )
        val query = compiled.query match
            case select: SqlQuery.Select =>
                select
            case _ =>
                fail("expected a SELECT query")
        val selectExpr = query.select.head match
            case SqlSelectItem.Expr(expr, _) =>
                expr
            case other =>
                fail(s"unexpected select item: $other")
        val groupExpr = query.groupBy.get.items.head match
            case SqlGroupingItem.Expr(expr) =>
                expr
            case other =>
                fail(s"unexpected grouping item: $other")
        def inlinedPlusOne(expr: SqlExpr): Boolean =
            expr match
                case SqlExpr.Binary(_, sqala.ast.expr.SqlBinaryOperator.Plus, SqlExpr.InlinedLiteral(_: SqlExpr.NumberLiteral[?])) =>
                    true
                case _ =>
                    false
        assert(inlinedPlusOne(selectExpr), selectExpr)
        assert(inlinedPlusOne(groupExpr), groupExpr)

    test("literal query-level control flow validates both branches and keeps selected aliases"):
        val query = QueryCompiler.compile(
            if true then
                from[User].groupBy(u => u.age + 1).map(u => u.age + 1)
            else
                from[User]
                    .join[Post].on((u, p) => u.id === p.userId)
                    .groupBy((u, p) => u.age + 1)
                    .map((u, p) => u.age + 1)
        )
        assertEquals(
            sql(query),
            lines(
                "SELECT",
                """    "t1"."age" + 1 AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "GROUP BY",
                """    "t1"."age" + 1"""
            )
        )

    test("query-level control flow allocates following aliases along the selected branch"):
        val flag = true
        val trueQuery = QueryCompiler.compile {
            val selected: TableQuery[User] =
                if flag then from[User]
                else from(
                    from[User].join[Post].on((u, p) => u.id === p.userId)
                        .map((u, p) => u)
                )
            from(selected).map(u => u.name)
        }
        val trueSql = sql(trueQuery)
        assert(trueSql.contains("""AS "t2""""))
        assert(trueSql.contains(""""t2"."c2""""))
        assert(!trueSql.contains(""""t4""""))

        val falseFlag = false
        val falseQuery = QueryCompiler.compile {
            val selected: TableQuery[User] =
                if falseFlag then from[User]
                else from(
                    from[User].join[Post].on((u, p) => u.id === p.userId)
                        .map((u, p) => u)
                )
            from(selected).map(u => u.name)
        }
        val falseSql = sql(falseQuery)
        assert(falseSql.contains("""AS "t4""""))
        assert(falseSql.contains(""""t4"."c2""""))
        assert(!falseSql.contains(""""t2"."c2""""))

    test("external inline definitions can return queries"):
        val query: TableQuery[QueryCompilerAccount] =
            QueryCompiler.compile(
                QueryInlineHelpers.identityQuery(from[QueryCompilerAccount])
                    .filter(a => a.id === 1)
            )
        assertEquals(
            sql(query),
            lines(
                "SELECT",
                """    "t1"."USER_ID" AS "c1",""",
                """    "t1"."name" AS "c2"""",
                "FROM",
                """    "accounts" AS "t1"""",
                "WHERE",
                """    "t1"."USER_ID" = 1"""
            )
        )

    test("unsupported runtime expressions fall back to AsSqlExpr when possible"):
        val base = 10
        val computed = {
            val a = 3
            a * 4
        }
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User]
                        .filter(u => u.age > base + computed)
                        .map(u => (u.id, (base + computed).toString.length))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    2 AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."age" > 22"""
            )
        )
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Item(id: Int, age: Int)
def query = QueryCompiler.compile(from[Item].map(u => u.id.toString))
""")
        assert(errors.exists(_.message.contains("unsupported expression method `toString` for `map`")), errors)
        assert(errors.forall(!_.message.contains("Method `")), errors)
        val runtimeCustom = 7
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[User].map(u => (u.id, new QueryCompilerCustomValue(runtimeCustom)))
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    7 AS "c2"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )