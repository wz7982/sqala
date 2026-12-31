package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*

import scala.compiletime.testing.typeCheckErrors

class J8_JsonTable extends munit.FunSuite:
    case class Doc(id: Int, body: String)

    test("jsonTable prints path columns"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))))).map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable prints ordinality and nested columns"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    jsonTable(
                        """{"a": 1, "obj": {"b": "abc", "c": 2}}""",
                        "$",
                        columns((
                            o = ordinalColumn,
                            a = pathColumn[Int]("$.a"),
                            n = nestedColumns("$.obj")((
                                b = pathColumn[String]("$.b"),
                                c = existsColumn("$.c")
                            ))
                        ))
                    )
                ).map(t => (t.o, t.a, t.b, t.c))
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1",""",
                """    "t1"."c2" AS "c2",""",
                """    "t1"."c3" AS "c3",""",
                """    "t1"."c4" AS "c4"""",
                "FROM",
                "    JSON_TABLE(",
                """        '{"a": 1, "obj": {"b": "abc", "c": 2}}', '$' COLUMNS(""",
                """            "c1" FOR ORDINALITY,""",
                """            "c2" INTEGER PATH '$.a',""",
                "            NESTED PATH '$.obj' COLUMNS(",
                """                "c3" VARCHAR PATH '$.b',""",
                """                "c4" BOOLEAN EXISTS PATH '$.c'""",
                "            )",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable path column format prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", format = formatJson)))))
                    .map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER FORMAT JSON PATH '$.a'""",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable path column wrapper and quotes print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    jsonTable(
                        "{}",
                        "$",
                        columns((a = pathColumn[Int]("$.a", wrapper = withArrayWrapper, quotes = keepQuotes)))
                    )
                ).map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a' WITH ARRAY WRAPPER KEEP QUOTES""",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable path column onEmpty and onError print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    jsonTable(
                        "{}",
                        "$",
                        columns((
                            a = pathColumn[Int]("$.a", onEmpty = nullOnEmpty, onError = errorOnError)
                        ))
                    )
                ).map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a' NULL ON EMPTY ERROR ON ERROR""",
                "        )",
                """    ) AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    jsonTable(
                        "{}",
                        "$",
                        columns((a = pathColumn[Int]("$.a", onEmpty = defaultOnEmpty(0))))
                    )
                ).map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a' DEFAULT 0 ON EMPTY""",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable path column combines all clauses"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    jsonTable(
                        "{}",
                        "$",
                        columns((
                            a = pathColumn[Int](
                                "$.a",
                                format = formatJson,
                                wrapper = withConditionalArrayWrapper,
                                quotes = omitQuotesOnScalarString,
                                onEmpty = emptyArrayOnEmpty,
                                onError = defaultOnError(0)
                            )
                        ))
                    )
                ).map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER FORMAT JSON PATH '$.a' WITH CONDITIONAL ARRAY WRAPPER OMIT QUOTES ON SCALAR STRING EMPTY ARRAY ON EMPTY DEFAULT 0 ON ERROR""",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable exists column onError prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(jsonTable("{}", "$", columns((e = existsColumn("$.c", onError = falseOnError)))))
                    .map(t => t.e)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" BOOLEAN EXISTS PATH '$.c' FALSE ON ERROR""",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable onError prints the expected sql"):
        val expected = (mode: String) =>
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                s"        $mode ON ERROR",
                """    ) AS "t1""""
            )
        assertEquals(
            sql(QueryCompiler.compile(
                from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = emptyOnError))
                    .map(t => t.a)
            )),
            expected("EMPTY")
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = errorOnError))
                    .map(t => t.a)
            )),
            expected("ERROR")
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = emptyArrayOnError))
                    .map(t => t.a)
            )),
            expected("EMPTY ARRAY")
        )

    test("jsonTable path alias and nested path alias print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), pathAlias = "p"))
                    .map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                """        '{}', '$' AS "p" COLUMNS(""",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                """    ) AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    jsonTable(
                        "{}",
                        "$",
                        columns((
                            n = nestedColumns("$.obj", "o")((b = pathColumn[String]("$.b")))
                        ))
                    )
                ).map(t => t.b)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            NESTED PATH '$.obj' AS "o" COLUMNS(""",
                """                "c1" VARCHAR PATH '$.b'""",
                "            )",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("jsonTable passing prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    jsonTable(
                        "{}",
                        "$",
                        columns((a = pathColumn[Int]("$.a"))),
                        passing = (1, "x")
                    )
                ).map(t => t.a)
            )),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                """        '{}', '$' PASSING 1 AS "x" COLUMNS(""",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                """    ) AS "t1""""
            )
        )

    test("lateral jsonTable prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].crossJoinLateral(d =>
                    jsonTable(d.body, "$", columns((a = pathColumn[Int]("$.a"))))
                ).map((d, j) => (d.id, j.a))
            )),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t2"."c1" AS "c2"""",
                "FROM",
                """    "doc" AS "t1"""",
                "    CROSS JOIN LATERAL JSON_TABLE(",
                """        "t1"."body", '$' COLUMNS(""",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                """    ) AS "t2""""
            )
        )

    test("jsonTable output row types"):
        val errors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
def q = QueryCompiler.compile(
    from(
        jsonTable(
            "{}",
            "$",
            columns((
                o = ordinalColumn,
                a = pathColumn[Int]("$.a"),
                n = nestedColumns("$.obj")((
                    b = pathColumn[String]("$.b"),
                    c = existsColumn("$.c")
                ))
            ))
        )
    ).map(t => (
        o = t.o: Int,
        a = t.a: Option[Int],
        b = t.b: Option[String],
        c = t.c: Boolean
    ))
)
"""
        )
        assertEquals(errors.map(_.message), Nil)

    test("jsonTable rejects invalid behavior variants and defaults"):
        val pathError = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
def q = QueryCompiler.compile(
    from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onError = trueOnError)))))
        .map(t => t.a)
)
"""
        )
        assert(
            pathError.exists(_.message.contains("The `pathColumn` `onError` clause accepts `errorOnError`, `nullOnError`, `emptyObjectOnError`, `emptyArrayOnError`, or `defaultOnError`")),
            pathError.map(_.message)
        )
        val existsError = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
def q = QueryCompiler.compile(
    from(jsonTable("{}", "$", columns((e = existsColumn("$.c", onError = nullOnError)))))
        .map(t => t.e)
)
"""
        )
        assert(
            existsError.exists(_.message.contains("The `existsColumn` `onError` clause accepts `errorOnError`, `trueOnError`, `falseOnError`, or `unknownOnError`")),
            existsError.map(_.message)
        )
        val tableError = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
def q = QueryCompiler.compile(
    from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = nullOnError))
        .map(t => t.a)
)
"""
        )
        assert(
            tableError.exists(_.message.contains("The `jsonTable` `onError` clause accepts `errorOnError`, `emptyOnError`, or `emptyArrayOnError`")),
            tableError.map(_.message)
        )
        val defaultMismatch = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
def q = QueryCompiler.compile(
    from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onEmpty = defaultOnEmpty("x"))))))
        .map(t => t.a)
)
"""
        )
        assert(
            defaultMismatch.exists(_.message.contains("The `defaultOnEmpty` value must have the same type as the `pathColumn` result")),
            defaultMismatch.map(_.message)
        )
        val defaultValueExpr = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Doc(id: Int, body: String)
def q = QueryCompiler.compile(
    from[Doc].crossJoinLateral(d =>
        jsonTable(
            d.body,
            "$",
            columns((a = pathColumn[Int]("$.a", onEmpty = defaultOnEmpty(d.id))))
        )
    ).map((d, j) => j.a)
)
"""
        )
        assert(
            defaultValueExpr.exists(_.message.contains("`defaultOnEmpty` and `defaultOnError` accept only value expressions")),
            defaultValueExpr.map(_.message)
        )