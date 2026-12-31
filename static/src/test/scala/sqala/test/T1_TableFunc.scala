package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*

class T1_TableFunc extends munit.FunSuite:
    case class Arr(
        id: Int,
        tags: Array[String],
        nums: Array[Int],
        onums: Option[Array[Int]]
    )

    test("unnest prints the array operand with a column alias"):
        assertEquals(
            sql(QueryCompiler.compile(from(unnest(Array(1, 2, 3))))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1"""",
                "FROM",
                """    UNNEST(ARRAY[1, 2, 3]) AS "t1"("x")"""
            )
        )

    test("unnest rows expose their element field"):
        assertEquals(
            sql(QueryCompiler.compile(from(unnest(Array(1, 2, 3))).map(t => t.x))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1"""",
                "FROM",
                """    UNNEST(ARRAY[1, 2, 3]) AS "t1"("x")"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from(unnest(Array(1, 2, 3))).filter(t => t.x > 1))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1"""",
                "FROM",
                """    UNNEST(ARRAY[1, 2, 3]) AS "t1"("x")""",
                "WHERE",
                """    "t1"."x" > 1"""
            )
        )

    test("unnestWithOrdinal adds the ordinal column"):
        assertEquals(
            sql(QueryCompiler.compile(from(unnestWithOrdinal(Array(1, 2, 3))))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1",""",
                """    "t1"."ordinal" AS "c2"""",
                "FROM",
                """    UNNEST(ARRAY[1, 2, 3]) WITH ORDINALITY AS "t1"("x", "ordinal")"""
            )
        )

    test("unnestWithOrdinal rows expose their fields"):
        assertEquals(
            sql(QueryCompiler.compile(from(unnestWithOrdinal(Array(1, 2, 3))).map(t => (t.x, t.ordinal)))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1",""",
                """    "t1"."ordinal" AS "c2"""",
                "FROM",
                """    UNNEST(ARRAY[1, 2, 3]) WITH ORDINALITY AS "t1"("x", "ordinal")"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from(unnestWithOrdinal(Array(1, 2, 3))).filter(t => t.ordinal > 1))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1",""",
                """    "t1"."ordinal" AS "c2"""",
                "FROM",
                """    UNNEST(ARRAY[1, 2, 3]) WITH ORDINALITY AS "t1"("x", "ordinal")""",
                "WHERE",
                """    "t1"."ordinal" > 1"""
            )
        )

    test("unnest joins laterally against array columns"):
        assertEquals(
            sql(QueryCompiler.compile(from[Arr].crossJoinLateral(a => unnest(a.nums)))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."tags" AS "c2",""",
                """    "t1"."nums" AS "c3",""",
                """    "t1"."onums" AS "c4",""",
                """    "t2"."x" AS "c5"""",
                "FROM",
                """    "arr" AS "t1"""",
                """    CROSS JOIN LATERAL UNNEST("t1"."nums") AS "t2"("x")"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Arr].crossJoinLateral(a => unnest(a.onums)))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."tags" AS "c2",""",
                """    "t1"."nums" AS "c3",""",
                """    "t1"."onums" AS "c4",""",
                """    "t2"."x" AS "c5"""",
                "FROM",
                """    "arr" AS "t1"""",
                """    CROSS JOIN LATERAL UNNEST("t1"."onums") AS "t2"("x")"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Arr].crossJoinLateral(a => unnest(a.tags)))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."tags" AS "c2",""",
                """    "t1"."nums" AS "c3",""",
                """    "t1"."onums" AS "c4",""",
                """    "t2"."x" AS "c5"""",
                "FROM",
                """    "arr" AS "t1"""",
                """    CROSS JOIN LATERAL UNNEST("t1"."tags") AS "t2"("x")"""
            )
        )

    test("annotated table function prints a custom function call"):
        assertEquals(
            sql(QueryCompiler.compile(from(generateSeries(1, 10)))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1"""",
                "FROM",
                """    generate_series(1, 10) AS "t1"("x")"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from(generateSeriesWithOrdinality(1, 10)))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1"""",
                "FROM",
                """    generate_series(1, 10) WITH ORDINALITY AS "t1"("x")"""
            )
        )

    test("generic table function rows expose their fields"):
        assertEquals(
            sql(QueryCompiler.compile(from(customTableFunction[Int]()).map(t => t.x))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1"""",
                "FROM",
                """    f() AS "t1"("x")"""
            )
        )

    test("annotated table function works in a query chain"):
        assertEquals(
            sql(QueryCompiler.compile(from(generateSeries(1, 10)).filter(t => t.x > 1))),
            lines(
                "SELECT",
                """    "t1"."x" AS "c1"""",
                "FROM",
                """    generate_series(1, 10) AS "t1"("x")""",
                "WHERE",
                """    "t1"."x" > 1"""
            )
        )

    test("annotated table function works as a lateral source"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Arr].crossJoinLateral(a => generateSeries(a.id, 10)).map((a, g) => (a.id, g.x))
            )),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t2"."x" AS "c2"""",
                "FROM",
                """    "arr" AS "t1"""",
                "    CROSS JOIN LATERAL generate_series(\"t1\".\"id\", 10) AS \"t2\"(\"x\")"
            )
        )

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

case class Series(x: Int)
case class GenRow[T](x: T)

@tableFunction("generate_series")
def generateSeries(start: Int, end: Int): FuncTable[Series] =
    throw new CompileTimeOnlyError("generateSeries")

@tableFunction("generate_series", true)
def generateSeriesWithOrdinality(start: Int, end: Int): FuncTable[Series] =
    throw new CompileTimeOnlyError("generateSeriesWithOrdinality")

@tableFunction("f")
def customTableFunction[T](): FuncTable[GenRow[T]] =
    throw new CompileTimeOnlyError("customTableFunction")