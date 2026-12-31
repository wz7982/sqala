package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.table.*
import sqala.test.StaticFixture.*

/**
 * JSON table behavior clauses: path-column `FORMAT JSON`, wrapper,
 * quotes, `ON EMPTY` and `ON ERROR`; EXISTS column `ON ERROR`; table
 * `ON ERROR`, `PASSING` and path alias; nested path alias. Covers the
 * generated sql, the per-position variant subset rules, and the
 * path-column default type rule.
 */
class J6_JsonTableClauses extends munit.FunSuite:
    test("jsonTable path column format prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", format = formatJson))))).map(t => t.a))),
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
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", wrapper = withArrayWrapper, quotes = keepQuotes))))).map(t => t.a))),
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
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onEmpty = nullOnEmpty, onError = errorOnError))))).map(t => t.a))),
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
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onEmpty = defaultOnEmpty(0)))))).map(t => t.a))),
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
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", format = formatJson, wrapper = withConditionalArrayWrapper, quotes = omitQuotesOnScalarString, onEmpty = emptyArrayOnEmpty, onError = defaultOnError(0)))))).map(t => t.a))),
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
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((e = existsColumn("$.c", onError = falseOnError))))).map(t => t.e))),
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
        assertEquals(
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = emptyOnError)).map(t => t.a))),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                "        EMPTY ON ERROR",
                """    ) AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = errorOnError)).map(t => t.a))),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                "        ERROR ON ERROR",
                """    ) AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = emptyArrayOnError)).map(t => t.a))),
            lines(
                "SELECT",
                """    "t1"."c1" AS "c1"""",
                "FROM",
                "    JSON_TABLE(",
                "        '{}', '$' COLUMNS(",
                """            "c1" INTEGER PATH '$.a'""",
                "        )",
                "        EMPTY ARRAY ON ERROR",
                """    ) AS "t1""""
            )
        )

    test("jsonTable path alias prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), pathAlias = "p")).map(t => t.a))),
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

    test("jsonTable nested path alias prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((n = nestedColumns("$.obj", "o")((b = pathColumn[String]("$.b"))))))).map(t => t.b))),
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
            sql(QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), passing = (1, "x"))).map(t => t.a))),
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

    test("json table clauses reject variants outside the position subset"):
        assert(
            compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onError = trueOnError))))).map(t => t.a))""")
                .contains("The `pathColumn` `onError` clause accepts `errorOnError`, `nullOnError`, `emptyObjectOnError`, `emptyArrayOnError`, or `defaultOnError`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((e = existsColumn("$.c", onError = nullOnError))))).map(t => t.e))""")
                .contains("The `existsColumn` `onError` clause accepts `errorOnError`, `trueOnError`, `falseOnError`, or `unknownOnError`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = nullOnError)).map(t => t.a))""")
                .contains("The `jsonTable` `onError` clause accepts `errorOnError`, `emptyOnError`, or `emptyArrayOnError`")
        )

    test("jsonTable path column default clause must match the column type"):
        assertEquals(compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onEmpty = defaultOnEmpty(0)))))).map(t => t.a))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onError = defaultOnError(0)))))).map(t => t.a))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[String]("$.a", onEmpty = defaultOnEmpty("x")))))).map(t => t.a))"""), "")
        assert(
            compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a", onEmpty = defaultOnEmpty("x")))))).map(t => t.a))""")
                .contains("The `defaultOnEmpty` value must have the same type as the `pathColumn` result")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from(jsonTable("{}", "$", columns((a = pathColumn[String]("$.a", onError = defaultOnError(0)))))).map(t => t.a))""")
                .contains("The `defaultOnError` value must have the same type as the `pathColumn` result")
        )