package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.table.*
import sqala.test.StaticFixture.*

/**
 * JSON function behavior clauses: `RETURNING`, `PASSING`, `ON EMPTY`,
 * `ON ERROR`, wrapper and quotes behaviors, and `ON NULL`. Covers the
 * generated sql, the inferred result type, default-expression lowering,
 * and the per-function variant subset rules.
 */
class J5_JsonBehavior extends munit.FunSuite:
    test("jsonValue returning prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a")))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' RETURNING INTEGER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonValue onEmpty clauses print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onEmpty = nullOnEmpty)))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' NULL ON EMPTY) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onEmpty = errorOnEmpty)))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' ERROR ON EMPTY) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onEmpty = defaultOnEmpty(0))))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' RETURNING INTEGER DEFAULT 0 ON EMPTY) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonValue onError clauses print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onError = nullOnError)))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' NULL ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onError = errorOnError)))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' ERROR ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onError = defaultOnError(0))))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' RETURNING INTEGER DEFAULT 0 ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonValue passing prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", passing = (d.id, "id"))))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' PASSING "t1"."id" AS "id" RETURNING INTEGER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", passing = ((d.id, "id"), (d.body, "name")))))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' PASSING "t1"."id" AS "id", "t1"."body" AS "name") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonQuery wrapper clauses print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITH WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withArrayWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITH ARRAY WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withConditionalWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITH CONDITIONAL WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withUnconditionalWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITH UNCONDITIONAL WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withConditionalArrayWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITH CONDITIONAL ARRAY WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withUnconditionalArrayWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITH UNCONDITIONAL ARRAY WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withoutWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITHOUT WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withoutArrayWrapper)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITHOUT ARRAY WRAPPER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonQuery quotes clauses print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", quotes = keepQuotes)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' KEEP QUOTES) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", quotes = omitQuotes)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' OMIT QUOTES) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", quotes = keepQuotesOnScalarString)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' KEEP QUOTES ON SCALAR STRING) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", quotes = omitQuotesOnScalarString)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' OMIT QUOTES ON SCALAR STRING) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonQuery onEmpty and onError clauses print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", onEmpty = emptyObjectOnEmpty)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' EMPTY OBJECT ON EMPTY) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", onEmpty = emptyArrayOnEmpty)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' EMPTY ARRAY ON EMPTY) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", onError = emptyObjectOnError)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' EMPTY OBJECT ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", onError = emptyArrayOnError)))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' EMPTY ARRAY ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonQuery passing prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", passing = (d.id, "id"))))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' PASSING "t1"."id" AS "id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonExists onError clauses print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonExists(d.meta, "$.a", onError = trueOnError)))),
            lines(
                "SELECT",
                """    JSON_EXISTS("t1"."meta", '$.a' TRUE ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonExists(d.meta, "$.a", onError = falseOnError)))),
            lines(
                "SELECT",
                """    JSON_EXISTS("t1"."meta", '$.a' FALSE ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonExists(d.meta, "$.a", onError = unknownOnError)))),
            lines(
                "SELECT",
                """    JSON_EXISTS("t1"."meta", '$.a' UNKNOWN ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonExists(d.meta, "$.a", onError = errorOnError)))),
            lines(
                "SELECT",
                """    JSON_EXISTS("t1"."meta", '$.a' ERROR ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonExists passing prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonExists(d.meta, "$.a", passing = (d.id, "id"))))),
            lines(
                "SELECT",
                """    JSON_EXISTS("t1"."meta", '$.a' PASSING "t1"."id" AS "id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("json constructors onNull prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject((d.id, d.body), onNull = nullOnNull)))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body" NULL ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject((d.id, d.body), onNull = absentOnNull)))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body" ABSENT ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray(d.id, onNull = nullOnNull)))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id" NULL ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray(d.id, onNull = absentOnNull)))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id" ABSENT ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("json aggregates onNull prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonObjectAgg((d.body, d.id), onNull = nullOnNull)))),
            lines(
                "SELECT",
                """    JSON_OBJECTAGG("t1"."body" VALUE "t1"."id" NULL ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonArrayAgg(d.body, d.id.desc, absentOnNull)))),
            lines(
                "SELECT",
                """    JSON_ARRAYAGG("t1"."body" ORDER BY "t1"."id" DESC ABSENT ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id""""
            )
        )

    test("jsonValue returning yields the explicit optional type"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonValue[Int](d.meta, "$.a"): Option[Int])))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonValue[String](d.meta, "$.a"): Option[String])))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonValue[Int](d.meta, "$.a", passing = (d.id, "id"), onError = nullOnError): Option[Int])))"""), "")

    test("jsonValue returning with an optional type avoids nested options"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonValue[Option[Int]](d.meta, "$.a"): Option[Int])))"""), "")
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonValue[Option[Int]](d.meta, "$.a"): Option[Option[Int]])))""").nonEmpty
        )

    test("json behavior clauses reject variants outside the function subset"):
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onError = emptyArrayOnError)))""")
                .contains("The `jsonValue` `onError` clause accepts `errorOnError`, `nullOnError`, or `defaultOnError`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onEmpty = emptyObjectOnEmpty)))""")
                .contains("The `jsonValue` `onEmpty` clause accepts `errorOnEmpty`, `nullOnEmpty`, or `defaultOnEmpty`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", onError = trueOnError)))""")
                .contains("The `jsonQuery` `onError` clause accepts `errorOnError`, `nullOnError`, `emptyObjectOnError`, `emptyArrayOnError`, or `defaultOnError`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.a", onEmpty = nullOnEmpty)))""").isEmpty
        )
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonExists(d.meta, "$.a", onError = nullOnError)))""")
                .contains("The `jsonExists` `onError` clause accepts `errorOnError`, `trueOnError`, `falseOnError`, or `unknownOnError`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onError = emptyArrayOnError)))""")
                .contains("The `jsonValue` `onError` clause accepts `errorOnError`, `nullOnError`, or `defaultOnError`")
        )

    test("json default clause rejects non-value expressions"):
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onEmpty = defaultOnEmpty(d.id))))""")
                .contains("`defaultOnEmpty` and `defaultOnError` accept only value expressions")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onError = defaultOnError(d.id))))""")
                .contains("`defaultOnEmpty` and `defaultOnError` accept only value expressions")
        )

    test("jsonArrayAgg sortBy prints an order by clause"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonArrayAgg(d.body, d.id.asc)))),
            lines(
                "SELECT",
                """    JSON_ARRAYAGG("t1"."body" ORDER BY "t1"."id" ASC) AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id""""
            )
        )
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonArrayAgg(d.body, d.id.desc)))"""), "")
        assert(compileErrors("""QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonArrayAgg(d.body, count())))""").nonEmpty)

    test("jsonValue default clause must match the result type"):
        assert(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onEmpty = defaultOnEmpty(0))))""").isEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onError = defaultOnError(0))))""").isEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onEmpty = defaultOnEmpty("x"))))""").isEmpty)
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onEmpty = defaultOnEmpty("x"))))""")
                .contains("The `defaultOnEmpty` value must have the same type as the `jsonValue` result")
        )
        assert(
            compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onError = defaultOnError(0))))""")
                .contains("The `defaultOnError` value must have the same type as the `jsonValue` result")
        )