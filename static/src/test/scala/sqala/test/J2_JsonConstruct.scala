package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.table.*
import sqala.test.StaticFixture.*

/**
 * JSON constructors and aggregates: `JSON_OBJECT`, `JSON_ARRAY`,
 * `JSON_OBJECTAGG` and `JSON_ARRAYAGG`. Covers the generated sql, the
 * inferred result type, the pair list shapes, and the aggregate rules.
 */
class J2_JsonConstruct extends munit.FunSuite:
    test("jsonObject prints one pair per key and value"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject((d.id, d.body))))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject(((d.id, d.body), (d.body, d.id)))))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body", "t1"."body" VALUE "t1"."id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject(((d.id, d.body), (d.body, d.id), (d.id, d.id)))))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body", "t1"."body" VALUE "t1"."id", "t1"."id" VALUE "t1"."id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonObject accepts literal keys and subquery values"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject(("k", d.id))))),
            lines(
                "SELECT",
                """    JSON_OBJECT('k' VALUE "t1"."id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject((d.body, from[Doc].map(x => max(x.id)).asExpr))))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."body" VALUE (""",
                "        SELECT",
                """            MAX("t2"."id") AS "c1"""",
                "        FROM",
                """            "doc" AS "t2"""",
                "    )) AS \"c1\"",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonArray prints its operand"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray(d.id)))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray(d.id + 1)))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id" + 1) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(_ => jsonArray(Array(1, 2))))),
            lines(
                "SELECT",
                """    JSON_ARRAY(ARRAY[1, 2]) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Arr].map(a => jsonArray(a.nums)))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."nums") AS "c1"""",
                "FROM",
                """    "arr" AS "t1""""
            )
        )

    test("jsonArray expands a tuple into separate elements"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, d.body))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", "t1"."body") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, d.body, d.id))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", "t1"."body", "t1"."id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(_ => jsonArray((1, "x", true))))),
            lines(
                "SELECT",
                """    JSON_ARRAY(1, 'x', TRUE) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonArray tuple elements keep their own shape"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, (d.body, d.id)))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", ("t1"."body", "t1"."id")) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, d.obody))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", "t1"."obody") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, rank().over()))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", RANK() OVER ()) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, from[Doc].map(x => max(x.id)).asExpr))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", (""",
                "        SELECT",
                """            MAX("t2"."id") AS "c1"""",
                "        FROM",
                """            "doc" AS "t2"""",
                "    )) AS \"c1\"",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonArray accepts a subquery operand"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(_ => jsonArray(from[Doc].map(x => max(x.id)).asExpr)))),
            lines(
                "SELECT",
                "    JSON_ARRAY((",
                "        SELECT",
                """            MAX("t2"."id") AS "c1"""",
                "        FROM",
                """            "doc" AS "t2"""",
                "    )) AS \"c1\"",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("json aggregates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => (a = jsonArrayAgg(d.body, d.id.asc), b = jsonObjectAgg((d.body, d.id)))))),
            lines(
                "SELECT",
                """    JSON_ARRAYAGG("t1"."body" ORDER BY "t1"."id" ASC) AS "c1",""",
                """    JSON_OBJECTAGG("t1"."body" VALUE "t1"."id") AS "c2"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id""""
            )
        )

    test("json constructors and aggregates yield an optional json"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (jsonObject((d.id, d.body)): Option[sqala.metadata.Json])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (jsonArray(d.id): Option[sqala.metadata.Json])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (jsonArray((d.id, d.body)): Option[sqala.metadata.Json])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => (jsonArrayAgg(d.body, d.id.asc): Option[sqala.metadata.Json])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => (jsonObjectAgg((d.body, d.id)): Option[sqala.metadata.Json])))"), "")

    test("json aggregates accept ungrouped columns and a window clause"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonArrayAgg(d.body, d.id.asc)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonObjectAgg((d.body, d.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonArrayAgg(d.body, d.id.asc).over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonObjectAgg((d.body, d.id)).over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].groupBy(d => d.id).having(d => jsonArrayAgg(d.body, d.id.asc) === jsonArrayAgg(d.body, d.id.asc)).map(d => count()))"), "")

    test("json aggregates reject nested aggregates and window operands"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonArrayAgg(count(), d.id.asc)))")),
            List("Aggregate function calls cannot be nested.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonArrayAgg(rank().over(), d.id.asc)))")),
            List("Aggregate function calls cannot contain window function calls.")
        )

    test("jsonObject requires a list of pairs"):
        assert(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonObject(((d.id, d.body), d.id))))").contains("AsJsonObject"))

    test("jsonArray accepts expressions and tuples, not sequences"):
        assert(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonArray(Seq(1, 2))))").contains("This value cannot be converted to a query expression"))
        assert(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonArray(EmptyTuple)))").contains("This value cannot be converted to a query expression"))

    test("jsonArray rejects ungrouped columns after groupBy"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonArray(((d.id), d.body))))")),
            List("Column \"body\" must appear in `groupBy` or be used in an aggregate function.")
        )