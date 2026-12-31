package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.table.*
import sqala.test.StaticFixture.*

/**
 * JSON scalar functions: `JSON_SERIALIZE`, `JSON`, `JSON_VALUE`,
 * `JSON_QUERY` and `JSON_EXISTS`. Covers the generated sql, the inferred
 * result type, the operand forms, and the argument rules.
 */
class J1_JsonFunc extends munit.FunSuite:
    test("json scalar functions print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonSerialize(d.meta)))),
            lines(
                "SELECT",
                """    JSON_SERIALIZE("t1"."meta") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => json(d.body)))),
            lines(
                "SELECT",
                """    JSON("t1"."body") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.name")))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.name') AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.items")))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.items') AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonExists filters rows"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => jsonExists(d.meta, "$.name")).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    JSON_EXISTS("t1"."meta", '$.name')"""
            )
        )

    test("an optional operand keeps the optional result"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => (a = jsonSerialize(d.ometa), b = json(d.obody), c = jsonValue(d.ometa, "$.a"))))),
            lines(
                "SELECT",
                """    JSON_SERIALIZE("t1"."ometa") AS "c1",""",
                """    JSON("t1"."obody") AS "c2",""",
                """    JSON_VALUE("t1"."ometa", '$.a') AS "c3"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("json scalar functions yield optional results"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (jsonSerialize(d.meta): Option[String])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (json(d.body): Option[sqala.metadata.Json])))"), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonValue(d.meta, "$.a"): Option[String])))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonQuery(d.meta, "$.a"): Option[sqala.metadata.Json])))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonExists(d.meta, "$.a"): Option[Boolean])))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonValue(d.ometa, "$.a"): Option[String])))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => (jsonQuery(d.ometa, "$.a"): Option[sqala.metadata.Json])))"""), "")

    test("json scalar functions accept optional columns and subqueries"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonSerialize(d.ometa)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => json(d.obody)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonSerialize(from[Doc].map(x => max(x.meta)).asExpr)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => json(from[Doc].map(x => max(x.body)).asExpr)))"), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue(from[Doc].map(x => max(x.meta)).asExpr, "$.a")))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonQuery(from[Doc].map(x => max(x.meta)).asExpr, "$.a")))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].filter(d => jsonExists(from[Doc].map(x => max(x.meta)).asExpr, "$.a")))"""), "")

    test("jsonSerialize and jsonQuery require a json operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonSerialize(d.body)))")),
            List("Type String cannot be converted to SQL JSON.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonSerialize(d.id)))")),
            List("Type Int cannot be converted to SQL JSON.")
        )
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.body, "$.a")))""")),
            List("Type String cannot be converted to SQL JSON.")
        )

    test("json requires a string operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Doc].map(d => json(d.meta)))")),
            List("Type sqala.metadata.Json cannot be converted to SQL string.")
        )

    test("jsonValue and jsonExists require a json operand"):
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonValue(d.body, "$.a")))""")),
            List("Type String cannot be converted to SQL JSON.")
        )
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Doc].map(d => jsonExists(d.body, "$.a")))""")),
            List("Type String cannot be converted to SQL JSON.")
        )

    test("the path argument must be a literal string"):
        assert(compileErrors("QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, d.body)))").contains("path must be a constant string expression"))