package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.table.*
import sqala.test.StaticFixture.*

/**
 * The `IS JSON` predicate family: `IS JSON`, `IS JSON OBJECT`,
 * `IS JSON ARRAY` and `IS JSON SCALAR`. Covers the generated sql, the
 * inferred result type, the clause positions, and the operand rule.
 */
class J3_JsonPredicate extends munit.FunSuite:
    test("is json predicates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => d.body.isJson).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    "t1"."body" IS JSON"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => d.body.isJsonObject).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    "t1"."body" IS JSON OBJECT"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => d.body.isJsonArray).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    "t1"."body" IS JSON ARRAY"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => d.body.isJsonScalar).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    "t1"."body" IS JSON SCALAR"""
            )
        )

    test("is json predicates combine with boolean operators"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => d.body.isJson && d.body.isJsonArray).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    "t1"."body" IS JSON AND "t1"."body" IS JSON ARRAY"""
            )
        )

    test("is json predicates work in having and on"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].groupBy(d => d.id).having(d => max(d.body).isJson).map(d => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id"""",
                "HAVING",
                """    MAX("t1"."body") IS JSON"""
            )
        )
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].join[Doc].on((a, b) => a.body.isJson).map((a, b) => a.id))"), "")

    test("is json predicates yield a boolean, optional for an optional operand"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.body.isJson: Boolean)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.body.isJsonObject: Boolean)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.body.isJsonArray: Boolean)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.body.isJsonScalar: Boolean)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.obody.isJson: Option[Boolean])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.obody.isJsonObject: Option[Boolean])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.obody.isJsonArray: Option[Boolean])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].map(d => (d.obody.isJsonScalar: Option[Boolean])))"), "")

    test("is json predicates accept string operand forms"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].filter(d => "x".isJson))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Doc].filter(d => (d.body ++ "x").isJson))"""), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Doc].filter(d => (from[Doc].map(x => max(x.body)).asExpr).isJson))"), "")

    test("is json predicates reject a non-string operand"):
        assert(compileErrors("QueryCompiler.compile(from[Doc].map(d => d.id.isJson))").contains("isJson"))
        assert(compileErrors("QueryCompiler.compile(from[Doc].map(d => d.meta.isJson))").contains("isJson"))