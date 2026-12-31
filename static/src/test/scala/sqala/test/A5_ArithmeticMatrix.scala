package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, messages, sql}

/**
 * Arithmetic operators across operand forms and inner types, including
 * optional operands and scalar subqueries.
 */
class A5_ArithmeticMatrix extends munit.FunSuite:
    test("arithmetic operators print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = w.id + 1, b = w.id - 1L, c = w.id * 1.0, d = w.id / 2, e = w.id % 2, f = -w.id)))),
            lines(
                "SELECT",
                """    "t1"."id" + 1 AS "c1",""",
                """    "t1"."id" - 1 AS "c2",""",
                """    "t1"."id" * 1.0 AS "c3",""",
                """    "t1"."id" / 2 AS "c4",""",
                """    MOD("t1"."id", 2) AS "c5",""",
                """    -("t1"."id") AS "c6"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("arithmetic accepts every numeric operand form"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id - 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id * 1.0))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id / 2))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id % 2))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score * w.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + Option(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + w.id * 2))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + from[Wide].map(x => max(x.id)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => 1 + w.id))"), "")

    test("arithmetic accepts aggregates and windows in a legal projection"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).map(w => sum(w.id) + count()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count() + 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + count().over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count().over() * 2L))"), "")

    test("addition rejects non-numeric operands"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + new Thread))")),
            List("Types Int and Thread cannot be added.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + StaticFixture.sampleJson))")),
            List("Types Int and sqala.metadata.Json cannot be added.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.birth + 1))")),
            List("Types java.time.LocalDate and Int cannot be added.")
        )

    test("subtraction rejects non-numeric operands but allows date pairs"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].filter(w => (w.birth - w.birth) === StaticFixture.interval))"), "")
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id - w.name))")),
            List("Types Int and String cannot be subtracted.")
        )

    test("multiplication, division and modulo require numeric operands"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id / w.name))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id % w.name))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id / w.flag))").contains("Type Boolean cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id % w.birth))").contains("Type java.time.LocalDate cannot be converted to SQL numeric"))
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id * w.name))")),
            List("Type String cannot be converted to SQL numeric.")
        )

    test("unary minus requires a numeric operand"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => -w.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => -w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => -1))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => -w.name))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => -w.flag))").contains("Type Boolean cannot be converted to SQL numeric"))

    test("a quantified subquery is not an arithmetic operand"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + any(from[Wide].map(x => x.id))))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id * all(from[Wide].map(x => x.id))))").nonEmpty)

    test("a multi-row subquery is not an arithmetic operand"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + from[Wide].map(x => x.id).asExpr))").contains("More than one row returned by a subquery used as an expression"))
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id + from[Wide].map(x => x.id).take(1).asExpr))"), "")