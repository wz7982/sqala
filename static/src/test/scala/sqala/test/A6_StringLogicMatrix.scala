package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, messages, sql}

/**
 * Logical and string operators across operand forms. Both operands must
 * satisfy the operator's type requirement, not only the left one.
 */
class A6_StringLogicMatrix extends munit.FunSuite:
    test("string operators print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = w.name ++ "x", b = w.name.like("%x%"), c = w.name.contains("x"), d = w.name.startsWith("x"), e = w.name.endsWith("x"))))),
            lines(
                "SELECT",
                """    "t1"."name" || 'x' AS "c1",""",
                """    "t1"."name" LIKE '%x%' AS "c2",""",
                """    "t1"."name" LIKE '%x%' AS "c3",""",
                """    "t1"."name" LIKE 'x%' AS "c4",""",
                """    "t1"."name" LIKE '%x' AS "c5"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("logical operators print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => w.flag && (w.id > 1) || !w.flag).map(w => w.name))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "wide" AS "t1"""",
                "WHERE",
                """    "t1"."flag" AND "t1"."id" > 1 OR NOT("t1"."flag")"""
            )
        )

    test("logical operators accept boolean operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag && true))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag || false))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag && w.flag))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag && (w.id > 1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id > 1) || (w.name === \"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag && exists(from[Wide].filter(x => x.id === w.id).map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => true && w.flag))"), "")

    test("logical operators reject a non-boolean right operand"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag && w.id))").contains("Type Int cannot be converted to SQL boolean"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag || w.name))").contains("Type String cannot be converted to SQL boolean"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag && w.birth))").contains("Type java.time.LocalDate cannot be converted to SQL boolean"))

    test("logical operators reject a non-boolean left operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id && w.flag))")),
            List("Type Int cannot be converted to SQL boolean.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name || w.flag))")),
            List("Type String cannot be converted to SQL boolean.")
        )

    test("negation requires a boolean operand"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => !w.flag))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => !(w.id > 1)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => !w.id))").contains("Type Int cannot be converted to SQL boolean"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => !w.name))").contains("Type String cannot be converted to SQL boolean"))

    test("like accepts string operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(\"%x%\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(upper(w.name))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(from[Wide].map(x => max(x.name)).asExpr)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(from[Wide].map(x => x.name).take(1).asExpr)))"), "")

    test("like rejects a non-string right operand"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(1)))").contains("Type Int cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(w.flag)))").contains("Type Boolean cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(from[Wide].map(x => x.id).take(1).asExpr)))").contains("Type Option[Int] cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.like(w.birth)))").contains("Type java.time.LocalDate cannot be converted to SQL string"))

    test("like rejects a non-string left operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id.like(\"%x%\")))")),
            List("Type Int cannot be converted to SQL string.")
        )

    test("substring predicates take a plain string pattern"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.contains(\"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.startsWith(\"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.endsWith(\"x\")))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.contains(1)))").nonEmpty)
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id.contains(\"x\")))")),
            List("Type Int cannot be converted to SQL string.")
        )

    test("substring predicates accept string expressions on the right"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = w.name.contains(w.name), b = w.name.startsWith(upper(w.name)), c = w.name.endsWith(w.name))))),
            lines(
                "SELECT",
                """    "t1"."name" LIKE '%' || "t1"."name" || '%' AS "c1",""",
                """    "t1"."name" LIKE UPPER("t1"."name") || '%' AS "c2",""",
                """    "t1"."name" LIKE '%' || "t1"."name" AS "c3"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.s.contains(t.os)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.os.startsWith(t.s)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.s.endsWith(t.os)))"), "")

    test("addition of strings and optional strings uses concatenation"):
        assertEquals(
            sql(QueryCompiler.compile(from[Texts].map(t => (a = t.s + "x", b = "x" + t.s, c = t.os + t.s, d = t.s + t.os, e = t.os + t.os)))),
            lines(
                "SELECT",
                """    "t1"."s" || 'x' AS "c1",""",
                """    'x' || "t1"."s" AS "c2",""",
                """    "t1"."os" || "t1"."s" AS "c3",""",
                """    "t1"."s" || "t1"."os" AS "c4",""",
                """    "t1"."os" || "t1"."os" AS "c5"""",
                "FROM",
                """    "texts" AS "t1""""
            )
        )
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.s + t.os))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => (t.os + t.s: Option[String])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => (t.os + t.os: Option[String])))"), "")

    test("concatenation accepts string operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name ++ \"x\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name ++ w.name))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name ++ upper(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name ++ from[Wide].map(x => max(x.name)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => \"x\" ++ w.name))"), "")

    test("concatenation rejects a non-string right operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name ++ 1))")),
            List("Type Int cannot be converted to SQL string.")
        )
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name ++ w.flag))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name ++ w.birth))").contains("Type java.time.LocalDate cannot be converted to SQL string"))

    test("concatenation rejects a non-string left operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id ++ \"x\"))")),
            List("Type Int cannot be converted to SQL string.")
        )