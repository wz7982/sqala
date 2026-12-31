package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.*

/**
 * Substring, padding and trimming functions, overlay, position,
 * regular expression matching, byte and character length, and the
 * string operators `toLowerCase`, `toUpperCase`, `trim` and `length`.
 */
class F1_StringFunc extends munit.FunSuite:
    test("padding and trimming print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (
                a = rpad(w.name, 5),
                b = rpad(w.name, 5, "x"),
                c = ltrim(w.name),
                d = ltrim(w.name, "x"),
                e = rtrim(w.name),
                f = rtrim(w.name, "x")
            )))),
            lines(
                "SELECT",
                """    RPAD("t1"."name", 5) AS "c1",""",
                """    RPAD("t1"."name", 5, 'x') AS "c2",""",
                """    LTRIM("t1"."name") AS "c3",""",
                """    LTRIM("t1"."name", 'x') AS "c4",""",
                """    RTRIM("t1"."name") AS "c5",""",
                """    RTRIM("t1"."name", 'x') AS "c6"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("regular expression and byte length print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = regexpLike(w.name, "x"), b = octetLength(w.name))))),
            lines(
                "SELECT",
                """    REGEXP_LIKE("t1"."name", 'x') AS "c1",""",
                """    OCTET_LENGTH("t1"."name") AS "c2"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("string operators print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = w.name.toLowerCase, b = w.name.toUpperCase, c = w.name.trim, d = w.name.length)))),
            lines(
                "SELECT",
                """    LOWER("t1"."name") AS "c1",""",
                """    UPPER("t1"."name") AS "c2",""",
                """    TRIM("t1"."name") AS "c3",""",
                """    CHAR_LENGTH("t1"."name") AS "c4"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("substring and case functions print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = substring(w.name, 1), b = substring(w.name, 1, 5), c = upper(w.name), d = lower(w.name))))),
            lines(
                "SELECT",
                """    SUBSTRING("t1"."name" FROM 1) AS "c1",""",
                """    SUBSTRING("t1"."name" FROM 1 FOR 5) AS "c2",""",
                """    UPPER("t1"."name") AS "c3",""",
                """    LOWER("t1"."name") AS "c4"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("lpad and btrim print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = lpad(w.name, 5), b = lpad(w.name, 5, "x"), c = btrim(w.name), d = btrim(w.name, "x"))))),
            lines(
                "SELECT",
                """    LPAD("t1"."name", 5) AS "c1",""",
                """    LPAD("t1"."name", 5, 'x') AS "c2",""",
                """    BTRIM("t1"."name") AS "c3",""",
                """    BTRIM("t1"."name", 'x') AS "c4"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("overlay, position and charLength print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = overlay(w.name, "x", 1), b = overlay(w.name, "x", 1, 3), c = position("x", w.name), d = charLength(w.name))))),
            lines(
                "SELECT",
                """    OVERLAY("t1"."name" PLACING 'x' FROM 1) AS "c1",""",
                """    OVERLAY("t1"."name" PLACING 'x' FROM 1 FOR 3) AS "c2",""",
                """    POSITION('x' IN "t1"."name") AS "c3",""",
                """    CHAR_LENGTH("t1"."name") AS "c4"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("padding and trimming yield an optional string"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => (rpad(w.name, 5): Option[String])))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => (rpad(w.name, 5, "x"): Option[String])))"""), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (ltrim(w.name): Option[String])))"), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => (ltrim(w.name, "x"): Option[String])))"""), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (rtrim(w.name): Option[String])))"), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => (rtrim(w.name, "x"): Option[String])))"""), "")

    test("regular expression matching yields an optional boolean"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => (regexpLike(w.name, "x"): Option[Boolean])))"""), "")

    test("byte length yields an optional int"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (octetLength(w.name): Option[Int])))"), "")

    test("case conversion and trim preserve the operand type"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.name.toLowerCase: String)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.name.toUpperCase: String)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.name.trim: String)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => (t.os.toLowerCase: Option[String])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => (t.os.trim: Option[String])))"), "")

    test("length yields an optional int like charLength"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.length))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => (t.os.length: Option[Int])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (charLength(w.name): Option[Int])))"), "")

    test("string functions accept string operand forms"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => ltrim("x")))"""), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => ltrim(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => ltrim(t.os)))"), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => ltrim(w.name ++ "x")))"""), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => ltrim(from[Wide].map(x => max(x.name)).asExpr)))"), "")

    test("string functions reject a non-string operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => ltrim(w.id)))")),
            List("Type Int cannot be converted to SQL string.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => rtrim(w.flag)))")),
            List("Type Boolean cannot be converted to SQL string.")
        )
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Wide].map(w => regexpLike(w.id, "x")))""")),
            List("Type Int cannot be converted to SQL string.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => octetLength(w.id)))")),
            List("Type Int cannot be converted to SQL string.")
        )

    test("string operators reject a non-string operand"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id.toLowerCase))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag.trim))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id.length))").nonEmpty)

    test("padding rejects a non-numeric length and a non-string pad"):
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Wide].map(w => rpad(w.name, "x")))""")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => rpad(w.name, 5, 1)))")),
            List("Type Int cannot be converted to SQL string.")
        )

    test("trimming rejects a non-string character set"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => ltrim(w.name, 1)))")),
            List("Type Int cannot be converted to SQL string.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => rtrim(w.name, w.id)))")),
            List("Type Int cannot be converted to SQL string.")
        )