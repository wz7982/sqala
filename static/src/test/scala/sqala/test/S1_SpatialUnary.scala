package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.*

/**
 * Unary spatial functions: `ST_GeomFromText`, `ST_AsText`, `ST_AsGeoJson`,
 * `ST_GeometryType`, `ST_X`, `ST_Y`, `ST_Area` and `ST_Length`. Covers the
 * generated sql, the inferred result type, the operand forms, and the
 * argument rules.
 */
class S1_SpatialUnary extends munit.FunSuite:
    test("unary spatial functions print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Geo].map(t => (
                a = stAsText(t.p),
                b = stAsGeoJson(t.p),
                c = stGeometryType(t.p),
                d = stX(t.p),
                e = stY(t.p),
                f = stArea(t.pg),
                g = stLength(t.ls)
            )))),
            lines(
                "SELECT",
                """    ST_AsText("t1"."p") AS "c1",""",
                """    ST_AsGeoJson("t1"."p") AS "c2",""",
                """    ST_GeometryType("t1"."p") AS "c3",""",
                """    ST_X("t1"."p") AS "c4",""",
                """    ST_Y("t1"."p") AS "c5",""",
                """    ST_Area("t1"."pg") AS "c6",""",
                """    ST_Length("t1"."ls") AS "c7"""",
                "FROM",
                """    "geo" AS "t1""""
            )
        )

    test("stGeomFromText prints the wkt and srid"):
        assertEquals(
            sql(QueryCompiler.compile(from[Geo].map(_ => stGeomFromText("POINT(1 1)", 4326)))),
            lines(
                "SELECT",
                """    ST_GeomFromText('POINT(1 1)', 4326) AS "c1"""",
                "FROM",
                """    "geo" AS "t1""""
            )
        )

    test("text accessors yield an optional string"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => (stAsText(t.p): Option[String])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => (stAsGeoJson(t.p): Option[String])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => (stGeometryType(t.p): Option[String])))"), "")

    test("measure accessors yield an optional decimal"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => (stX(t.p): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => (stY(t.p): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => (stArea(t.pg): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => (stLength(t.ls): Option[BigDecimal])))"), "")

    test("stGeomFromText yields an optional geometry"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Geo].map(t => (stGeomFromText("POINT(1 1)", 4326): Option[sqala.metadata.Geometry])))"""), "")

    test("unary spatial functions accept every geometry subtype"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.g)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.ls)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.pg)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.mp)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.mls)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.mpg)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.gc)))"), "")

    test("unary spatial functions accept optional columns and subqueries"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(t.op)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stX(t.op)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(from[Geo].map(x => max(x.p)).asExpr)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => stAsText(stGeomFromText(\"POINT(1 1)\", 4326))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].groupBy(t => stGeometryType(t.p)).map(t => count()))"), "")

    test("unary spatial functions reject a non-geometry operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Num].map(n => stAsText(n.i)))")),
            List("Type Int cannot be converted to SQL geometry.")
        )
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Num].map(n => stAsText("x")))""")),
            List("Type String cannot be converted to SQL geometry.")
        )

    test("stGeomFromText requires a string wkt and a numeric srid"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Geo].map(t => stGeomFromText(t.p, 4326)))")),
            List("Type sqala.metadata.Point cannot be converted to SQL string.")
        )
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Geo].map(t => stGeomFromText("POINT(1 1)", "x")))""")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Geo].map(t => stGeomFromText("POINT(1 1)", t.op)))""")),
            List("Type Option[sqala.metadata.Point] cannot be converted to SQL numeric.")
        )