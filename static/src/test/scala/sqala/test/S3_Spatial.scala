package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.metadata.*
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*

import scala.compiletime.testing.typeCheckErrors

class S3_Spatial extends munit.FunSuite:
    case class Geo(
        g: Geometry,
        p: Point,
        ls: LineString,
        pg: Polygon,
        mp: MultiPoint,
        mls: MultiLineString,
        mpg: MultiPolygon,
        gc: GeometryCollection,
        op: Option[Point]
    )
    case class Num(i: Int)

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

    test("spatial predicates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Geo].map(t => (
                a = stContains(t.p, t.pg),
                b = stWithin(t.p, t.pg),
                c = stIntersects(t.p, t.pg),
                d = stTouches(t.p, t.pg),
                e = stOverlaps(t.p, t.pg),
                f = stCrosses(t.p, t.pg),
                g = stDisjoint(t.p, t.pg)
            )))),
            lines(
                "SELECT",
                """    ST_Contains("t1"."p", "t1"."pg") AS "c1",""",
                """    ST_Within("t1"."p", "t1"."pg") AS "c2",""",
                """    ST_Intersects("t1"."p", "t1"."pg") AS "c3",""",
                """    ST_Touches("t1"."p", "t1"."pg") AS "c4",""",
                """    ST_Overlaps("t1"."p", "t1"."pg") AS "c5",""",
                """    ST_Crosses("t1"."p", "t1"."pg") AS "c6",""",
                """    ST_Disjoint("t1"."p", "t1"."pg") AS "c7"""",
                "FROM",
                """    "geo" AS "t1""""
            )
        )

    test("spatial set operations and distance print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Geo].map(t => (
                a = stIntersection(t.p, t.pg),
                b = stUnion(t.p, t.pg),
                c = stDifference(t.p, t.pg),
                d = stSymDifference(t.p, t.pg),
                e = stDistance(t.p, t.pg)
            )))),
            lines(
                "SELECT",
                """    ST_Intersection("t1"."p", "t1"."pg") AS "c1",""",
                """    ST_Union("t1"."p", "t1"."pg") AS "c2",""",
                """    ST_Difference("t1"."p", "t1"."pg") AS "c3",""",
                """    ST_SymDifference("t1"."p", "t1"."pg") AS "c4",""",
                """    ST_Distance("t1"."p", "t1"."pg") AS "c5"""",
                "FROM",
                """    "geo" AS "t1""""
            )
        )

    test("spatial functions compose with geometry columns and expressions"):
        assertEquals(
            sql(QueryCompiler.compile(from[Geo].map(t => stAsText(stIntersection(t.p, t.pg))))),
            lines(
                "SELECT",
                """    ST_AsText(ST_Intersection("t1"."p", "t1"."pg")) AS "c1"""",
                "FROM",
                """    "geo" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Geo].map(t => stAsText(max(t.p))))),
            lines(
                "SELECT",
                """    ST_AsText(MAX("t1"."p")) AS "c1"""",
                "FROM",
                """    "geo" AS "t1""""
            )
        )

    test("spatial result types are preserved"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
case class Geo(g: Geometry, p: Point, ls: LineString, pg: Polygon, mp: MultiPoint, mls: MultiLineString, mpg: MultiPolygon, gc: GeometryCollection, op: Option[Point])
def a = from[Geo].map(t => stAsText(t.p): Option[String])
def b = from[Geo].map(t => stAsGeoJson(t.p): Option[String])
def c = from[Geo].map(t => stGeometryType(t.p): Option[String])
def d = from[Geo].map(t => stX(t.p): Option[BigDecimal])
def e = from[Geo].map(t => stY(t.p): Option[BigDecimal])
def f = from[Geo].map(t => stArea(t.pg): Option[BigDecimal])
def g = from[Geo].map(t => stLength(t.ls): Option[BigDecimal])
def h = from[Geo].map(t => stContains(t.p, t.pg): Option[Boolean])
def i = from[Geo].map(t => stDistance(t.p, t.pg): Option[BigDecimal])
def j = from[Geo].map(t => stGeomFromText("POINT(1 1)", 4326): Option[Geometry])
def k = from[Geo].map(t => stUnion(t.p, t.pg): Option[Geometry])
def l = from[Geo].map(t => stAsText(t.op))
def m = from[Geo].map(t => stContains(t.p, t.op))
def n = from[Geo].map(t => stAsText(from[Geo].map(x => max(x.p)).asExpr))
"""
        )
        assertEquals(errors.map(_.message), Nil)

    test("spatial predicates compose with boolean operators, grouping and windows"):
        val errors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.metadata.*
case class Geo(p: Point, pg: Polygon)
def filtered = from[Geo].filter(t => stContains(t.p, t.pg) && stDisjoint(t.p, t.pg)).map(t => t.p)
def grouped = from[Geo].groupBy(t => t.p).having(t => stContains(t.p, max(t.pg))).map(t => count())
"""
        )
        assertEquals(errors.map(_.message), Nil)

    test("spatial functions reject invalid argument types"):
        val errors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.metadata.*
case class Geo(p: Point, pg: Polygon)
case class Num(i: Int)
def a = from[Num].map(n => stAsText(n.i))
def b = from[Num].map(n => stContains(n.i, n.i))
def c = from[Geo].map(t => stGeomFromText(t.p, 4326))
def d = from[Geo].map(t => stGeomFromText("POINT(1 1)", "x"))
"""
        )
        assert(errors.exists(_.message.contains("cannot be converted to SQL geometry")), errors)
        assert(errors.exists(_.message.contains("cannot be converted to SQL string")), errors)
        assert(errors.exists(_.message.contains("cannot be converted to SQL numeric")), errors)