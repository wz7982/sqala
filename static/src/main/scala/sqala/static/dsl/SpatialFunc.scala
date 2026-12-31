package sqala.static.dsl

import sqala.metadata.{Geometry, SqlGeometry, SqlNumber, SqlString}

import scala.annotation.compileTimeOnly

/**
 * Constructs a geometry from WKT text with an SRID. Maps to
 * `ST_GeomFromText(text, srid)`.
 *
 * {{{
 * from[Place].map(p => stGeomFromText(p.wkt, 4326))
 * }}}
 */
@scalarFunction("ST_GeomFromText")
@compileTimeOnly("Method `stGeomFromText` can only be used at compile time.")
def stGeomFromText[A: SqlString, S: SqlNumber](x: A, srid: S): Option[Geometry] =
    throw new CompileTimeOnlyError("stGeomFromText")

/**
 * Converts a geometry to WKT text. Maps to `ST_AsText(expr)`.
 *
 * {{{
 * from[Place].map(p => stAsText(p.location))
 * }}}
 */
@scalarFunction("ST_AsText")
@compileTimeOnly("Method `stAsText` can only be used at compile time.")
def stAsText[A: SqlGeometry](x: A): Option[String] =
    throw new CompileTimeOnlyError("stAsText")

/**
 * Converts a geometry to GeoJSON text. Maps to `ST_AsGeoJson(expr)`.
 *
 * {{{
 * from[Place].map(p => stAsGeoJson(p.location))
 * }}}
 */
@scalarFunction("ST_AsGeoJson")
@compileTimeOnly("Method `stAsGeoJson` can only be used at compile time.")
def stAsGeoJson[A: SqlGeometry](x: A): Option[String] =
    throw new CompileTimeOnlyError("stAsGeoJson")

/**
 * Returns the geometry type name. Maps to `ST_GeometryType(expr)`.
 *
 * {{{
 * from[Place].map(p => stGeometryType(p.location))
 * }}}
 */
@scalarFunction("ST_GeometryType")
@compileTimeOnly("Method `stGeometryType` can only be used at compile time.")
def stGeometryType[A: SqlGeometry](x: A): Option[String] =
    throw new CompileTimeOnlyError("stGeometryType")

/**
 * Returns the X coordinate of a point. Maps to `ST_X(expr)`.
 *
 * {{{
 * from[Place].map(p => stX(p.location))
 * }}}
 */
@scalarFunction("ST_X")
@compileTimeOnly("Method `stX` can only be used at compile time.")
def stX[A: SqlGeometry](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("stX")

/**
 * Returns the Y coordinate of a point. Maps to `ST_Y(expr)`.
 *
 * {{{
 * from[Place].map(p => stY(p.location))
 * }}}
 */
@scalarFunction("ST_Y")
@compileTimeOnly("Method `stY` can only be used at compile time.")
def stY[A: SqlGeometry](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("stY")

/**
 * Computes the area of a geometry. Maps to `ST_Area(expr)`.
 *
 * {{{
 * from[Place].map(p => stArea(p.area))
 * }}}
 */
@scalarFunction("ST_Area")
@compileTimeOnly("Method `stArea` can only be used at compile time.")
def stArea[A: SqlGeometry](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("stArea")

/**
 * Computes the length of a geometry. Maps to `ST_Length(expr)`.
 *
 * {{{
 * from[Place].map(p => stLength(p.route))
 * }}}
 */
@scalarFunction("ST_Length")
@compileTimeOnly("Method `stLength` can only be used at compile time.")
def stLength[A: SqlGeometry](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("stLength")

/**
 * Tests whether one geometry contains another. Maps to
 * `ST_Contains(x, y)`.
 *
 * {{{
 * from[Place].filter(p => stContains(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Contains")
@compileTimeOnly("Method `stContains` can only be used at compile time.")
def stContains[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("stContains")

/**
 * Tests whether one geometry is within another. Maps to
 * `ST_Within(x, y)`.
 *
 * {{{
 * from[Place].filter(p => stWithin(p.location, p.area))
 * }}}
 */
@scalarFunction("ST_Within")
@compileTimeOnly("Method `stWithin` can only be used at compile time.")
def stWithin[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("stWithin")

/**
 * Tests whether two geometries intersect. Maps to
 * `ST_Intersects(x, y)`.
 *
 * {{{
 * from[Place].filter(p => stIntersects(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Intersects")
@compileTimeOnly("Method `stIntersects` can only be used at compile time.")
def stIntersects[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("stIntersects")

/**
 * Tests whether two geometries touch. Maps to `ST_Touches(x, y)`.
 *
 * {{{
 * from[Place].filter(p => stTouches(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Touches")
@compileTimeOnly("Method `stTouches` can only be used at compile time.")
def stTouches[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("stTouches")

/**
 * Tests whether two geometries overlap. Maps to `ST_Overlaps(x, y)`.
 *
 * {{{
 * from[Place].filter(p => stOverlaps(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Overlaps")
@compileTimeOnly("Method `stOverlaps` can only be used at compile time.")
def stOverlaps[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("stOverlaps")

/**
 * Tests whether two geometries cross. Maps to `ST_Crosses(x, y)`.
 *
 * {{{
 * from[Place].filter(p => stCrosses(p.area, p.route))
 * }}}
 */
@scalarFunction("ST_Crosses")
@compileTimeOnly("Method `stCrosses` can only be used at compile time.")
def stCrosses[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("stCrosses")

/**
 * Tests whether two geometries are disjoint. Maps to
 * `ST_Disjoint(x, y)`.
 *
 * {{{
 * from[Place].filter(p => stDisjoint(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Disjoint")
@compileTimeOnly("Method `stDisjoint` can only be used at compile time.")
def stDisjoint[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("stDisjoint")

/**
 * Computes the intersection of two geometries. Maps to
 * `ST_Intersection(x, y)`.
 *
 * {{{
 * from[Place].map(p => stIntersection(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Intersection")
@compileTimeOnly("Method `stIntersection` can only be used at compile time.")
def stIntersection[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Geometry] =
    throw new CompileTimeOnlyError("stIntersection")

/**
 * Computes the union of two geometries. Maps to `ST_Union(x, y)`.
 *
 * {{{
 * from[Place].map(p => stUnion(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Union")
@compileTimeOnly("Method `stUnion` can only be used at compile time.")
def stUnion[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Geometry] =
    throw new CompileTimeOnlyError("stUnion")

/**
 * Computes the difference of two geometries. Maps to
 * `ST_Difference(x, y)`.
 *
 * {{{
 * from[Place].map(p => stDifference(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Difference")
@compileTimeOnly("Method `stDifference` can only be used at compile time.")
def stDifference[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Geometry] =
    throw new CompileTimeOnlyError("stDifference")

/**
 * Computes the symmetric difference of two geometries. Maps to
 * `ST_SymDifference(x, y)`.
 *
 * {{{
 * from[Place].map(p => stSymDifference(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_SymDifference")
@compileTimeOnly("Method `stSymDifference` can only be used at compile time.")
def stSymDifference[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[Geometry] =
    throw new CompileTimeOnlyError("stSymDifference")

/**
 * Computes the distance between two geometries. Maps to
 * `ST_Distance(x, y)`.
 *
 * {{{
 * from[Place].map(p => stDistance(p.area, p.location))
 * }}}
 */
@scalarFunction("ST_Distance")
@compileTimeOnly("Method `stDistance` can only be used at compile time.")
def stDistance[A: SqlGeometry, B: SqlGeometry](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("stDistance")