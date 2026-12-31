package sqala.test

import sqala.ast.expr.SqlTimeUnit
import sqala.dialect.PostgresqlDialect
import sqala.metadata.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.Query

import java.time.{LocalDate, LocalDateTime, LocalTime, OffsetDateTime, OffsetTime}

case class User(id: Int, name: String, age: Int)
case class Post(id: Int, userId: Int, title: String, viewCount: Int)
case class Wide(id: Int, name: String, flag: Boolean, birth: LocalDate, score: Option[Long])
case class Node(id: Int, parentId: Option[Int], name: String)
case class Account(@primaryKey @autoInc id: Int, name: String, balance: Long, memo: Option[String])
case class Link(@primaryKey src: Int, @primaryKey dst: Int, label: String)
case class Marker(@primaryKey code: Int)
case class Profile(@primaryKey id: Int, nickname: Option[String], score: Option[Long])

case class Nums(i: Int, l: Long, f: Float, d: Double, bd: BigDecimal, oi: Option[Int], od: Option[Double])
case class Texts(s: String, b: Boolean, os: Option[String], ob: Option[Boolean])
case class Times(
    dt: LocalDate,
    ts: OffsetDateTime,
    lts: LocalDateTime,
    tm: OffsetTime,
    ltm: LocalTime,
    iv: Interval,
    odt: Option[LocalDate],
    ots: Option[OffsetDateTime],
    olts: Option[LocalDateTime],
    otm: Option[OffsetTime],
    oltm: Option[LocalTime],
    oiv: Option[Interval]
)
case class Extras(
    js: Json,
    geo: Point,
    arr: Array[Int],
    arrd: Array[Double],
    ojs: Option[Json],
    ogeo: Option[Point],
    oarr: Option[Array[Int]]
)

case class Cross(dt: LocalDate, ts: OffsetDateTime, tm: OffsetTime, s: String, odt: Option[LocalDate], os: Option[String])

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

case class Person(id: Int, name: String, age: Int)
case class Doc(id: Int, body: String, meta: Json, ometa: Option[Json], obody: Option[String])
case class Num(i: Int, l: Long, d: Double, bd: BigDecimal, oi: Option[Int])
case class Arr(id: Int, tags: Array[String], nums: Array[Int], onums: Option[Array[Int]])
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
case class Friendship(personAId: Int, personBId: Int, since: Long)

enum Status:
    case Active, Inactive

object Status:
    given CustomField[Status, String] with
        def toValue(x: Status): String =
            x.toString

        def fromValue(x: String): Status =
            Status.valueOf(x)

case class Customs(st: Status, ost: Option[Status])

object StaticFixture:
    def lines(xs: String*): String =
        xs.mkString("\n")

    def sql(query: Query[?]): String =
        query.sql(PostgresqlDialect)

    def expect[T](value: T): T =
        value

    def result[T](query: Query[T]): Query[T] =
        query

    def messages(compilerOutput: String): List[String] =
        val lines = compilerOutput.linesIterator.toList
        val result = scala.collection.mutable.ListBuffer.empty[String]
        var index = 0
        while index < lines.length do
            val line = lines(index)
            if line.startsWith("error:") then
                val inline = line.stripPrefix("error:").trim
                val raw =
                    if inline.nonEmpty then
                        inline
                    else
                        lines.drop(index + 1).find(_.trim.nonEmpty).map(_.trim).getOrElse("")
                val withoutNear = raw
                    .replaceFirst(""" \(near `.*`\)\.$""", "")
                    .replaceFirst(""" \(near `.*`\)$""", "")
                val withPeriod =
                    if withoutNear.isEmpty || withoutNear.endsWith(".") then
                        withoutNear
                    else
                        withoutNear + "."
                val normalized =
                    if withPeriod.endsWith("..") then withPeriod.dropRight(1) else withPeriod
                val ignored =
                    normalized == "Empty tuples cannot be used as SQL expressions for `map`." ||
                        normalized == "Empty tuples cannot be used as SQL expressions for `filter`."
                if !ignored && normalized.nonEmpty && !result.contains(normalized) then
                    result += normalized
            index += 1
        result.toList

    val interval: Interval =
        Interval("1", SqlTimeUnit.Day)

    val sampleJson: Json =
        Json("{}")

    val point: Point =
        Point("POINT(1 1)", 4326)