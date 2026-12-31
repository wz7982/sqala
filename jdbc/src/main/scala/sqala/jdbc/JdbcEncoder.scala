package sqala.jdbc

import sqala.ast.expr.{SqlTimeZoneMode, SqlType}
import sqala.metadata.Json

import java.sql.{PreparedStatement, Types}
import java.time.*
import scala.annotation.{implicitAmbiguous, implicitNotFound}

/**
 * Type class for encoding a Scala value as a JDBC parameter.
 *
 * An encoder is selected at compile time from the static type of the
 * value, so binding does not need to inspect the value at runtime.
 */
@implicitAmbiguous("This value cannot be converted to a JDBC parameter.")
@implicitNotFound("This value cannot be converted to a JDBC parameter.")
trait JdbcEncoder[T]:
    /**
     * The JDBC SQL type used when encoding `None` as a typed null.
     */
    def jdbcType: Int =
        Types.NULL

    /**
     * Encodes `value` into the `index`‑th parameter of `stmt`.
     */
    def encode(stmt: PreparedStatement, index: Int, value: T): Unit

object JdbcEncoder:
    /**
     * Maps an AST SQL type to the corresponding JDBC SQL type.
     */
    def jdbcType(sqlType: SqlType): Int =
        sqlType match
            case SqlType.Varchar(_) =>
                Types.VARCHAR
            case SqlType.Int =>
                Types.INTEGER
            case SqlType.Long =>
                Types.BIGINT
            case SqlType.Float =>
                Types.REAL
            case SqlType.Double =>
                Types.DOUBLE
            case SqlType.Decimal(_) =>
                Types.DECIMAL
            case SqlType.Date =>
                Types.DATE
            case SqlType.Timestamp(Some(SqlTimeZoneMode.With)) =>
                Types.TIMESTAMP_WITH_TIMEZONE
            case SqlType.Timestamp(_) =>
                Types.TIMESTAMP
            case SqlType.Time(Some(SqlTimeZoneMode.With)) =>
                Types.TIME_WITH_TIMEZONE
            case SqlType.Time(_) =>
                Types.TIME
            case SqlType.Json =>
                Types.OTHER
            case SqlType.Boolean =>
                Types.BOOLEAN
            case SqlType.Interval =>
                Types.OTHER
            case SqlType.Geometry | SqlType.Point | SqlType.LineString | SqlType.Polygon |
                SqlType.MultiPoint | SqlType.MultiLineString | SqlType.MultiPolygon |
                SqlType.GeometryCollection =>
                    Types.OTHER
            case SqlType.Array(_) =>
                Types.ARRAY
            case SqlType.UnsafeCustom(_) =>
                Types.OTHER

    /**
     * Creates a typed null parameter with the given SQL type.
     */
    def typedNullArg(sqlType: SqlType): JdbcArg[Option[Nothing]] =
        new JdbcArg[Option[Nothing]](
            None,
            new JdbcEncoder[Option[Nothing]]:
                def encode(stmt: PreparedStatement, index: Int, value: Option[Nothing]): Unit =
                    stmt.setNull(index, JdbcEncoder.jdbcType(sqlType))
        )

    given sqlType: JdbcEncoder[SqlType] with
        def encode(stmt: PreparedStatement, index: Int, value: SqlType): Unit =
            stmt.setNull(index, JdbcEncoder.jdbcType(value))

    given int: JdbcEncoder[Int] with
        override def jdbcType: Int =
            Types.INTEGER

        inline def encode(stmt: PreparedStatement, index: Int, value: Int): Unit =
            stmt.setInt(index, value)

    given long: JdbcEncoder[Long] with
        override def jdbcType: Int =
            Types.BIGINT

        inline def encode(stmt: PreparedStatement, index: Int, value: Long): Unit =
            stmt.setLong(index, value)

    given float: JdbcEncoder[Float] with
        override def jdbcType: Int =
            Types.REAL

        inline def encode(stmt: PreparedStatement, index: Int, value: Float): Unit =
            stmt.setFloat(index, value)

    given double: JdbcEncoder[Double] with
        override def jdbcType: Int =
            Types.DOUBLE

        inline def encode(stmt: PreparedStatement, index: Int, value: Double): Unit =
            stmt.setDouble(index, value)

    given bigDecimal: JdbcEncoder[BigDecimal] with
        override def jdbcType: Int =
            Types.DECIMAL

        inline def encode(stmt: PreparedStatement, index: Int, value: BigDecimal): Unit =
            stmt.setBigDecimal(index, value.bigDecimal)

    given boolean: JdbcEncoder[Boolean] with
        override def jdbcType: Int =
            Types.BOOLEAN

        inline def encode(stmt: PreparedStatement, index: Int, value: Boolean): Unit =
            stmt.setBoolean(index, value)

    given string: JdbcEncoder[String] with
        override def jdbcType: Int =
            Types.VARCHAR

        inline def encode(stmt: PreparedStatement, index: Int, value: String): Unit =
            stmt.setString(index, value)

    given localDate: JdbcEncoder[LocalDate] with
        override def jdbcType: Int =
            Types.DATE

        inline def encode(stmt: PreparedStatement, index: Int, value: LocalDate): Unit =
            stmt.setObject(index, value)

    given localDateTime: JdbcEncoder[LocalDateTime] with
        override def jdbcType: Int =
            Types.TIMESTAMP

        inline def encode(stmt: PreparedStatement, index: Int, value: LocalDateTime): Unit =
            stmt.setObject(index, value)

    given localTime: JdbcEncoder[LocalTime] with
        override def jdbcType: Int =
            Types.TIME

        inline def encode(stmt: PreparedStatement, index: Int, value: LocalTime): Unit =
            stmt.setObject(index, value)

    given offsetDateTime: JdbcEncoder[OffsetDateTime] with
        override def jdbcType: Int =
            Types.TIMESTAMP_WITH_TIMEZONE

        inline def encode(stmt: PreparedStatement, index: Int, value: OffsetDateTime): Unit =
            stmt.setObject(index, value)

    given offsetTime: JdbcEncoder[OffsetTime] with
        override def jdbcType: Int =
            Types.TIME_WITH_TIMEZONE

        inline def encode(stmt: PreparedStatement, index: Int, value: OffsetTime): Unit =
            stmt.setObject(index, value)

    given option[T](using e: JdbcEncoder[T]): JdbcEncoder[Option[T]] with
        override def jdbcType: Int =
            e.jdbcType

        inline def encode(stmt: PreparedStatement, index: Int, value: Option[T]): Unit =
            value match
                case Some(v) =>
                    e.encode(stmt, index, v)
                case None =>
                    stmt.setNull(index, e.jdbcType)

    given json: JdbcEncoder[Json] with
        override def jdbcType: Int =
            Types.OTHER

        inline def encode(stmt: PreparedStatement, index: Int, value: Json): Unit =
            stmt.setString(index, value.value)

    given array[T](using e: JdbcArrayItemEncoder[T]): JdbcEncoder[Array[T]] with
        override def jdbcType: Int =
            Types.ARRAY

        inline def encode(stmt: PreparedStatement, index: Int, value: Array[T]): Unit =
            val elements = value.map(item => e.toJdbcValue(item).asInstanceOf[AnyRef])
            val array = stmt.getConnection.createArrayOf(e.typeName, elements)
            stmt.setArray(index, array)

/**
 * Encodes the elements of a SQL array parameter.
 *
 * The type name is passed to `Connection.createArrayOf`, so it should be the
 * database's name for the element type. Support for JDBC arrays depends on
 * the driver; databases without a native array type cannot bind `Array[T]`.
 */
@implicitAmbiguous("This value cannot be converted to a JDBC array element.")
@implicitNotFound("This value cannot be converted to a JDBC array element.")
trait JdbcArrayItemEncoder[T]:
    /**
     * The database type name of one array element.
     */
    def typeName: String

    /**
     * Converts an element to the value expected by `createArrayOf`.
     */
    def toJdbcValue(value: T): Any

object JdbcArrayItemEncoder:
    given int: JdbcArrayItemEncoder[Int] with
        def typeName: String =
            "INTEGER"

        def toJdbcValue(value: Int): Any =
            value

    given long: JdbcArrayItemEncoder[Long] with
        def typeName: String =
            "BIGINT"

        def toJdbcValue(value: Long): Any =
            value

    given float: JdbcArrayItemEncoder[Float] with
        def typeName: String =
            "REAL"

        def toJdbcValue(value: Float): Any =
            value

    given double: JdbcArrayItemEncoder[Double] with
        def typeName: String =
            "DOUBLE PRECISION"

        def toJdbcValue(value: Double): Any =
            value

    given bigDecimal: JdbcArrayItemEncoder[BigDecimal] with
        def typeName: String =
            "DECIMAL"

        def toJdbcValue(value: BigDecimal): Any =
            value.bigDecimal

    given boolean: JdbcArrayItemEncoder[Boolean] with
        def typeName: String =
            "BOOLEAN"

        def toJdbcValue(value: Boolean): Any =
            value

    given string: JdbcArrayItemEncoder[String] with
        def typeName: String =
            "VARCHAR"

        def toJdbcValue(value: String): Any =
            value

    given localDate: JdbcArrayItemEncoder[LocalDate] with
        def typeName: String =
            "DATE"

        def toJdbcValue(value: LocalDate): Any =
            value

    given localDateTime: JdbcArrayItemEncoder[LocalDateTime] with
        def typeName: String =
            "TIMESTAMP"

        def toJdbcValue(value: LocalDateTime): Any =
            value

    given localTime: JdbcArrayItemEncoder[LocalTime] with
        def typeName: String =
            "TIME"

        def toJdbcValue(value: LocalTime): Any =
            value

    given offsetDateTime: JdbcArrayItemEncoder[OffsetDateTime] with
        def typeName: String =
            "TIMESTAMP WITH TIME ZONE"

        def toJdbcValue(value: OffsetDateTime): Any =
            value

    given offsetTime: JdbcArrayItemEncoder[OffsetTime] with
        def typeName: String =
            "TIME WITH TIME ZONE"

        def toJdbcValue(value: OffsetTime): Any =
            value

    given json: JdbcArrayItemEncoder[Json] with
        def typeName: String =
            "JSON"

        def toJdbcValue(value: Json): Any =
            value.toString

    given option[T](using e: JdbcArrayItemEncoder[T]): JdbcArrayItemEncoder[Option[T]] with
        def typeName: String =
            e.typeName

        def toJdbcValue(value: Option[T]): Any =
            value match
                case Some(v) =>
                    e.toJdbcValue(v)
                case None =>
                    null