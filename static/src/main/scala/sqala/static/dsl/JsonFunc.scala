package sqala.static.dsl

import sqala.ast.expr.{
    SqlJsonNullConstructor,
    SqlJsonQueryQuotesBehavior,
    SqlJsonQueryWrapperBehavior,
    SqlType
}
import sqala.metadata.{AsSqlExpr, Json, SqlJson, SqlString}

import scala.annotation.{compileTimeOnly, implicitAmbiguous, implicitNotFound}
import scala.util.NotGiven

/**
 * Serializes a JSON expression as a string expression. Maps to
 * `JSON_SERIALIZE(expr)`.
 *
 * {{{
 * from[Log].map(l => jsonSerialize(l.data))
 * }}}
 */
@compileTimeOnly("Method `jsonSerialize` can only be used at compile time.")
def jsonSerialize[A: SqlJson](x: A): Option[String] =
    throw new CompileTimeOnlyError("jsonSerialize")

/**
 * Parses a string expression as a JSON expression. Maps to `JSON(expr)`.
 *
 * {{{
 * from[Log].map(l => json(l.text))
 * }}}
 */
@compileTimeOnly("Method `json` can only be used at compile time.")
def json[A: SqlString](x: A): Option[Json] =
    throw new CompileTimeOnlyError("json")

/**
 * Intermediate builder for `jsonValue` with an explicit `RETURNING`
 * type, constructed by `jsonValue[T]`.
 */
final class JsonValuePart[T] private[sqala] (private[sqala] val sqlType: SqlType):
    /**
     * Extracts a scalar JSON value at a path, returning it as `T`.
     * Maps to `JSON_VALUE(expr, path RETURNING type)`.
     *
     * {{{
     * from[Doc].map(d => jsonValue[Int](d.meta, "$.age"))
     * }}}
     */
    @compileTimeOnly("Method `jsonValue` can only be used at compile time.")
    def apply[A, PK, E, ER](
        x: A,
        path: String,
        passing: PK = EmptyTuple,
        onEmpty: E = unsetOnEmpty,
        onError: ER = unsetOnError
    )(using
        jsonType: SqlJson[A],
        exprType: AsSqlExpr[T],
        passingType: AsJsonPassing[PK],
        toOption: ToOption[T]
    ): toOption.R =
        throw new CompileTimeOnlyError("jsonValue")

/**
 * Extracts a scalar JSON value at a path, returning it as `T` via a
 * `RETURNING` clause.
 *
 * {{{
 * from[Log].map(l => jsonValue[Int](l.data, "$.age"))
 * }}}
 */
def jsonValue[T](using a: AsSqlExpr[T]): JsonValuePart[T] =
    JsonValuePart[T](a.sqlType)

/**
 * Extracts a scalar JSON value at a path. Maps to `JSON_VALUE(expr, path)`.
 *
 * {{{
 * from[Log].map(l => jsonValue(l.data, "$.name"))
 * }}}
 */
@compileTimeOnly("Method `jsonValue` can only be used at compile time.")
def jsonValue[A, PK, E, ER](
    x: A,
    path: String,
    passing: PK = EmptyTuple,
    onEmpty: E = unsetOnEmpty,
    onError: ER = unsetOnError
)(using SqlJson[A], AsJsonPassing[PK]): Option[String] =
    throw new CompileTimeOnlyError("jsonValue")

/**
 * Extracts a JSON object or array at a path. Maps to `JSON_QUERY(expr, path)`.
 *
 * {{{
 * from[Log].map(l => jsonQuery(l.data, "$.items"))
 * }}}
 */
@compileTimeOnly("Method `jsonQuery` can only be used at compile time.")
def jsonQuery[A, PK, E, ER](
    x: A,
    path: String,
    passing: PK = EmptyTuple,
    wrapper: Option[SqlJsonQueryWrapperBehavior] = None,
    quotes: Option[SqlJsonQueryQuotesBehavior] = None,
    onEmpty: E = unsetOnEmpty,
    onError: ER = unsetOnError
)(using SqlJson[A], AsJsonPassing[PK]): Option[Json] =
    throw new CompileTimeOnlyError("jsonQuery")

/**
 * Tests whether a JSON path exists. Maps to `JSON_EXISTS(expr, path)`.
 *
 * {{{
 * from[Log].filter(l => jsonExists(l.data, "$.name"))
 * }}}
 */
@compileTimeOnly("Method `jsonExists` can only be used at compile time.")
def jsonExists[A, PK, ER](
    x: A,
    path: String,
    passing: PK = EmptyTuple,
    onError: ER = unsetOnError
)(using SqlJson[A], AsJsonPassing[PK]): Option[Boolean] =
    throw new CompileTimeOnlyError("jsonExists")

/**
 * Converts a value into row-level key/value pairs for `jsonObject`.
 */
@implicitAmbiguous("This value cannot be converted to a JSON object member.")
@implicitNotFound("This value cannot be converted to a JSON object member.")
trait AsJsonObject[T]

object AsJsonObject:
    given pair[K, V](using
        notTupleKey: NotGiven[K <:< Tuple],
        notTupleValue: NotGiven[V <:< Tuple],
        keyExpr: AsSqlExpr[K],
        valueExpr: AsSqlExpr[V]
    ): AsJsonObject[(K, V)] = new AsJsonObject[(K, V)] {}

    given tuple[HK, HV, T <: Tuple](using
        head: AsJsonObject[(HK, HV)],
        tail: AsJsonObject[T]
    ): AsJsonObject[(HK, HV) *: T] = new AsJsonObject[(HK, HV) *: T] {}

    given tuple1[HK, HV](using
        head: AsJsonObject[(HK, HV)]
    ): AsJsonObject[(HK, HV) *: EmptyTuple] = new AsJsonObject[(HK, HV) *: EmptyTuple] {}

/**
 * Converts expression and alias pairs into the `passing` argument list
 * of a JSON path expression.
 */
@implicitAmbiguous("This value cannot be converted to a JSON passing argument.")
@implicitNotFound("This value cannot be converted to a JSON passing argument.")
trait AsJsonPassing[T]

object AsJsonPassing:
    given pair[A](using
        notTuple: NotGiven[A <:< Tuple],
        valueExpr: AsSqlExpr[A]
    ): AsJsonPassing[(A, String)] = new AsJsonPassing[(A, String)] {}

    given tuple[HA, T <: Tuple](using
        head: AsJsonPassing[(HA, String)],
        tail: AsJsonPassing[T]
    ): AsJsonPassing[(HA, String) *: T] = new AsJsonPassing[(HA, String) *: T] {}

    given emptyTuple: AsJsonPassing[EmptyTuple] = new AsJsonPassing[EmptyTuple] {}

/**
 * Constrains the top-level argument of `jsonArray`: either a single
 * SQL expression or a non-empty tuple of expressions.
 */
@implicitAmbiguous("This value cannot be converted to a JSON array element.")
@implicitNotFound("This value cannot be converted to a JSON array element.")
trait AsJsonArrayItem[T]

object AsJsonArrayItem:
    given scalar[A](using
        notTuple: NotGiven[A <:< Tuple],
        valueExpr: AsSqlExpr[A]
    ): AsJsonArrayItem[A] = new AsJsonArrayItem[A] {}

    given nestedTuple[A <: Tuple](using
        tupleExprs: sqala.metadata.AsSqlExprs[A]
    ): AsJsonArrayItem[A] = new AsJsonArrayItem[A] {}

@implicitAmbiguous("This value cannot be converted to a JSON array.")
@implicitNotFound("This value cannot be converted to a JSON array.")
trait AsJsonArray[T]

object AsJsonArray:
    given scalar[A](using
        notTuple: NotGiven[A <:< Tuple],
        valueExpr: AsSqlExpr[A]
    ): AsJsonArray[A] = new AsJsonArray[A] {}

    given tuple[T <: Tuple](using
        notEmpty: NotGiven[T =:= EmptyTuple],
        elements: AsJsonArrayElementTuple[T]
    ): AsJsonArray[T] = new AsJsonArray[T] {}

trait AsJsonArrayElementTuple[T <: Tuple]

object AsJsonArrayElementTuple:
    given empty: AsJsonArrayElementTuple[EmptyTuple] = new AsJsonArrayElementTuple[EmptyTuple] {}

    given cons[H, T <: Tuple](using
        head: AsJsonArrayItem[H],
        tail: AsJsonArrayElementTuple[T]
    ): AsJsonArrayElementTuple[H *: T] = new AsJsonArrayElementTuple[H *: T] {}

/**
 * Constructs a JSON object from key and value pairs. Maps to
 * `JSON_OBJECT(key VALUE value, ...)`.
 *
 * {{{
 * from[Post].map(p => jsonObject((p.id, p.title)))
 * }}}
 */
@compileTimeOnly("Method `jsonObject` can only be used at compile time.")
def jsonObject[T: AsJsonObject](
    items: T,
    onNull: Option[SqlJsonNullConstructor] = None
): Option[Json] =
    throw new CompileTimeOnlyError("jsonObject")

/**
 * Constructs a JSON array from an expression or a tuple of expressions.
 * Maps to `JSON_ARRAY(expr, ...)`.
 *
 * {{{
 * from[Post].map(p => jsonArray((p.id, p.title)))
 * }}}
 */
@compileTimeOnly("Method `jsonArray` can only be used at compile time.")
def jsonArray[T: AsJsonArray](
    items: T,
    onNull: Option[SqlJsonNullConstructor] = None
): Option[Json] =
    throw new CompileTimeOnlyError("jsonArray")

/**
 * Aggregates key and value pairs into a JSON object. Maps to
 * `JSON_OBJECTAGG(key VALUE value)`.
 *
 * {{{
 * from[Post].groupBy(p => p.authorId).map(p => jsonObjectAgg(p.id -> p.title))
 * }}}
 */
@aggFunction("JSON_OBJECTAGG")
@compileTimeOnly("Method `jsonObjectAgg` can only be used at compile time.")
def jsonObjectAgg[K, V](
    pair: (K, V),
    onNull: Option[SqlJsonNullConstructor] = None
)(using AsJsonObject[(K, V)]): Option[Json] =
    throw new CompileTimeOnlyError("jsonObjectAgg")

/**
 * Aggregates values into a JSON array with an ordering specification.
 * Maps to `JSON_ARRAYAGG(expr ORDER BY ...)`.
 *
 * {{{
 * from[Post].groupBy(p => p.authorId).map(p => jsonArrayAgg(p.title, p.id.desc))
 * }}}
 */
@aggFunction("JSON_ARRAYAGG")
@compileTimeOnly("Method `jsonArrayAgg` can only be used at compile time.")
def jsonArrayAgg[A, S](
    x: A,
    sortBy: S,
    onNull: Option[SqlJsonNullConstructor] = None
)(using AsSqlExpr[A]): Option[Json] =
    throw new CompileTimeOnlyError("jsonArrayAgg")

extension [A](self: A)
    /**
     * `IS JSON` predicate.
     *
     * {{{
     * from[Doc].filter(d => d.body.isJson)
     * }}}
     */
    @compileTimeOnly("Method `isJson` can only be used at compile time.")
    def isJson(using
        stringType: SqlString[A],
        relation: Relation[A, String]
    ): relation.R =
        throw new CompileTimeOnlyError("isJson")

    /**
     * `IS JSON OBJECT` predicate.
     *
     * {{{
     * from[Doc].filter(d => d.body.isJsonObject)
     * }}}
     */
    @compileTimeOnly("Method `isJsonObject` can only be used at compile time.")
    def isJsonObject(using
        stringType: SqlString[A],
        relation: Relation[A, String]
    ): relation.R =
        throw new CompileTimeOnlyError("isJsonObject")

    /**
     * `IS JSON ARRAY` predicate.
     *
     * {{{
     * from[Doc].filter(d => d.body.isJsonArray)
     * }}}
     */
    @compileTimeOnly("Method `isJsonArray` can only be used at compile time.")
    def isJsonArray(using
        stringType: SqlString[A],
        relation: Relation[A, String]
    ): relation.R =
        throw new CompileTimeOnlyError("isJsonArray")

    /**
     * `IS JSON SCALAR` predicate.
     *
     * {{{
     * from[Doc].filter(d => d.body.isJsonScalar)
     * }}}
     */
    @compileTimeOnly("Method `isJsonScalar` can only be used at compile time.")
    def isJsonScalar(using
        stringType: SqlString[A],
        relation: Relation[A, String]
    ): relation.R =
        throw new CompileTimeOnlyError("isJsonScalar")