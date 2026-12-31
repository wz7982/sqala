package sqala.static.dsl

import sqala.ast.expr.*
import sqala.metadata.AsSqlExpr

import scala.annotation.compileTimeOnly

/**
 * The `ON EMPTY` behavior shared by JSON functions and JSON table path
 * columns.
 */
sealed trait JsonOnEmpty

object JsonOnEmpty:
    case object Unset extends JsonOnEmpty
    case object Error extends JsonOnEmpty
    case object Null extends JsonOnEmpty
    case object EmptyObject extends JsonOnEmpty
    case object EmptyArray extends JsonOnEmpty
    final case class Default[V](value: V) extends JsonOnEmpty

/**
 * The `ON ERROR` behavior shared by JSON functions, JSON table columns
 * and JSON tables.
 */
sealed trait JsonOnError

object JsonOnError:
    case object Unset extends JsonOnError
    case object Error extends JsonOnError
    case object Null extends JsonOnError
    case object EmptyObject extends JsonOnError
    case object EmptyArray extends JsonOnError
    case object Empty extends JsonOnError
    case object True extends JsonOnError
    case object False extends JsonOnError
    case object Unknown extends JsonOnError
    final case class Default[V](value: V) extends JsonOnError

/**
 * Omit the `ON EMPTY` clause.
 *
 * {{{
 * from[Doc].map(d => jsonValue(d.meta, "$.a", onEmpty = unsetOnEmpty))
 * }}}
 */
def unsetOnEmpty: JsonOnEmpty.Unset.type =
    JsonOnEmpty.Unset

/**
 * `ERROR ON EMPTY`.
 *
 * {{{
 * jsonValue(d.meta, "$.a", onEmpty = errorOnEmpty)
 * }}}
 */
def errorOnEmpty: JsonOnEmpty.Error.type =
    JsonOnEmpty.Error

/**
 * `NULL ON EMPTY`.
 *
 * {{{
 * jsonValue(d.meta, "$.a", onEmpty = nullOnEmpty)
 * }}}
 */
def nullOnEmpty: JsonOnEmpty.Null.type =
    JsonOnEmpty.Null

/**
 * `EMPTY OBJECT ON EMPTY`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", onEmpty = emptyObjectOnEmpty)
 * }}}
 */
def emptyObjectOnEmpty: JsonOnEmpty.EmptyObject.type =
    JsonOnEmpty.EmptyObject

/**
 * `EMPTY ARRAY ON EMPTY`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", onEmpty = emptyArrayOnEmpty)
 * }}}
 */
def emptyArrayOnEmpty: JsonOnEmpty.EmptyArray.type =
    JsonOnEmpty.EmptyArray

/**
 * `DEFAULT expr ON EMPTY`.
 *
 * {{{
 * jsonValue(d.meta, "$.a", onEmpty = defaultOnEmpty(0))
 * }}}
 */
@compileTimeOnly("Method `defaultOnEmpty` can only be used at compile time.")
def defaultOnEmpty[T](x: T)(using AsSqlExpr[T]): JsonOnEmpty.Default[T] =
    throw new CompileTimeOnlyError("defaultOnEmpty")

/**
 * Omit the `ON ERROR` clause.
 *
 * {{{
 * jsonValue(d.meta, "$.a", onError = unsetOnError)
 * }}}
 */
def unsetOnError: JsonOnError.Unset.type =
    JsonOnError.Unset

/**
 * `ERROR ON ERROR`.
 *
 * {{{
 * jsonValue(d.meta, "$.a", onError = errorOnError)
 * }}}
 */
def errorOnError: JsonOnError.Error.type =
    JsonOnError.Error

/**
 * `NULL ON ERROR`.
 *
 * {{{
 * jsonValue(d.meta, "$.a", onError = nullOnError)
 * }}}
 */
def nullOnError: JsonOnError.Null.type =
    JsonOnError.Null

/**
 * `EMPTY OBJECT ON ERROR`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", onError = emptyObjectOnError)
 * }}}
 */
def emptyObjectOnError: JsonOnError.EmptyObject.type =
    JsonOnError.EmptyObject

/**
 * `EMPTY ARRAY ON ERROR`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", onError = emptyArrayOnError)
 * }}}
 */
def emptyArrayOnError: JsonOnError.EmptyArray.type =
    JsonOnError.EmptyArray

/**
 * `EMPTY ON ERROR`, valid only for JSON tables.
 *
 * {{{
 * jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))), onError = emptyOnError)
 * }}}
 */
def emptyOnError: JsonOnError.Empty.type =
    JsonOnError.Empty

/**
 * `TRUE ON ERROR`, valid only for JSON exists functions and columns.
 *
 * {{{
 * jsonExists(d.meta, "$.a", onError = trueOnError)
 * }}}
 */
def trueOnError: JsonOnError.True.type =
    JsonOnError.True

/**
 * `FALSE ON ERROR`, valid only for JSON exists functions and columns.
 *
 * {{{
 * jsonExists(d.meta, "$.a", onError = falseOnError)
 * }}}
 */
def falseOnError: JsonOnError.False.type =
    JsonOnError.False

/**
 * `UNKNOWN ON ERROR`, valid only for JSON exists functions and columns.
 *
 * {{{
 * jsonExists(d.meta, "$.a", onError = unknownOnError)
 * }}}
 */
def unknownOnError: JsonOnError.Unknown.type =
    JsonOnError.Unknown

/**
 * `DEFAULT expr ON ERROR`.
 *
 * {{{
 * jsonValue(d.meta, "$.a", onError = defaultOnError(0))
 * }}}
 */
@compileTimeOnly("Method `defaultOnError` can only be used at compile time.")
def defaultOnError[T](x: T)(using AsSqlExpr[T]): JsonOnError.Default[T] =
    throw new CompileTimeOnlyError("defaultOnError")

/**
 * `NULL ON NULL` for JSON construction functions.
 *
 * {{{
 * jsonObject(("a", d.body), onNull = nullOnNull)
 * }}}
 */
def nullOnNull: Option[SqlJsonNullConstructor] =
    Some(SqlJsonNullConstructor.Null)

/**
 * `ABSENT ON NULL` for JSON construction functions.
 *
 * {{{
 * jsonObject(("a", d.body), onNull = absentOnNull)
 * }}}
 */
def absentOnNull: Option[SqlJsonNullConstructor] =
    Some(SqlJsonNullConstructor.Absent)

/**
 * `FORMAT JSON` for a JSON table path column.
 *
 * {{{
 * columns((a = pathColumn[String]("$.a", format = formatJson)))
 * }}}
 */
def formatJson: Option[SqlJsonOutputFormat] =
    Some(SqlJsonOutputFormat(None))

/**
 * `WITH WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withWrapper)
 * }}}
 */
def withWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(None, false))

/**
 * `WITH ARRAY WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withArrayWrapper)
 * }}}
 */
def withArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(None, true))

/**
 * `WITH CONDITIONAL WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withConditionalWrapper)
 * }}}
 */
def withConditionalWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Conditional), false))

/**
 * `WITH UNCONDITIONAL WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withUnconditionalWrapper)
 * }}}
 */
def withUnconditionalWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Unconditional), false))

/**
 * `WITH CONDITIONAL ARRAY WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withConditionalArrayWrapper)
 * }}}
 */
def withConditionalArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Conditional), true))

/**
 * `WITH UNCONDITIONAL ARRAY WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withUnconditionalArrayWrapper)
 * }}}
 */
def withUnconditionalArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Unconditional), true))

/**
 * `WITHOUT WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withoutWrapper)
 * }}}
 */
def withoutWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.Without(false))

/**
 * `WITHOUT ARRAY WRAPPER`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", wrapper = withoutArrayWrapper)
 * }}}
 */
def withoutArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.Without(true))

/**
 * `KEEP QUOTES`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", quotes = keepQuotes)
 * }}}
 */
def keepQuotes: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Keep, false))

/**
 * `OMIT QUOTES`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", quotes = omitQuotes)
 * }}}
 */
def omitQuotes: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Omit, false))

/**
 * `KEEP QUOTES ON SCALAR STRING`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", quotes = keepQuotesOnScalarString)
 * }}}
 */
def keepQuotesOnScalarString: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Keep, true))

/**
 * `OMIT QUOTES ON SCALAR STRING`.
 *
 * {{{
 * jsonQuery(d.meta, "$.a", quotes = omitQuotesOnScalarString)
 * }}}
 */
def omitQuotesOnScalarString: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Omit, true))