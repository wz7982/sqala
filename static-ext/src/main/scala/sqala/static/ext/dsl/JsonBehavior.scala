package sqala.static.ext.dsl

import sqala.ast.expr.*
import sqala.ir.IrExpr

/**
 * The `ON EMPTY` behavior shared by `jsonValue`, `jsonQuery`, and JSON
 * table path columns. Each function accepts only the subset valid for
 * it, validated by the `CanInXX` type classes. `Unset` means the clause
 * is omitted.
 */
sealed trait JsonOnEmpty

object JsonOnEmpty:
    case object Unset extends JsonOnEmpty
    case object Error extends JsonOnEmpty
    case object Null extends JsonOnEmpty
    case object EmptyObject extends JsonOnEmpty
    case object EmptyArray extends JsonOnEmpty
    final case class Default[V](private[sqala] val expr: IrExpr) extends JsonOnEmpty

/**
 * The `ON ERROR` behavior shared by `jsonValue`, `jsonQuery`,
 * `jsonExists`, and JSON tables. Each function accepts only the subset
 * valid for it, validated by the `CanInXX` type classes. `Unset` means
 * the clause is omitted.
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
    final case class Default[V](private[sqala] val expr: IrExpr) extends JsonOnError

/**
 * Omit the `ON EMPTY` clause.
 */
def unsetOnEmpty: JsonOnEmpty.Unset.type =
    JsonOnEmpty.Unset

/**
 * `ERROR ON EMPTY`.
 */
def errorOnEmpty: JsonOnEmpty.Error.type =
    JsonOnEmpty.Error

/**
 * `NULL ON EMPTY`.
 */
def nullOnEmpty: JsonOnEmpty.Null.type =
    JsonOnEmpty.Null

/**
 * `EMPTY OBJECT ON EMPTY`.
 */
def emptyObjectOnEmpty: JsonOnEmpty.EmptyObject.type =
    JsonOnEmpty.EmptyObject

/**
 * `EMPTY ARRAY ON EMPTY`.
 */
def emptyArrayOnEmpty: JsonOnEmpty.EmptyArray.type =
    JsonOnEmpty.EmptyArray

/**
 * `DEFAULT expr ON EMPTY`. The value is rendered as an inline literal,
 * since the SQL `DEFAULT` clause accepts only constants, not column
 * references or bound parameters. The type parameter records the value's
 * Scala type so `jsonValue` can require it to match its result type.
 */
def defaultOnEmpty[T](x: T)(using a: CanInJsonDefault[T]): JsonOnEmpty.Default[T] =
    JsonOnEmpty.Default[T](a.convert(x))

/**
 * Omit the `ON ERROR` clause.
 */
def unsetOnError: JsonOnError.Unset.type =
    JsonOnError.Unset

/**
 * `ERROR ON ERROR`.
 */
def errorOnError: JsonOnError.Error.type =
    JsonOnError.Error

/**
 * `NULL ON ERROR`.
 */
def nullOnError: JsonOnError.Null.type =
    JsonOnError.Null

/**
 * `EMPTY OBJECT ON ERROR`.
 */
def emptyObjectOnError: JsonOnError.EmptyObject.type =
    JsonOnError.EmptyObject

/**
 * `EMPTY ARRAY ON ERROR`.
 */
def emptyArrayOnError: JsonOnError.EmptyArray.type =
    JsonOnError.EmptyArray

/**
 * `EMPTY ON ERROR`, valid only for JSON tables.
 */
def emptyOnError: JsonOnError.Empty.type =
    JsonOnError.Empty

/**
 * `TRUE ON ERROR`, valid only for `jsonExists` and EXISTS columns.
 */
def trueOnError: JsonOnError.True.type =
    JsonOnError.True

/**
 * `FALSE ON ERROR`, valid only for `jsonExists` and EXISTS columns.
 */
def falseOnError: JsonOnError.False.type =
    JsonOnError.False

/**
 * `UNKNOWN ON ERROR`, valid only for `jsonExists` and EXISTS columns.
 */
def unknownOnError: JsonOnError.Unknown.type =
    JsonOnError.Unknown

/**
 * `DEFAULT expr ON ERROR`. The value is rendered as an inline literal,
 * since the SQL `DEFAULT` clause accepts only constants, not column
 * references or bound parameters. The type parameter records the value's
 * Scala type so `jsonValue` can require it to match its result type.
 */
def defaultOnError[T](x: T)(using a: CanInJsonDefault[T]): JsonOnError.Default[T] =
    JsonOnError.Default[T](a.convert(x))

/**
 * `NULL ON NULL` for JSON construction functions.
 */
def nullOnNull: Option[SqlJsonNullConstructor] =
    Some(SqlJsonNullConstructor.Null)

/**
 * `ABSENT ON NULL` for JSON construction functions.
 */
def absentOnNull: Option[SqlJsonNullConstructor] =
    Some(SqlJsonNullConstructor.Absent)

/**
 * `FORMAT JSON` for a JSON table path column.
 */
def formatJson: Option[SqlJsonOutputFormat] =
    Some(SqlJsonOutputFormat(None))

/**
 * `WITH WRAPPER`.
 */
def withWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(None, false))

/**
 * `WITH ARRAY WRAPPER`.
 */
def withArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(None, true))

/**
 * `WITH CONDITIONAL WRAPPER`.
 */
def withConditionalWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Conditional), false))

/**
 * `WITH UNCONDITIONAL WRAPPER`.
 */
def withUnconditionalWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Unconditional), false))

/**
 * `WITH CONDITIONAL ARRAY WRAPPER`.
 */
def withConditionalArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Conditional), true))

/**
 * `WITH UNCONDITIONAL ARRAY WRAPPER`.
 */
def withUnconditionalArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.With(Some(SqlJsonQueryWrapperBehaviorMode.Unconditional), true))

/**
 * `WITHOUT WRAPPER`.
 */
def withoutWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.Without(false))

/**
 * `WITHOUT ARRAY WRAPPER`.
 */
def withoutArrayWrapper: Option[SqlJsonQueryWrapperBehavior] =
    Some(SqlJsonQueryWrapperBehavior.Without(true))

/**
 * `KEEP QUOTES`.
 */
def keepQuotes: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Keep, false))

/**
 * `OMIT QUOTES`.
 */
def omitQuotes: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Omit, false))

/**
 * `KEEP QUOTES ON SCALAR STRING`.
 */
def keepQuotesOnScalarString: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Keep, true))

/**
 * `OMIT QUOTES ON SCALAR STRING`.
 */
def omitQuotesOnScalarString: Option[SqlJsonQueryQuotesBehavior] =
    Some(SqlJsonQueryQuotesBehavior(SqlJsonQueryQuotesBehaviorMode.Omit, true))