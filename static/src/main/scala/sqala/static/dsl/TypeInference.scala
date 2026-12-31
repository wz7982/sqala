package sqala.static.dsl

import sqala.ast.expr.{SqlTimeZoneMode, SqlType}
import sqala.metadata.*
import sqala.static.dsl.statement.query.Query

import java.time.{LocalDateTime, OffsetDateTime}
import scala.NamedTuple.NamedTuple
import scala.annotation.{implicitAmbiguous, implicitNotFound}
import scala.compiletime.ops.boolean.||
import scala.deriving.Mirror
import scala.util.NotGiven

/**
 * Determines whether two types are compatible for comparison operators.
 */
@implicitAmbiguous("Cannot compare types ${A} and ${B}.")
@implicitNotFound("Cannot compare types ${A} and ${B}.")
trait CanCompare[-A, -B]

object CanCompare:
    given number[A: SqlNumber, B: SqlNumber]: CanCompare[A, B]()

    given date[A: SqlDate, B: SqlDate]: CanCompare[A, B]()

    given dateTime[A: SqlDateTime, B: SqlDateTime]: CanCompare[A, B]()

    given time[A: SqlTime, B: SqlTime]: CanCompare[A, B]()

    given string[A: SqlString, B: SqlString]: CanCompare[A, B]()

    given boolean[A: SqlBoolean, B: SqlBoolean]: CanCompare[A, B]()

    given json[A: SqlJson, B: SqlJson]: CanCompare[A, B]()

    given geometry[A: SqlGeometry, B: SqlGeometry]: CanCompare[A, B]()

    given interval[A: SqlInterval, B: SqlInterval]: CanCompare[A, B]()

    given dateAndString[A: SqlDate, B: SqlString]: CanCompare[A, B]()

    given stringAndDate[A: SqlString, B: SqlDate]: CanCompare[A, B]()

    given dateTimeAndString[A: SqlDateTime, B: SqlString]: CanCompare[A, B]()

    given stringAndDateTime[A: SqlString, B: SqlDateTime]: CanCompare[A, B]()

    given timeAndString[A: SqlTime, B: SqlString]: CanCompare[A, B]()

    given stringAndTime[A: SqlString, B: SqlTime]: CanCompare[A, B]()

    given custom[T, R](using CustomField[T, R]): CanCompare[T, T]()

    given customAndOptionCustom[T, R](using CustomField[T, R]): CanCompare[T, Option[T]]()

    given optionCustomAndCustom[T, R](using CustomField[T, R]): CanCompare[Option[T], T]()

    given optionCustom[T, R](using CustomField[T, R]): CanCompare[Option[T], Option[T]]()

    given array[A, B](using CanCompare[A, B]): CanCompare[Array[A], Array[B]]()

    given arrayAndOptionArray[A, B](using CanCompare[A, B]): CanCompare[Array[A], Option[Array[B]]]()

    given optionArrayAndArray[A, B](using CanCompare[A, B]): CanCompare[Option[Array[A]], Array[B]]()

    given optionArray[A, B](using CanCompare[A, B]): CanCompare[Option[Array[A]], Option[Array[B]]]()

    given tuple[AH, AT <: Tuple, BH, BT <: Tuple](using
        CanCompare[AH, BH],
        CanCompare[AT, BT]
    ): CanCompare[AH *: AT, BH *: BT]()

    given tupleAndOptionTuple[AH, AT <: Tuple, BH, BT <: Tuple](using
        CanCompare[AH, BH],
        CanCompare[AT, BT]
    ): CanCompare[AH *: AT, Option[BH *: BT]]()

    given optionTupleAndTuple[AH, AT <: Tuple, BH, BT <: Tuple](using
        CanCompare[AH, BH],
        CanCompare[AT, BT]
    ): CanCompare[Option[AH *: AT], BH *: BT]()

    given optionTuple[AH, AT <: Tuple, BH, BT <: Tuple](using
        CanCompare[AH, BH],
        CanCompare[AT, BT]
    ): CanCompare[Option[AH *: AT], Option[BH *: BT]]()

    given tuple1[AH, BH](using CanCompare[AH, BH]): CanCompare[AH *: EmptyTuple, BH *: EmptyTuple]()

    given tuple1AndOptionTuple1[AH, BH](using CanCompare[AH, BH]): CanCompare[AH *: EmptyTuple, Option[BH *: EmptyTuple]]()

    given optionTuple1AndTuple1[AH, BH](using CanCompare[AH, BH]): CanCompare[Option[AH *: EmptyTuple], BH *: EmptyTuple]()

    given optionTuple1AndOptionTuple1[AH, BH](using CanCompare[AH, BH]): CanCompare[Option[AH *: EmptyTuple], Option[BH *: EmptyTuple]]()

    given quantified[A, B](using
        CanCompare[A, B]
    ): CanCompare[A, QuantifiedSubquery[B]]()

/**
 * Computes the result type of a comparison.
 */
@implicitAmbiguous("Cannot compare types ${A} and ${B}.")
@implicitNotFound("Cannot compare types ${A} and ${B}.")
trait Relation[-A, -B]:
    type R

object Relation:
    type Aux[A, B, O] = Relation[A, B]:
        type R = O

    given relation[A, B](using CanCompare[A, B]): Aux[A, B, WrapIf[Boolean, IsOption[A] || IsOption[B], Option]] =
        new Relation[A, B]:
            type R = WrapIf[Boolean, IsOption[A] || IsOption[B], Option]

/**
 * Computes the result type of addition.
 */
@implicitAmbiguous("Types ${A} and ${B} cannot be added.")
@implicitNotFound("Types ${A} and ${B} cannot be added.")
trait Plus[-A, -B]:
    type R

object Plus:
    type Aux[A, B, O] = Plus[A, B]:
        type R = O

    given number[A: SqlNumber, B: SqlNumber]: Aux[A, B, NumericResult[A, B]] =
        new Plus[A, B]:
            type R = NumericResult[A, B]

    given dateAndInterval[A: SqlDate, B: SqlInterval]: Aux[A, B, DateTimeResult[A, B]] =
        new Plus[A, B]:
            type R = DateTimeResult[A, B]

    given dateTimeAndInterval[A: SqlDateTime, B: SqlInterval]: Aux[A, B, DateTimeResult[A, B]] =
        new Plus[A, B]:
            type R = DateTimeResult[A, B]

    given timeAndInterval[A: SqlTime, B: SqlInterval]: Aux[A, B, TimeResult[A, B]] =
        new Plus[A, B]:
            type R = TimeResult[A, B]

    given string[A: SqlString, B: SqlString]: Aux[A, B, WrapIf[String, IsOption[A] || IsOption[B], Option]] =
        new Plus[A, B]:
            type R = WrapIf[String, IsOption[A] || IsOption[B], Option]

/**
 * Computes the result type of subtraction.
 */
@implicitAmbiguous("Types ${A} and ${B} cannot be subtracted.")
@implicitNotFound("Types ${A} and ${B} cannot be subtracted.")
trait Minus[-A, -B]:
    type R

object Minus:
    type Aux[A, B, O] = Minus[A, B]:
        type R = O

    given number[A: SqlNumber, B: SqlNumber]: Aux[A, B, NumericResult[A, B]] =
        new Minus[A, B]:
            type R = NumericResult[A, B]

    given date[A: SqlDate, B: SqlDate]: Aux[A, B, WrapIf[Interval, IsOption[A] || IsOption[B], Option]] =
        new Minus[A, B]:
            type R = WrapIf[Interval, IsOption[A] || IsOption[B], Option]

    given dateTime[A: SqlDateTime, B: SqlDateTime]: Aux[A, B, WrapIf[Interval, IsOption[A] || IsOption[B], Option]] =
        new Minus[A, B]:
            type R = WrapIf[Interval, IsOption[A] || IsOption[B], Option]

    given dateAndDateTime[A: SqlDate, B: SqlDateTime]: Aux[A, B, WrapIf[Interval, IsOption[A] || IsOption[B], Option]] =
        new Minus[A, B]:
            type R = WrapIf[Interval, IsOption[A] || IsOption[B], Option]

    given dateTimeAndDate[A: SqlDateTime, B: SqlDate]: Aux[A, B, WrapIf[Interval, IsOption[A] || IsOption[B], Option]] =
        new Minus[A, B]:
            type R = WrapIf[Interval, IsOption[A] || IsOption[B], Option]

    given time[A: SqlTime, B: SqlTime]: Aux[A, B, WrapIf[Interval, IsOption[A] || IsOption[B], Option]] =
        new Minus[A, B]:
            type R = WrapIf[Interval, IsOption[A] || IsOption[B], Option]

    given dateAndInterval[A: SqlDate, B: SqlInterval]: Aux[A, B, DateTimeResult[A, B]] =
        new Minus[A, B]:
            type R = DateTimeResult[A, B]

    given dateTimeAndInterval[A: SqlDateTime, B: SqlInterval]: Aux[A, B, DateTimeResult[A, B]] =
        new Minus[A, B]:
            type R = DateTimeResult[A, B]

    given timeAndInterval[A: SqlTime, B: SqlInterval]: Aux[A, B, TimeResult[A, B]] =
        new Minus[A, B]:
            type R = TimeResult[A, B]

/**
 * Computes the result type of a conditional expression.
 */
@implicitAmbiguous("Types ${A} and ${B} are incompatible.")
@implicitNotFound("Types ${A} and ${B} are incompatible.")
trait Return[-A, -B]:
    type R

object Return:
    type Aux[A, B, O] = Return[A, B]:
        type R = O

    given number[A: SqlNumber, B: SqlNumber]: Aux[A, B, NumericResult[A, B]] =
        new Return[A, B]:
            type R = NumericResult[A, B]

    given string[A: SqlString, B: SqlString]: Aux[A, B, WrapIf[String, IsOption[A] || IsOption[B], Option]] =
        new Return[A, B]:
            type R = WrapIf[String, IsOption[A] || IsOption[B], Option]

    given boolean[A: SqlBoolean, B: SqlBoolean]: Aux[A, B, WrapIf[Boolean, IsOption[A] || IsOption[B], Option]] =
        new Return[A, B]:
            type R = WrapIf[Boolean, IsOption[A] || IsOption[B], Option]

    given json[A: SqlJson, B: SqlJson]: Aux[A, B, WrapIf[Json, IsOption[A] || IsOption[B], Option]] =
        new Return[A, B]:
            type R = WrapIf[Json, IsOption[A] || IsOption[B], Option]

    given geometry[A: SqlGeometry, B: SqlGeometry]: Aux[A, B, WrapIf[Geometry, IsOption[A] || IsOption[B], Option]] =
        new Return[A, B]:
            type R = WrapIf[Geometry, IsOption[A] || IsOption[B], Option]

    given interval[A: SqlInterval, B: SqlInterval]: Aux[A, B, WrapIf[Interval, IsOption[A] || IsOption[B], Option]] =
        new Return[A, B]:
            type R = WrapIf[Interval, IsOption[A] || IsOption[B], Option]

    given date[A: SqlDate, B: SqlDate]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given dateTime[A: SqlDateTime, B: SqlDateTime]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given dateAndDateTime[A: SqlDate, B: SqlDateTime]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given dateTimeAndDate[A: SqlDateTime, B: SqlDate]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given time[A: SqlTime, B: SqlTime]: Aux[A, B, TimeResult[A, B]] =
        new Return[A, B]:
            type R = TimeResult[A, B]

    given dateAndString[A: SqlDate, B: SqlString]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given stringAndDate[A: SqlString, B: SqlDate]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given dateTimeAndString[A: SqlDateTime, B: SqlString]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given stringAndDateTime[A: SqlString, B: SqlDateTime]: Aux[A, B, DateTimeResult[A, B]] =
        new Return[A, B]:
            type R = DateTimeResult[A, B]

    given timeAndString[A: SqlTime, B: SqlString]: Aux[A, B, TimeResult[A, B]] =
        new Return[A, B]:
            type R = TimeResult[A, B]

    given stringAndTime[A: SqlString, B: SqlTime]: Aux[A, B, TimeResult[A, B]] =
        new Return[A, B]:
            type R = TimeResult[A, B]

    given custom[T, R](using CustomField[T, R]): Aux[T, T, T] =
        new Return[T, T]:
            type R = T

    given customAndOptionCustom[T, R](using CustomField[T, R]): Aux[T, Option[T], Option[T]] =
        new Return[T, Option[T]]:
            type R = Option[T]

    given optionCustomAndCustom[T, R](using CustomField[T, R]): Aux[Option[T], T, Option[T]] =
        new Return[Option[T], T]:
            type R = Option[T]

    given optionCustom[T, R](using CustomField[T, R]): Aux[Option[T], Option[T], Option[T]] =
        new Return[Option[T], Option[T]]:
            type R = Option[T]

    given array[A, B](using result: Return[A, B]): Aux[Array[A], Array[B], Array[result.R]] =
        new Return[Array[A], Array[B]]:
            type R = Array[result.R]

    given arrayAndOptionArray[A, B](using result: Return[A, B]): Aux[Array[A], Option[Array[B]], Option[Array[result.R]]] =
        new Return[Array[A], Option[Array[B]]]:
            type R = Option[Array[result.R]]

    given optionArrayAndArray[A, B](using result: Return[A, B]): Aux[Option[Array[A]], Array[B], Option[Array[result.R]]] =
        new Return[Option[Array[A]], Array[B]]:
            type R = Option[Array[result.R]]

    given optionArray[A, B](using result: Return[A, B]): Aux[Option[Array[A]], Option[Array[B]], Option[Array[result.R]]] =
        new Return[Option[Array[A]], Option[Array[B]]]:
            type R = Option[Array[result.R]]

/**
 * Determines whether a value can appear on the right side of `in`.
 */
@implicitAmbiguous("Cannot use type ${B} as an in operand of type ${A}.")
@implicitNotFound("Cannot use type ${B} as an in operand of type ${A}.")
trait In[-A, -B]:
    type R

object In:
    type Aux[A, B, O] = In[A, B]:
        type R = O

    given expr[A, B](using
        result: Relation[A, B],
        notTuple: NotGiven[B <:< Tuple],
        notSequence: NotGiven[B <:< Seq[?]],
        notArray: NotGiven[B <:< Array[?]],
        notQuery: NotGiven[B <:< Query[?]]
    ): Aux[A, B, result.R] =
        new In[A, B]:
            type R = result.R

    given tuple[A, H, T <: Tuple](using
        head: Relation[A, H],
        tail: In[A, T],
        result: Relation[head.R, tail.R]
    ): Aux[A, H *: T, result.R] =
        new In[A, H *: T]:
            type R = result.R

    given tuple1[A, H](using
        result: Relation[A, H]
    ): Aux[A, H *: EmptyTuple, result.R] =
        new In[A, H *: EmptyTuple]:
            type R = result.R

    given seq[A, B](using
        result: Relation[A, B]
    ): Aux[A, Seq[B], result.R] =
        new In[A, Seq[B]]:
            type R = result.R

    given array[A, B](using
        result: Relation[A, B]
    ): Aux[A, Array[B], result.R] =
        new In[A, Array[B]]:
            type R = result.R

    given query[A, B](using
        result: Relation[A, B]
    ): Aux[A, Query[B], result.R] =
        new In[A, Query[B]]:
            type R = result.R

/**
 * Determines whether a type can be used as a `rows` or `groups`
 * frame bound.
 */
@implicitAmbiguous("Frame bound type is incompatible with the `sortBy` expression.")
@implicitNotFound("Frame bound type is incompatible with the `sortBy` expression.")
trait CanInRowsOrGroupsFrame[T]

object CanInRowsOrGroupsFrame:
    given int: CanInRowsOrGroupsFrame[Int]()

    given long: CanInRowsOrGroupsFrame[Long]()

    given nothing: CanInRowsOrGroupsFrame[Nothing]()

/**
 * Determines whether `S` and `T` can be used together in a `range`
 * frame (`S` is the sort key type, `T` is the bound type).
 */
@implicitAmbiguous("Frame bound type is incompatible with the `sortBy` expression.")
@implicitNotFound("Frame bound type is incompatible with the `sortBy` expression.")
trait CanInRangeFrame[S, T]

object CanInRangeFrame:
    given number[S: SqlNumber, N: SqlNumber]: CanInRangeFrame[S, N]()

    given date[T: SqlDate, I: SqlInterval]: CanInRangeFrame[T, I]()

    given dateTime[T: SqlDateTime, I: SqlInterval]: CanInRangeFrame[T, I]()

    given time[T: SqlTime, I: SqlInterval]: CanInRangeFrame[T, I]()

    given nothing[S]: CanInRangeFrame[S, Nothing]()

/**
 * Provides the target type for a `as` method.
 */
@implicitAmbiguous("Cannot convert type ${T} to type ${R}.")
@implicitNotFound("Cannot convert type ${T} to type ${R}.")
trait Cast[-T, R]:
    /**
     * The target type.
     *
     * {{{
     * summon[Cast[Int, String]].castType
     * }}}
     */
    def castType: SqlType

object Cast:
    given string[T: AsSqlExpr]: Cast[T, String] with
        def castType: SqlType =
            SqlType.Varchar(None)

    given int[T: SqlNumber]: Cast[T, Int] with
        def castType: SqlType =
            SqlType.Int

    given long[T: SqlNumber]: Cast[T, Long] with
        def castType: SqlType =
            SqlType.Long

    given float[T: SqlNumber]: Cast[T, Float] with
        def castType: SqlType =
            SqlType.Float

    given double[T: SqlNumber]: Cast[T, Double] with
        def castType: SqlType =
            SqlType.Double

    given decimal[T: SqlNumber]: Cast[T, BigDecimal] with
        def castType: SqlType =
            SqlType.Decimal(Some(38, 10))

    given json[T: SqlString]: Cast[T, Json] with
        def castType: SqlType =
            SqlType.Json

    given localDateTime[T: SqlString]: Cast[T, LocalDateTime] with
        def castType: SqlType =
            SqlType.Timestamp(None)

    given offsetDateTime[T: SqlString]: Cast[T, OffsetDateTime] with
        def castType: SqlType =
            SqlType.Timestamp(Some(SqlTimeZoneMode.With))

/**
 * Constrains the types that can be used with `year`, `month`, `day`.
 * extract functions.
 */
@implicitAmbiguous("The argument type should be a date/datetime or interval type, but got ${T}.")
@implicitNotFound("The argument type should be a date/datetime or interval type, but got ${T}.")
trait ExtractDate[-T]

object ExtractDate:
    given date[T: SqlDate]: ExtractDate[T]()

    given dateTime[T: SqlDateTime]: ExtractDate[T]()

    given interval[T: SqlInterval]: ExtractDate[T]()

/**
 * Constrains the types that can be used with `hour`, `minute`, `second`.
 * extract functions.
 */
@implicitAmbiguous("The argument type should be a time/datetime or interval type, but got ${T}.")
@implicitNotFound("The argument type should be a time/datetime or interval type, but got ${T}.")
trait ExtractTime[-T]

object ExtractTime:
    given dateTime[T: SqlDateTime]: ExtractTime[T]()

    given time[T: SqlTime]: ExtractTime[T]()

    given interval[T: SqlInterval]: ExtractTime[T]()

/**
 * Maps union query rows for `union`, `unionAll`, etc.
 */
@implicitAmbiguous(
    "`union`, `except`, and `intersect` require both sides to be mapped queries with matching column shapes. Found ${A} and ${B}. Call `map` on each side to project into matching named tuples."
)
@implicitNotFound(
    "`union`, `except`, and `intersect` require both sides to be mapped queries with matching column shapes. Found ${A} and ${B}. Call `map` on each side to project into matching named tuples."
)
trait Union[A, B]:
    /**
     * The result type.
     */
    type R

object Union:
    type Aux[A, B, O] = Union[A, B]:
        type R = O

    given value[A, B](using
        result: Return[A, B]
    ): Aux[A, B, result.R] =
        new Union[A, B]:
            type R = result.R

    given product[A <: Product, B <: Product](using
        ma: Mirror.ProductOf[A],
        mb: Mirror.ProductOf[B],
        same: ma.MirroredElemTypes =:= mb.MirroredElemTypes,
        notTupleA: NotGiven[A <:< Tuple],
        notTupleB: NotGiven[B <:< Tuple]
    ): Aux[A, B, A] =
        new Union[A, B]:
            type R = A

    given tuple[AH, AT <: Tuple, BH, BT <: Tuple](using
        notEmptyA: NotGiven[AT =:= EmptyTuple],
        notEmptyB: NotGiven[BT =:= EmptyTuple],
        head: Union[AH, BH],
        tail: Union[AT, BT]
    ): Aux[AH *: AT, BH *: BT, head.R *: WrapToTuple[tail.R]] =
        new Union[AH *: AT, BH *: BT]:
            type R = head.R *: WrapToTuple[tail.R]

    given tuple1[AH, BH](using
        head: Union[AH, BH]
    ): Aux[AH *: EmptyTuple, BH *: EmptyTuple, head.R *: EmptyTuple] =
        new Union[AH *: EmptyTuple, BH *: EmptyTuple]:
            type R = head.R *: EmptyTuple

    given namedTuple[AN <: Tuple, AV <: Tuple, BN <: Tuple, BV <: Tuple](using
        result: Union[AV, BV]
    ): Aux[NamedTuple[AN, AV], NamedTuple[BN, BV], NamedTuple[AN, WrapToTuple[result.R]]] =
        new Union[NamedTuple[AN, AV], NamedTuple[BN, BV]]:
            type R = NamedTuple[AN, WrapToTuple[result.R]]

    given namedTupleAndTuple[AN <: Tuple, AV <: Tuple, BV <: Tuple](using
        result: Union[AV, BV]
    ): Aux[NamedTuple[AN, AV], BV, NamedTuple[AN, WrapToTuple[result.R]]] =
        new Union[NamedTuple[AN, AV], BV]:
            type R = NamedTuple[AN, WrapToTuple[result.R]]