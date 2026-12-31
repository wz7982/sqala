package sqala.static.dsl.table

import sqala.static.dsl.FuncTable
import sqala.static.dsl.statement.query.Query

import scala.annotation.{implicitAmbiguous, implicitNotFound}
import scala.util.NotGiven

/**
 * Type-level mapping from a lateral table source to its row type.
 * Only subqueries are accepted by default; other lateral-capable
 * sources must provide their own instance.
 */
@implicitAmbiguous("Type ${T} cannot be converted to a lateral table.")
@implicitNotFound(
    "Type ${T} cannot be converted to a lateral table. " +
    "Only query subqueries are supported, and their row type must not be a tuple; " +
    "use a NamedTuple, case class DTO, or a single value instead."
)
trait AsLateralTable[T]:
    /**
     * The row type produced by the lateral table source.
     */
    type R

object AsLateralTable:
    type Aux[T, O] = AsLateralTable[T]:
        type R = O

    given subquery[T, Q <: Query[T]](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[Q, T] =
        new AsLateralTable[Q]:
            type R = T

    given jsonTable[T](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[JsonTableSource[T], T] =
        new AsLateralTable[JsonTableSource[T]]:
            type R = T

    given tableFunction[T](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[FuncTable[T], T] =
        new AsLateralTable[FuncTable[T]]:
            type R = T

    given graphTable[O](using
        notTuple: NotGiven[O <:< Tuple]
    ): Aux[GraphTable[O], O] =
        new AsLateralTable[GraphTable[O]]:
            type R = O