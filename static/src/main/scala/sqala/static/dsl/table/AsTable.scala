package sqala.static.dsl.table

import sqala.static.dsl.FuncTable
import sqala.static.dsl.statement.query.Query

import scala.annotation.{implicitAmbiguous, implicitNotFound}
import scala.util.NotGiven

/**
 * Type-level mapping from a DSL source type to its row type.
 * Semantic validation that depends on the source tree is performed by the
 * compiler macros; this type class only carries the resulting row type.
 */
@implicitAmbiguous("Type ${T} cannot be converted to a table.")
@implicitNotFound(
    "Type ${T} cannot be converted to a table. " +
    "Supported table sources are: an entity type parameter (`from[T]`), `tableRef[T]`, a query subquery, " +
    "a values sequence, or a WITH item. " +
    "The row type of a table source must not be a tuple; " +
    "use a NamedTuple, case class DTO, or a single value instead."
)
trait AsTable[T]:
    /**
     * The row type produced by the table source.
     */
    type R

object AsTable:
    type Aux[T, O] = AsTable[T]:
        type R = O

    given table[T](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[Table[T], T] =
        new AsTable[Table[T]]:
            type R = T

    given matchRecognize[O](using
        notTuple: NotGiven[O <:< Tuple]
    ): Aux[MatchRecognizeTable[O], O] =
        new AsTable[MatchRecognizeTable[O]]:
            type R = O

    given values[T <: Product, S <: Seq[T]](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[S, T] =
        new AsTable[S]:
            type R = T

    given subquery[T, Q <: Query[T]](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[Q, T] =
        new AsTable[Q]:
            type R = T

    given withItem[T](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[WithItem[T], T] =
        new AsTable[WithItem[T]]:
            type R = T

    given jsonTable[O](using
        notTuple: NotGiven[O <:< Tuple]
    ): Aux[JsonTableSource[O], O] =
        new AsTable[JsonTableSource[O]]:
            type R = O

    given tableFunction[O](using
        notTuple: NotGiven[O <:< Tuple]
    ): Aux[FuncTable[O], O] =
        new AsTable[FuncTable[O]]:
            type R = O

    given graphTable[O](using
        notTuple: NotGiven[O <:< Tuple]
    ): Aux[GraphTable[O], O] =
        new AsTable[GraphTable[O]]:
            type R = O