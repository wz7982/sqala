package sqala.static.dsl

import scala.NamedTuple.NamedTuple
import scala.annotation.{implicitAmbiguous, implicitNotFound}
import scala.util.NotGiven

/**
 * Wraps fields of a projection type with `Option` for nullable results.
 * Only distinguishes tuples, tuple1, named tuples, and other types.
 */
@implicitAmbiguous("Type ${T} cannot be converted to a nullable result.")
@implicitNotFound("Type ${T} cannot be converted to a nullable result.")
trait ToOption[T]:
    type R

trait ToOptionLowPriority:
    given other[T]: ToOption.Aux[T, Wrap[T, Option]] =
        new ToOption[T]:
            type R = Wrap[T, Option]

object ToOption extends ToOptionLowPriority:
    type Aux[T, O] = ToOption[T]:
        type R = O

    given tuple[H, T <: Tuple](using
        notEmpty: NotGiven[T =:= EmptyTuple],
        head: ToOption[H],
        tail: ToOption[T]
    ): Aux[H *: T, head.R *: WrapToTuple[tail.R]] =
        new ToOption[H *: T]:
            type R = head.R *: WrapToTuple[tail.R]

    given tuple1[H](using
        head: ToOption[H]
    ): Aux[H *: EmptyTuple, head.R *: EmptyTuple] =
        new ToOption[H *: EmptyTuple]:
            type R = head.R *: EmptyTuple

    given namedTuple[N <: Tuple, V <: Tuple](using
        value: ToOption[V]
    ): Aux[NamedTuple[N, V], NamedTuple[N, WrapToTuple[value.R]]] =
        new ToOption[NamedTuple[N, V]]:
            type R = NamedTuple[N, WrapToTuple[value.R]]