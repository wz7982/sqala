package sqala.static.dsl.table

import sqala.metadata.SqlBoolean
import sqala.static.dsl.statement.query.TableQuery
import sqala.static.dsl.{CompileTimeOnlyError, ToOption}

import scala.NamedTuple.NamedTuple
import scala.annotation.{compileTimeOnly, implicitAmbiguous, implicitNotFound}

/**
 * Normalizes a join operand row type into a tuple type.
 */
private[sqala] trait JoinRowTuple[T]:
    type R <: Tuple

private[sqala] object JoinRowTuple:
    type Aux[T, O <: Tuple] = JoinRowTuple[T]:
        type R = O

    given namedTuple[N <: Tuple, V <: Tuple]: Aux[NamedTuple[N, V], Tuple1[NamedTuple[N, V]]] =
        new JoinRowTuple[NamedTuple[N, V]]:
            type R = Tuple1[NamedTuple[N, V]]

    given tuple[T <: Tuple]: Aux[T, T] =
        new JoinRowTuple[T]:
            type R = T

    given other[T]: Aux[T, Tuple1[T]] =
        new JoinRowTuple[T]:
            type R = Tuple1[T]

/**
 * Computes the combined row type of an inner or cross join.
 */
@implicitAmbiguous("Types ${A} and ${B} cannot be used as join operands.")
@implicitNotFound("Types ${A} and ${B} cannot be used as join operands.")
trait Join[A, B]:
    type R

object Join:
    type Aux[A, B, O] = Join[A, B]:
        type R = O

    given join[A, B](using
        rowA: JoinRowTuple[A],
        rowB: JoinRowTuple[B]
    ): Aux[A, B, Tuple.Concat[rowA.R, rowB.R]] =
        new Join[A, B]:
            type R = Tuple.Concat[rowA.R, rowB.R]

/**
 * Computes the combined row type of a left outer join.
 * The right side is wrapped with `Option`.
 */
@implicitAmbiguous("Types ${A} and ${B} cannot be used as join operands.")
@implicitNotFound("Types ${A} and ${B} cannot be used as join operands.")
trait LeftJoin[A, B]:
    type R

object LeftJoin:
    type Aux[A, B, O] = LeftJoin[A, B]:
        type R = O

    given join[A, B](using
        rightOption: ToOption[B],
        rowA: JoinRowTuple[A],
        rowB: JoinRowTuple[rightOption.R]
    ): Aux[A, B, Tuple.Concat[rowA.R, rowB.R]] =
        new LeftJoin[A, B]:
            type R = Tuple.Concat[rowA.R, rowB.R]

/**
 * Computes the combined row type of a right outer join.
 * The left side is wrapped with `Option`.
 */
@implicitAmbiguous("Types ${A} and ${B} cannot be used as join operands.")
@implicitNotFound("Types ${A} and ${B} cannot be used as join operands.")
trait RightJoin[A, B]:
    type R

object RightJoin:
    type Aux[A, B, O] = RightJoin[A, B]:
        type R = O

    given join[A, B](using
        leftOption: ToOption[A],
        rowA: JoinRowTuple[leftOption.R],
        rowB: JoinRowTuple[B]
    ): Aux[A, B, Tuple.Concat[rowA.R, rowB.R]] =
        new RightJoin[A, B]:
            type R = Tuple.Concat[rowA.R, rowB.R]

/**
 * Computes the combined row type of a full outer join.
 * Both sides are wrapped with `Option`.
 */
@implicitAmbiguous("Types ${A} and ${B} cannot be used as join operands.")
@implicitNotFound("Types ${A} and ${B} cannot be used as join operands.")
trait FullJoin[A, B]:
    type R

object FullJoin:
    type Aux[A, B, O] = FullJoin[A, B]:
        type R = O

    given join[A, B](using
        leftOption: ToOption[A],
        rightOption: ToOption[B],
        rowA: JoinRowTuple[leftOption.R],
        rowB: JoinRowTuple[rightOption.R]
    ): Aux[A, B, Tuple.Concat[rowA.R, rowB.R]] =
        new FullJoin[A, B]:
            type R = Tuple.Concat[rowA.R, rowB.R]

/**
 * Type-level intermediate join source before its `ON` condition is supplied.
 */
final class JoinPart[T]:
    /**
     * Specifies the join condition.
     *
     * {{{
     * from[Post].join[Comment].on((p, c) => p.id == c.postId)
     * }}}
     */
    @compileTimeOnly("Method `on` can only be used at compile time.")
    def on[F: SqlBoolean](f: T => F): TableQuery[T] =
        throw new CompileTimeOnlyError("on")