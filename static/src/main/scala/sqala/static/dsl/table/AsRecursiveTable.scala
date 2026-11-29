package sqala.static.dsl.table

import sqala.static.dsl.*

import scala.annotation.{implicitAmbiguous, implicitNotFound}

/**
 * Restricts recursive query sources to a single table or a single
 * subquery. Join and multi-table sources have no instance.
 */
@implicitAmbiguous("Recursive queries must start from a single table or subquery.")
@implicitNotFound("Recursive queries must start from a single table or subquery.")
trait AsRecursiveTable[T]

object AsRecursiveTable:
    given table[T, L <: Int]: AsRecursiveTable[Table[T, Column, L]]()

    given mappedTable[N <: Tuple, V <: Tuple, O <: Boolean, L <: Int]: AsRecursiveTable[MappedTable[N, V, O, L]]()