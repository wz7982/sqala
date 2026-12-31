package sqala.static.dsl.table

import scala.annotation.{implicitAmbiguous, implicitNotFound}
import scala.util.NotGiven

/**
 * Restricts recursive query sources to a single table or subquery.
 * Multi-table and joined tuple rows have no instance.
 */
@implicitAmbiguous("Recursive queries must start from a single table or subquery.")
@implicitNotFound("Recursive queries must start from a single table or subquery.")
trait AsRecursiveTable[T]

object AsRecursiveTable:
    given single[T](using NotGiven[T <:< Tuple]): AsRecursiveTable[T]()