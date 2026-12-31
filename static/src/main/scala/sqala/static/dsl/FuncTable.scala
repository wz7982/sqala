package sqala.static.dsl

import sqala.metadata.AsSqlExpr

import scala.annotation.compileTimeOnly

/**
 * A table function source descriptor.
 */
final class FuncTable[T] private[sqala] ()

/**
 * An unnested table element with an optional value.
 */
final case class Unnest[T](x: Option[T])

/**
 * An unnested table element with an ordinal position.
 */
final case class UnnestWithOrdinal[T](x: Option[T], ordinal: Int)

/**
 * Expands an array into a set of rows. Maps to `UNNEST(expr)`.
 *
 * {{{
 * from(unnest(Array(1, 2, 3))).map(t => t.x)
 * }}}
 */
@tableFunction("UNNEST")
@compileTimeOnly("Method `unnest` can only be used at compile time.")
def unnest[T](x: T)(using AsSqlExpr[T]): FuncTable[Unnest[FlattenUnnest[T]]] =
    throw new CompileTimeOnlyError("unnest")

/**
 * Expands an array into a set of rows with an ordinal position.
 * Maps to `UNNEST(expr) WITH ORDINALITY`.
 *
 * {{{
 * from(unnestWithOrdinal(Array(1, 2, 3))).map(t => (t.x, t.ordinal))
 * }}}
 */
@tableFunction("UNNEST", true)
@compileTimeOnly("Method `unnestWithOrdinal` can only be used at compile time.")
def unnestWithOrdinal[T](x: T)(using AsSqlExpr[T]): FuncTable[UnnestWithOrdinal[FlattenUnnest[T]]] =
    throw new CompileTimeOnlyError("unnestWithOrdinal")