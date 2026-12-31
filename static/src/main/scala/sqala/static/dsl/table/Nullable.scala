package sqala.static.dsl.table

import sqala.static.dsl.{CompileTimeOnlyError, Wrap}

import scala.NamedTuple.{DropNames, From, NamedTuple, Names}
import scala.annotation.compileTimeOnly

/**
 * A selectable view of an optional row. Every field is lifted with
 * `Option`, and fields that are already `Option` are flattened.
 */
final class Nullable[T] extends Selectable:
    type Fields =
        NamedTuple[
            Names[From[T]],
            Tuple.Map[DropNames[From[T]], [x] =>> Wrap[x, Option]]
        ]

    /**
     * Selects an optional field by name.
     *
     * {{{
     * val item: Option[NullableItem] = None
     * item.?.name
     * }}}
     */
    @compileTimeOnly("Method `?` can only be used at compile time.")
    inline def selectDynamic(name: String): Any =
        throw new CompileTimeOnlyError("?")