package sqala.static.dsl

import sqala.metadata.AsSqlExpr

import scala.annotation.compileTimeOnly

/**
 * A raw SQL expression fragment with interpolated arguments.
 */
final class RawExpr:
    /**
     * Declares the raw expression's result type.
     *
     * {{{
     * from[User].map(u => rawExpr"${u.age} + 1".as[Int])
     * }}}
     */
    @compileTimeOnly("Method `as` can only be used at compile time.")
    def as[T: AsSqlExpr]: Wrap[T, Option] =
        throw new CompileTimeOnlyError("as")