package sqala.static.dsl

import scala.annotation.compileTimeOnly

/**
 * Marker for a window frame bound.
 */
final class FrameBound[T]

/**
 * Intermediate window specification used in an `OVER` clause.
 */
final class OverSpec[T]:
    /**
     * Specifies `ORDER BY` for the window.
     *
     * {{{
     * from[Post].map(p => rank().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
     * }}}
     */
    @compileTimeOnly("Method `sortBy` can only be used at compile time.")
    def sortBy[S](value: S): OverSpec[S] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Sets the window frame to `ROWS start`.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rows(currentRow)))
     * }}}
     */
    @compileTimeOnly("Method `rows` can only be used at compile time.")
    def rows[ST](start: FrameBound[ST])(using
        CanInRowsOrGroupsFrame[ST]
    ): OverSpec[T] =
        throw new CompileTimeOnlyError("rows")

    /**
     * Sets the window frame to `ROWS BETWEEN start AND end`.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rowsBetween(unboundedPreceding, currentRow)))
     * }}}
     */
    @compileTimeOnly("Method `rowsBetween` can only be used at compile time.")
    def rowsBetween[ST, ET](start: FrameBound[ST], end: FrameBound[ET])(using
        CanInRowsOrGroupsFrame[ST],
        CanInRowsOrGroupsFrame[ET]
    ): OverSpec[T] =
        throw new CompileTimeOnlyError("rowsBetween")

    /**
     * Sets the window frame to `RANGE start`.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).range(1.preceding)))
     * }}}
     */
    @compileTimeOnly("Method `range` can only be used at compile time.")
    def range[ST](start: FrameBound[ST])(using
        CanInRangeFrame[T, ST]
    ): OverSpec[T] =
        throw new CompileTimeOnlyError("range")

    /**
     * Sets the window frame to `RANGE BETWEEN start AND end`.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rangeBetween(1.preceding, 1.following)))
     * }}}
     */
    @compileTimeOnly("Method `rangeBetween` can only be used at compile time.")
    def rangeBetween[ST, ET](start: FrameBound[ST], end: FrameBound[ET])(using
        CanInRangeFrame[T, ST],
        CanInRangeFrame[T, ET]
    ): OverSpec[T] =
        throw new CompileTimeOnlyError("rangeBetween")

    /**
     * Sets the window frame to `GROUPS start`.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).groups(currentRow)))
     * }}}
     */
    @compileTimeOnly("Method `groups` can only be used at compile time.")
    def groups[ST](start: FrameBound[ST])(using
        CanInRowsOrGroupsFrame[ST]
    ): OverSpec[T] =
        throw new CompileTimeOnlyError("groups")

    /**
     * Sets the window frame to `GROUPS BETWEEN start AND end`.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).groupsBetween(currentRow, 1.following)))
     * }}}
     */
    @compileTimeOnly("Method `groupsBetween` can only be used at compile time.")
    def groupsBetween[ST, ET](start: FrameBound[ST], end: FrameBound[ET])(using
        CanInRowsOrGroupsFrame[ST],
        CanInRowsOrGroupsFrame[ET]
    ): OverSpec[T] =
        throw new CompileTimeOnlyError("groupsBetween")

    /**
     * Excludes the current row from the window frame.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rowsBetween(unboundedPreceding, currentRow).excludeCurrentRow))
     * }}}
     */
    @compileTimeOnly("Method `excludeCurrentRow` can only be used at compile time.")
    def excludeCurrentRow: OverSpec[T] =
        throw new CompileTimeOnlyError("excludeCurrentRow")

    /**
     * Excludes ties from the window frame.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rowsBetween(1.preceding, currentRow).excludeTies))
     * }}}
     */
    @compileTimeOnly("Method `excludeTies` can only be used at compile time.")
    def excludeTies: OverSpec[T] =
        throw new CompileTimeOnlyError("excludeTies")

    /**
     * Excludes the current group from the window frame.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rowsBetween(1.preceding, 1.following).excludeGroup))
     * }}}
     */
    @compileTimeOnly("Method `excludeGroup` can only be used at compile time.")
    def excludeGroup: OverSpec[T] =
        throw new CompileTimeOnlyError("excludeGroup")