package sqala.static.dsl.table

import sqala.static.dsl.CompileTimeOnlyError
import sqala.static.dsl.statement.query.Query

import scala.NamedTuple.NamedTuple
import scala.annotation.compileTimeOnly
import scala.language.dynamics
import scala.util.NotGiven

/**
 * Type-level mapping from a source to its row pattern recognition source row.
 */
trait AsRecognize[T]:
    /**
     * The row type exposed to `MATCH_RECOGNIZE` clauses.
     */
    type R

object AsRecognize:
    type Aux[T, O] = AsRecognize[T]:
        type R = O

    given table[T](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[Table[T], T] =
        new AsRecognize[Table[T]]:
            type R = T

    given query[T, Q <: Query[T]](using
        notTuple: NotGiven[T <:< Tuple]
    ): Aux[Q, T] =
        new AsRecognize[Q]:
            type R = T

/**
 * A `MATCH_RECOGNIZE` table source produced by `measures`.
 */
final class MatchRecognizeTable[R] private[sqala] ()

/**
 * Builder after the `matchRecognize` entry callback is entered.
 */
final class RecognizeSource[T] private[sqala] ():
    /**
     * Adds source columns to `PARTITION BY`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.partitionBy(e => e.accountId)
     *         .sortBy(e => e.ts)
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `partitionBy` can only be used at compile time.")
    def partitionBy[P](f: T => P): RecognizeSource[T] =
        throw new CompileTimeOnlyError("partitionBy")

    /**
     * Adds source columns to `ORDER BY`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.partitionBy(e => e.accountId)
     *         .sortBy(e => e.ts)
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `sortBy` can only be used at compile time.")
    def sortBy[S](f: T => S): RecognizeSource[T] =
        throw new CompileTimeOnlyError("sortBy")

    /**
     * Maps to `ONE ROW PER MATCH`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.oneRowPerMatch
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `oneRowPerMatch` can only be used at compile time.")
    def oneRowPerMatch: RecognizeSource[T] =
        throw new CompileTimeOnlyError("oneRowPerMatch")

    /**
     * Maps to `ALL ROWS PER MATCH`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.allRowsPerMatch
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `allRowsPerMatch` can only be used at compile time.")
    def allRowsPerMatch: RecognizeSource[T] =
        throw new CompileTimeOnlyError("allRowsPerMatch")

    /**
     * Maps to `AFTER MATCH SKIP TO NEXT ROW`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.afterMatchSkipToNextRow
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipToNextRow` can only be used at compile time.")
    def afterMatchSkipToNextRow: RecognizeSource[T] =
        throw new CompileTimeOnlyError("afterMatchSkipToNextRow")

    /**
     * Maps to `AFTER MATCH SKIP PAST LAST ROW`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.afterMatchSkipPastLastRow
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipPastLastRow` can only be used at compile time.")
    def afterMatchSkipPastLastRow: RecognizeSource[T] =
        throw new CompileTimeOnlyError("afterMatchSkipPastLastRow")

    /**
     * Maps to `AFTER MATCH SKIP TO FIRST`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.afterMatchSkipToFirst(_.start)
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipToFirst` can only be used at compile time.")
    def afterMatchSkipToFirst(f: RecognizePatternNameContext => RecognizePatternName): RecognizeSource[T] =
        throw new CompileTimeOnlyError("afterMatchSkipToFirst")

    /**
     * Maps to `AFTER MATCH SKIP TO LAST`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.afterMatchSkipToLast(_.start)
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipToLast` can only be used at compile time.")
    def afterMatchSkipToLast(f: RecognizePatternNameContext => RecognizePatternName): RecognizeSource[T] =
        throw new CompileTimeOnlyError("afterMatchSkipToLast")

    /**
     * Maps to `AFTER MATCH SKIP TO`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.afterMatchSkipTo(_.start)
     *         .define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipTo` can only be used at compile time.")
    def afterMatchSkipTo(f: RecognizePatternNameContext => RecognizePatternName): RecognizeSource[T] =
        throw new CompileTimeOnlyError("afterMatchSkipTo")

    /**
     * Defines the row pattern variable conditions.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => (start = true, down = d.down.amount < prev(d.down.amount)))
     *         .pattern(p => p.start ~ p.down+)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `define` can only be used at compile time.")
    def define[N <: Tuple, V <: Tuple](
        f: RecognizeRow[T] => NamedTuple[N, V]
    ): RecognizeDefined[T] =
        throw new CompileTimeOnlyError("define")

/**
 * Builder after `define`.
 */
final class RecognizeDefined[T] private[sqala] ():
    /**
     * Maps to `AFTER MATCH SKIP TO NEXT ROW`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .afterMatchSkipToNextRow
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipToNextRow` can only be used at compile time.")
    def afterMatchSkipToNextRow: RecognizeDefined[T] =
        throw new CompileTimeOnlyError("afterMatchSkipToNextRow")

    /**
     * Maps to `AFTER MATCH SKIP PAST LAST ROW`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .afterMatchSkipPastLastRow
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipPastLastRow` can only be used at compile time.")
    def afterMatchSkipPastLastRow: RecognizeDefined[T] =
        throw new CompileTimeOnlyError("afterMatchSkipPastLastRow")

    /**
     * Maps to `AFTER MATCH SKIP TO FIRST`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .afterMatchSkipToFirst(_.start)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipToFirst` can only be used at compile time.")
    def afterMatchSkipToFirst(f: RecognizePatternNameContext => RecognizePatternName): RecognizeDefined[T] =
        throw new CompileTimeOnlyError("afterMatchSkipToFirst")

    /**
     * Maps to `AFTER MATCH SKIP TO LAST`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .afterMatchSkipToLast(_.start)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipToLast` can only be used at compile time.")
    def afterMatchSkipToLast(f: RecognizePatternNameContext => RecognizePatternName): RecognizeDefined[T] =
        throw new CompileTimeOnlyError("afterMatchSkipToLast")

    /**
     * Maps to `AFTER MATCH SKIP TO`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .afterMatchSkipTo(_.start)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `afterMatchSkipTo` can only be used at compile time.")
    def afterMatchSkipTo(f: RecognizePatternNameContext => RecognizePatternName): RecognizeDefined[T] =
        throw new CompileTimeOnlyError("afterMatchSkipTo")

    /**
     * Defines the row pattern expression.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => (start = true, down = d.down.amount < prev(d.down.amount)))
     *         .pattern(p => p.start ~ p.down+)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `pattern` can only be used at compile time.")
    def pattern(f: RecognizePatternContext => RecognizePatternTerm): RecognizePatterned[T] =
        throw new CompileTimeOnlyError("pattern")

/**
 * Builder after `pattern`.
 */
final class RecognizePatterned[T] private[sqala] ():
    /**
     * Defines the output measures of the row pattern match.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => (start = true, down = d.down.amount < prev(d.down.amount)))
     *         .pattern(p => p.start ~ p.down+)
     *         .measures(d => (id = d.start.id, n = matchNumber()))
     * )
     * }}}
     */
    @compileTimeOnly("Method `measures` can only be used at compile time.")
    def measures[R](f: RecognizeRow[T] => R): MatchRecognizeTable[R] =
        throw new CompileTimeOnlyError("measures")

/**
 * Dynamic context exposing pattern variable rows.
 */
final class RecognizeRow[T] extends Dynamic:
    /**
     * Selects a pattern variable row by name.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `selectDynamic` can only be used at compile time.")
    def selectDynamic(name: String): T =
        throw new CompileTimeOnlyError("selectDynamic")

/**
 * Dynamic context exposing pattern variable names in `pattern`.
 */
final class RecognizePatternContext extends Dynamic:
    /**
     * Selects a pattern variable by name.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `selectDynamic` can only be used at compile time.")
    def selectDynamic(name: String): RecognizePatternTerm =
        throw new CompileTimeOnlyError("selectDynamic")

/**
 * A term in a row pattern expression.
 */
final class RecognizePatternTerm private[sqala] ():
    /**
     * One or more repetitions. Maps to `+`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start+)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `+` can only be used at compile time.")
    def + : RecognizePatternTerm =
        throw new CompileTimeOnlyError("+")

    /**
     * Zero or more repetitions. Maps to `*`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start*)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `*` can only be used at compile time.")
    def * : RecognizePatternTerm =
        throw new CompileTimeOnlyError("*")

    /**
     * Zero or one repetition. Maps to `?`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start?)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `?` can only be used at compile time.")
    def ? : RecognizePatternTerm =
        throw new CompileTimeOnlyError("?")

    /**
     * Between `start` and `end` repetitions. Maps to `{start, end}`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start.between(1, 3))
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `between` can only be used at compile time.")
    def between(start: Int, end: Int): RecognizePatternTerm =
        throw new CompileTimeOnlyError("between")

    /**
     * At least `x` repetitions. Maps to `{x,}`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start.least(2))
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `least` can only be used at compile time.")
    def least(x: Int): RecognizePatternTerm =
        throw new CompileTimeOnlyError("least")

    /**
     * At most `x` repetitions. Maps to `{,x}`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start.most(3))
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `most` can only be used at compile time.")
    def most(x: Int): RecognizePatternTerm =
        throw new CompileTimeOnlyError("most")

    /**
     * Exactly `x` repetitions. Maps to `{x}`.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start.at(2))
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `at` can only be used at compile time.")
    def at(x: Int): RecognizePatternTerm =
        throw new CompileTimeOnlyError("at")

    /**
     * Concatenates two pattern terms.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => (start = true, down = true))
     *         .pattern(p => p.start ~ p.down)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `~` can only be used at compile time.")
    def ~(that: RecognizePatternTerm): RecognizePatternTerm =
        throw new CompileTimeOnlyError("~")

    /**
     * Alternatives between two pattern terms.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => (start = true, down = true))
     *         .pattern(p => p.start | p.down)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `|` can only be used at compile time.")
    def |(that: RecognizePatternTerm): RecognizePatternTerm =
        throw new CompileTimeOnlyError("|")

/**
 * Dynamic context exposing pattern variable names in after-match skip clauses.
 */
final class RecognizePatternNameContext extends Dynamic:
    /**
     * Selects a pattern variable name.
     *
     * {{{
     * tableRef[Event].matchRecognize(s =>
     *     s.define(d => start = true)
     *         .pattern(p => p.start)
     *         .measures(d => (id = d.start.id))
     * )
     * }}}
     */
    @compileTimeOnly("Method `selectDynamic` can only be used at compile time.")
    def selectDynamic(name: String): RecognizePatternName =
        throw new CompileTimeOnlyError("selectDynamic")

/**
 * A marker for a referenced pattern variable name.
 */
final class RecognizePatternName private[sqala] ()