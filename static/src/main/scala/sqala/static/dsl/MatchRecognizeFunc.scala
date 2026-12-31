package sqala.static.dsl

import sqala.metadata.SqlNumber
import sqala.static.dsl.table.*

import scala.annotation.compileTimeOnly

/**
 * Applies `matchRecognize` to a supported table source.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => (start = true, down = d.down.amount < prev(d.down.amount)))
 *         .pattern(p => p.start ~ p.down+)
 *         .measures(d => (id = d.start.id))
 * )
 * }}}
 */
extension [S](source: S)(using recognize: AsRecognize[S])
    @compileTimeOnly("Method `matchRecognize` can only be used at compile time.")
    def matchRecognize[Out](
        f: RecognizeSource[recognize.R] => MatchRecognizeTable[Out]
    ): MatchRecognizeTable[Out] =
        throw new CompileTimeOnlyError("matchRecognize")

/**
 * Returns the matched pattern name in `matchRecognize`. Maps to `CLASSIFIER()`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (m = classifier()))
 * )
 * }}}
 */
@rowPatternFunction("CLASSIFIER", false)
@compileTimeOnly("Method `classifier` can only be used at compile time.")
def classifier(): String =
    throw new CompileTimeOnlyError("classifier")

/**
 * Returns the match number in `matchRecognize`. Maps to `MATCH_NUMBER()`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (n = matchNumber()))
 * )
 * }}}
 */
@rowPatternFunction("MATCH_NUMBER", false)
@compileTimeOnly("Method `matchNumber` can only be used at compile time.")
def matchNumber(): Int =
    throw new CompileTimeOnlyError("matchNumber")

/**
 * Returns the first value in `matchRecognize`. Maps to `FIRST(expr)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = first(d.down.amount)))
 * )
 * }}}
 */
@rowPatternFunction("FIRST")
@compileTimeOnly("Method `first` can only be used at compile time.")
def first[A](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("first")

/**
 * Returns the first N-th value in `matchRecognize`. Maps to `FIRST(expr, n)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = first(d.down.amount, 2)))
 * )
 * }}}
 */
@rowPatternFunction("FIRST")
@compileTimeOnly("Method `first` can only be used at compile time.")
def first[A, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("first")

/**
 * Returns the last value in `matchRecognize`. Maps to `LAST(expr)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = last(d.down.amount)))
 * )
 * }}}
 */
@rowPatternFunction("LAST")
@compileTimeOnly("Method `last` can only be used at compile time.")
def last[A](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("last")

/**
 * Returns the last N-th value in `matchRecognize`. Maps to `LAST(expr, n)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = last(d.down.amount, 2)))
 * )
 * }}}
 */
@rowPatternFunction("LAST")
@compileTimeOnly("Method `last` can only be used at compile time.")
def last[A, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("last")

/**
 * Returns the previous value in `matchRecognize`. Maps to `PREV(expr)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = prev(d.down.amount)))
 * )
 * }}}
 */
@rowPatternFunction("PREV")
@compileTimeOnly("Method `prev` can only be used at compile time.")
def prev[A](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("prev")

/**
 * Returns the previous N-th value in `matchRecognize`. Maps to `PREV(expr, n)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = prev(d.down.amount, 2)))
 * )
 * }}}
 */
@rowPatternFunction("PREV")
@compileTimeOnly("Method `prev` can only be used at compile time.")
def prev[A, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("prev")

/**
 * Returns the next value in `matchRecognize`. Maps to `NEXT(expr)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = next(d.down.amount)))
 * )
 * }}}
 */
@rowPatternFunction("NEXT")
@compileTimeOnly("Method `next` can only be used at compile time.")
def next[A](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("next")

/**
 * Returns the next N-th value in `matchRecognize`. Maps to `NEXT(expr, n)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = next(d.down.amount, 2)))
 * )
 * }}}
 */
@rowPatternFunction("NEXT")
@compileTimeOnly("Method `next` can only be used at compile time.")
def next[A, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("next")

/**
 * Returns the final value in a match. Maps to `FINAL expr`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = finalized(last(d.down.amount))))
 * )
 * }}}
 */
@matchPhase("FINAL")
@compileTimeOnly("Method `finalized` can only be used at compile time.")
def finalized[A](x: A): A =
    throw new CompileTimeOnlyError("finalized")

/**
 * Returns the running value in a match. Maps to `RUNNING expr`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+)
 *         .measures(d => (v = running(last(d.down.amount))))
 * )
 * }}}
 */
@matchPhase("RUNNING")
@compileTimeOnly("Method `running` can only be used at compile time.")
def running[A](x: A): A =
    throw new CompileTimeOnlyError("running")

/**
 * Matches the start of a partition. Maps to `^`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => ^ ~ p.down+)
 *         .measures(d => (n = matchNumber()))
 * )
 * }}}
 */
@compileTimeOnly("Method `^` can only be used at compile time.")
def ^ : RecognizePatternTerm =
    throw new CompileTimeOnlyError("^")

/**
 * Matches the end of a partition. Maps to `$`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => down = d.down.amount < prev(d.down.amount))
 *         .pattern(p => p.down+ ~ $)
 *         .measures(d => (n = matchNumber()))
 * )
 * }}}
 */
@compileTimeOnly("Method `$` can only be used at compile time.")
def $ : RecognizePatternTerm =
    throw new CompileTimeOnlyError("$")

/**
 * Permutes pattern terms. Maps to `PERMUTE(...)`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => (a = true, b = true))
 *         .pattern(p => permute(p.a, p.b))
 *         .measures(d => (n = matchNumber()))
 * )
 * }}}
 */
@compileTimeOnly("Method `permute` can only be used at compile time.")
def permute(term: RecognizePatternTerm, terms: RecognizePatternTerm*): RecognizePatternTerm =
    throw new CompileTimeOnlyError("permute")

/**
 * Excludes a pattern term. Maps to `{- ... -}`.
 *
 * {{{
 * tableRef[Event].matchRecognize(s =>
 *     s.define(d => (a = true, b = true))
 *         .pattern(p => p.a ~ exclusion(p.b))
 *         .measures(d => (n = matchNumber()))
 * )
 * }}}
 */
@compileTimeOnly("Method `exclusion` can only be used at compile time.")
def exclusion(term: RecognizePatternTerm): RecognizePatternTerm =
    throw new CompileTimeOnlyError("exclusion")