package sqala.static.ext.dsl

import sqala.ast.expr.*
import sqala.ast.table.SqlJsonErrorBehavior
import sqala.ir.{IrExpr, IrJsonQueryEmptyBehavior, IrJsonQueryErrorBehavior, IrJsonValueEmptyBehavior, IrJsonValueErrorBehavior}
import sqala.metadata.AsSqlExpr
import sqala.static.dsl.*

import scala.compiletime.error
import scala.util.NotGiven

/**
 * Validates that a kind is a single column of the source table, at the
 * current query context level `CL`.
 */
trait CanInRecognizePartition[K <: ExprKind, CL <: Int]

object CanInRecognizePartition:
    given column[CL <: Int]: CanInRecognizePartition[Column[CL], CL]()

    inline given fallback[K <: ExprKind, CL <: Int](using
        NotGiven[CanInRecognizePartition[K, CL]]
    ): CanInRecognizePartition[K, CL] =
        error("Only columns of the source table can be used in matchRecognize partitionBy.")

/**
 * Validates that a kind is a single column of the source table, at the
 * current query context level `CL`.
 */
trait CanInRecognizeSort[K <: ExprKind, CL <: Int]

object CanInRecognizeSort:
    given column[CL <: Int]: CanInRecognizeSort[Column[CL], CL]()

    inline given fallback[K <: ExprKind, CL <: Int](using
        NotGiven[CanInRecognizeSort[K, CL]]
    ): CanInRecognizeSort[K, CL] =
        error("Only columns of the source table can be used in matchRecognize sortBy.")

/**
 * Validates that a kind tuple can appear in a `define` clause of
 * `matchRecognize`. `CL` is the current query context level.
 */
trait CanInRecognizeDefine[KS <: Tuple, CL <: Int]

object CanInRecognizeDefine:
    given validate[KS <: Tuple, CL <: Int](using
        hc: HasKind[KS, Column[?]],
        nc: hc.R =:= false,
        hw: HasKind[KS, Window[?]],
        nw: hw.R =:= false,
        hu: HasKind[KS, UngroupedColumn[?]],
        nu: hu.R =:= false,
        oks: ExcludeCurrentLevelColumn[KS, CL],
        e: oks.R =:= EmptyTuple
    ): CanInRecognizeDefine[KS, CL]()

    inline given fallback[KS <: Tuple, CL <: Int](using
        NotGiven[CanInRecognizeDefine[KS, CL]]
    ): CanInRecognizeDefine[KS, CL] =
        error("Only pattern variables and aggregate functions over them can be used in matchRecognize define.")

/**
 * Validates that a kind tuple can appear in a `measures` clause of
 * `matchRecognize`.
 */
trait CanInRecognizeMeasures[KS <: Tuple, CL <: Int]

object CanInRecognizeMeasures:
    given validate[KS <: Tuple, CL <: Int](using
        hc: HasKind[KS, Column[?]],
        nc: hc.R =:= false,
        hw: HasKind[KS, Window[?]],
        nw: hw.R =:= false,
        hu: HasKind[KS, UngroupedColumn[?]],
        nu: hu.R =:= false,
        oks: ExcludeCurrentLevelColumn[KS, CL],
        e: oks.R =:= EmptyTuple
    ): CanInRecognizeMeasures[KS, CL]()

    inline given fallback[KS <: Tuple, CL <: Int](using
        NotGiven[CanInRecognizeMeasures[KS, CL]]
    ): CanInRecognizeMeasures[KS, CL] =
        error("Measures expressions accept pattern variables and aggregate functions over them.")

/**
 * Converts a unified `ON ERROR` behavior to the `JSON_QUERY` IR
 * behavior, rejecting variants that `JSON_QUERY` does not accept.
 */
trait CanInJsonQueryError[E]:
    def convert(x: E): Option[IrJsonQueryErrorBehavior]

object CanInJsonQueryError:
    given unset: CanInJsonQueryError[JsonOnError.Unset.type] with
        def convert(x: JsonOnError.Unset.type): Option[IrJsonQueryErrorBehavior] =
            None

    given errorCase: CanInJsonQueryError[JsonOnError.Error.type] with
        def convert(x: JsonOnError.Error.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.Error)

    given nullCase: CanInJsonQueryError[JsonOnError.Null.type] with
        def convert(x: JsonOnError.Null.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.Null)

    given emptyObject: CanInJsonQueryError[JsonOnError.EmptyObject.type] with
        def convert(x: JsonOnError.EmptyObject.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.EmptyObject)

    given emptyArray: CanInJsonQueryError[JsonOnError.EmptyArray.type] with
        def convert(x: JsonOnError.EmptyArray.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.EmptyArray)

    given default: CanInJsonQueryError[JsonOnError.Default] with
        def convert(x: JsonOnError.Default): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.Default(x.expr))

    inline given fallback[E](using NotGiven[CanInJsonQueryError[E]]): CanInJsonQueryError[E] =
        error("The jsonQuery onError clause accepts errorOnError, nullOnError, emptyObjectOnError, emptyArrayOnError, or defaultOnError.")

/**
 * Converts a unified `ON EMPTY` behavior to the `JSON_QUERY` IR
 * behavior, rejecting variants that `JSON_QUERY` does not accept.
 */
trait CanInJsonQueryEmpty[E]:
    def convert(x: E): Option[IrJsonQueryEmptyBehavior]

object CanInJsonQueryEmpty:
    given unset: CanInJsonQueryEmpty[JsonOnEmpty.Unset.type] with
        def convert(x: JsonOnEmpty.Unset.type): Option[IrJsonQueryEmptyBehavior] =
            None

    given errorCase: CanInJsonQueryEmpty[JsonOnEmpty.Error.type] with
        def convert(x: JsonOnEmpty.Error.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.Error)

    given nullCase: CanInJsonQueryEmpty[JsonOnEmpty.Null.type] with
        def convert(x: JsonOnEmpty.Null.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.Null)

    given emptyObject: CanInJsonQueryEmpty[JsonOnEmpty.EmptyObject.type] with
        def convert(x: JsonOnEmpty.EmptyObject.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.EmptyObject)

    given emptyArray: CanInJsonQueryEmpty[JsonOnEmpty.EmptyArray.type] with
        def convert(x: JsonOnEmpty.EmptyArray.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.EmptyArray)

    given default: CanInJsonQueryEmpty[JsonOnEmpty.Default] with
        def convert(x: JsonOnEmpty.Default): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.Default(x.expr))

    inline given fallback[E](using NotGiven[CanInJsonQueryEmpty[E]]): CanInJsonQueryEmpty[E] =
        error("The jsonQuery onEmpty clause accepts errorOnEmpty, nullOnEmpty, emptyObjectOnEmpty, emptyArrayOnEmpty, or defaultOnEmpty.")

/**
 * Converts a unified `ON ERROR` behavior to the `JSON_VALUE` IR
 * behavior, rejecting variants that `JSON_VALUE` does not accept.
 */
trait CanInJsonValueError[E]:
    def convert(x: E): Option[IrJsonValueErrorBehavior]

object CanInJsonValueError:
    given unset: CanInJsonValueError[JsonOnError.Unset.type] with
        def convert(x: JsonOnError.Unset.type): Option[IrJsonValueErrorBehavior] =
            None

    given errorCase: CanInJsonValueError[JsonOnError.Error.type] with
        def convert(x: JsonOnError.Error.type): Option[IrJsonValueErrorBehavior] =
            Some(IrJsonValueErrorBehavior.Error)

    given nullCase: CanInJsonValueError[JsonOnError.Null.type] with
        def convert(x: JsonOnError.Null.type): Option[IrJsonValueErrorBehavior] =
            Some(IrJsonValueErrorBehavior.Null)

    given default: CanInJsonValueError[JsonOnError.Default] with
        def convert(x: JsonOnError.Default): Option[IrJsonValueErrorBehavior] =
            Some(IrJsonValueErrorBehavior.Default(x.expr))

    inline given fallback[E](using NotGiven[CanInJsonValueError[E]]): CanInJsonValueError[E] =
        error("The jsonValue onError clause accepts errorOnError, nullOnError, or defaultOnError.")

/**
 * Converts a unified `ON EMPTY` behavior to the `JSON_VALUE` IR
 * behavior, rejecting variants that `JSON_VALUE` does not accept.
 */
trait CanInJsonValueEmpty[E]:
    def convert(x: E): Option[IrJsonValueEmptyBehavior]

object CanInJsonValueEmpty:
    given unset: CanInJsonValueEmpty[JsonOnEmpty.Unset.type] with
        def convert(x: JsonOnEmpty.Unset.type): Option[IrJsonValueEmptyBehavior] =
            None

    given errorCase: CanInJsonValueEmpty[JsonOnEmpty.Error.type] with
        def convert(x: JsonOnEmpty.Error.type): Option[IrJsonValueEmptyBehavior] =
            Some(IrJsonValueEmptyBehavior.Error)

    given nullCase: CanInJsonValueEmpty[JsonOnEmpty.Null.type] with
        def convert(x: JsonOnEmpty.Null.type): Option[IrJsonValueEmptyBehavior] =
            Some(IrJsonValueEmptyBehavior.Null)

    given default: CanInJsonValueEmpty[JsonOnEmpty.Default] with
        def convert(x: JsonOnEmpty.Default): Option[IrJsonValueEmptyBehavior] =
            Some(IrJsonValueEmptyBehavior.Default(x.expr))

    inline given fallback[E](using NotGiven[CanInJsonValueEmpty[E]]): CanInJsonValueEmpty[E] =
        error("The jsonValue onEmpty clause accepts errorOnEmpty, nullOnEmpty, or defaultOnEmpty.")

/**
 * Converts a unified `ON ERROR` behavior to the `JSON_EXISTS` AST
 * behavior, rejecting variants that `JSON_EXISTS` does not accept.
 */
trait CanInJsonExistsError[E]:
    def convert(x: E): Option[SqlJsonExistsErrorBehavior]

object CanInJsonExistsError:
    given unset: CanInJsonExistsError[JsonOnError.Unset.type] with
        def convert(x: JsonOnError.Unset.type): Option[SqlJsonExistsErrorBehavior] =
            None

    given errorCase: CanInJsonExistsError[JsonOnError.Error.type] with
        def convert(x: JsonOnError.Error.type): Option[SqlJsonExistsErrorBehavior] =
            Some(SqlJsonExistsErrorBehavior.Error)

    given trueCase: CanInJsonExistsError[JsonOnError.True.type] with
        def convert(x: JsonOnError.True.type): Option[SqlJsonExistsErrorBehavior] =
            Some(SqlJsonExistsErrorBehavior.True)

    given falseCase: CanInJsonExistsError[JsonOnError.False.type] with
        def convert(x: JsonOnError.False.type): Option[SqlJsonExistsErrorBehavior] =
            Some(SqlJsonExistsErrorBehavior.False)

    given unknown: CanInJsonExistsError[JsonOnError.Unknown.type] with
        def convert(x: JsonOnError.Unknown.type): Option[SqlJsonExistsErrorBehavior] =
            Some(SqlJsonExistsErrorBehavior.Unknown)

    inline given fallback[E](using NotGiven[CanInJsonExistsError[E]]): CanInJsonExistsError[E] =
        error("The jsonExists onError clause accepts errorOnError, trueOnError, falseOnError, or unknownOnError.")

/**
 * Converts a unified `ON ERROR` behavior to the JSON table AST
 * behavior, rejecting variants that a JSON table does not accept.
 */
trait CanInJsonTableError[E]:
    def convert(x: E): Option[SqlJsonErrorBehavior]

object CanInJsonTableError:
    given unset: CanInJsonTableError[JsonOnError.Unset.type] with
        def convert(x: JsonOnError.Unset.type): Option[SqlJsonErrorBehavior] =
            None

    given errorCase: CanInJsonTableError[JsonOnError.Error.type] with
        def convert(x: JsonOnError.Error.type): Option[SqlJsonErrorBehavior] =
            Some(SqlJsonErrorBehavior.Error)

    given empty: CanInJsonTableError[JsonOnError.Empty.type] with
        def convert(x: JsonOnError.Empty.type): Option[SqlJsonErrorBehavior] =
            Some(SqlJsonErrorBehavior.Empty)

    given emptyArray: CanInJsonTableError[JsonOnError.EmptyArray.type] with
        def convert(x: JsonOnError.EmptyArray.type): Option[SqlJsonErrorBehavior] =
            Some(SqlJsonErrorBehavior.EmptyArray)

    inline given fallback[E](using NotGiven[CanInJsonTableError[E]]): CanInJsonTableError[E] =
        error("The jsonTable onError clause accepts errorOnError, emptyOnError, or emptyArrayOnError.")

/**
 * Converts a value to the inline literal of a `defaultOnEmpty` or
 * `defaultOnError` clause. The clause accepts only a value expression,
 * not a column reference or a bound parameter, so the value is rendered
 * inline.
 */
trait CanInJsonDefault[T]:
    def convert(x: T): IrExpr

object CanInJsonDefault:
    given value[T](using a: AsSqlExpr[T]): CanInJsonDefault[T] with
        def convert(x: T): IrExpr =
            IrExpr.Native(a.asSqlExpr(x, true))

    inline given fallback[T](using NotGiven[CanInJsonDefault[T]]): CanInJsonDefault[T] =
        error("The defaultOnEmpty and defaultOnError clauses accept only a value expression.")