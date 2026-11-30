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

    given default[V]: CanInJsonQueryError[JsonOnError.Default[V]] with
        def convert(x: JsonOnError.Default[V]): Option[IrJsonQueryErrorBehavior] =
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

    given default[V]: CanInJsonQueryEmpty[JsonOnEmpty.Default[V]] with
        def convert(x: JsonOnEmpty.Default[V]): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.Default(x.expr))

    inline given fallback[E](using NotGiven[CanInJsonQueryEmpty[E]]): CanInJsonQueryEmpty[E] =
        error("The jsonQuery onEmpty clause accepts errorOnEmpty, nullOnEmpty, emptyObjectOnEmpty, emptyArrayOnEmpty, or defaultOnEmpty.")

/**
 * Converts a unified `ON ERROR` behavior to the `JSON_VALUE` IR
 * behavior, rejecting variants that `JSON_VALUE` does not accept. `T` is
 * the result type of the enclosing `jsonValue`; a `defaultOnError` value
 * must have exactly that type.
 */
trait CanInJsonValueError[T, E]:
    def convert(x: E): Option[IrJsonValueErrorBehavior]

object CanInJsonValueError:
    given unset[T]: CanInJsonValueError[T, JsonOnError.Unset.type] with
        def convert(x: JsonOnError.Unset.type): Option[IrJsonValueErrorBehavior] =
            None

    given errorCase[T]: CanInJsonValueError[T, JsonOnError.Error.type] with
        def convert(x: JsonOnError.Error.type): Option[IrJsonValueErrorBehavior] =
            Some(IrJsonValueErrorBehavior.Error)

    given nullCase[T]: CanInJsonValueError[T, JsonOnError.Null.type] with
        def convert(x: JsonOnError.Null.type): Option[IrJsonValueErrorBehavior] =
            Some(IrJsonValueErrorBehavior.Null)

    given default[T, V](using eq: V =:= T): CanInJsonValueError[T, JsonOnError.Default[V]] with
        def convert(x: JsonOnError.Default[V]): Option[IrJsonValueErrorBehavior] =
            Some(IrJsonValueErrorBehavior.Default(x.expr))

    inline given defaultMismatch[T, V](using NotGiven[V =:= T]): CanInJsonValueError[T, JsonOnError.Default[V]] =
        error("The defaultOnError value must have the same type as the jsonValue result.")

    inline given fallback[T, E](using NotGiven[CanInJsonValueError[T, E]]): CanInJsonValueError[T, E] =
        error("The jsonValue onError clause accepts errorOnError, nullOnError, or defaultOnError.")

/**
 * Converts a unified `ON EMPTY` behavior to the `JSON_VALUE` IR
 * behavior, rejecting variants that `JSON_VALUE` does not accept. `T` is
 * the result type of the enclosing `jsonValue`; a `defaultOnEmpty` value
 * must have exactly that type.
 */
trait CanInJsonValueEmpty[T, E]:
    def convert(x: E): Option[IrJsonValueEmptyBehavior]

object CanInJsonValueEmpty:
    given unset[T]: CanInJsonValueEmpty[T, JsonOnEmpty.Unset.type] with
        def convert(x: JsonOnEmpty.Unset.type): Option[IrJsonValueEmptyBehavior] =
            None

    given errorCase[T]: CanInJsonValueEmpty[T, JsonOnEmpty.Error.type] with
        def convert(x: JsonOnEmpty.Error.type): Option[IrJsonValueEmptyBehavior] =
            Some(IrJsonValueEmptyBehavior.Error)

    given nullCase[T]: CanInJsonValueEmpty[T, JsonOnEmpty.Null.type] with
        def convert(x: JsonOnEmpty.Null.type): Option[IrJsonValueEmptyBehavior] =
            Some(IrJsonValueEmptyBehavior.Null)

    given default[T, V](using eq: V =:= T): CanInJsonValueEmpty[T, JsonOnEmpty.Default[V]] with
        def convert(x: JsonOnEmpty.Default[V]): Option[IrJsonValueEmptyBehavior] =
            Some(IrJsonValueEmptyBehavior.Default(x.expr))

    inline given defaultMismatch[T, V](using NotGiven[V =:= T]): CanInJsonValueEmpty[T, JsonOnEmpty.Default[V]] =
        error("The defaultOnEmpty value must have the same type as the jsonValue result.")

    inline given fallback[T, E](using NotGiven[CanInJsonValueEmpty[T, E]]): CanInJsonValueEmpty[T, E] =
        error("The jsonValue onEmpty clause accepts errorOnEmpty, nullOnEmpty, or defaultOnEmpty.")

/**
 * Converts a unified `ON ERROR` behavior to the `JSON_QUERY` IR
 * behavior for a `pathColumn`, rejecting variants that a path column
 * does not accept. `T` is the column type; a `defaultOnError` value
 * must have exactly that type.
 */
trait CanInJsonColumnError[T, E]:
    def convert(x: E): Option[IrJsonQueryErrorBehavior]

object CanInJsonColumnError:
    given unset[T]: CanInJsonColumnError[T, JsonOnError.Unset.type] with
        def convert(x: JsonOnError.Unset.type): Option[IrJsonQueryErrorBehavior] =
            None

    given errorCase[T]: CanInJsonColumnError[T, JsonOnError.Error.type] with
        def convert(x: JsonOnError.Error.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.Error)

    given nullCase[T]: CanInJsonColumnError[T, JsonOnError.Null.type] with
        def convert(x: JsonOnError.Null.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.Null)

    given emptyObject[T]: CanInJsonColumnError[T, JsonOnError.EmptyObject.type] with
        def convert(x: JsonOnError.EmptyObject.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.EmptyObject)

    given emptyArray[T]: CanInJsonColumnError[T, JsonOnError.EmptyArray.type] with
        def convert(x: JsonOnError.EmptyArray.type): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.EmptyArray)

    given default[T, V](using eq: V =:= T): CanInJsonColumnError[T, JsonOnError.Default[V]] with
        def convert(x: JsonOnError.Default[V]): Option[IrJsonQueryErrorBehavior] =
            Some(IrJsonQueryErrorBehavior.Default(x.expr))

    inline given defaultMismatch[T, V](using NotGiven[V =:= T]): CanInJsonColumnError[T, JsonOnError.Default[V]] =
        error("The defaultOnError value must have the same type as the pathColumn result.")

    inline given fallback[T, E](using NotGiven[CanInJsonColumnError[T, E]]): CanInJsonColumnError[T, E] =
        error("The pathColumn onError clause accepts errorOnError, nullOnError, emptyObjectOnError, emptyArrayOnError, or defaultOnError.")

/**
 * Converts a unified `ON EMPTY` behavior to the `JSON_QUERY` IR
 * behavior for a `pathColumn`, rejecting variants that a path column
 * does not accept. `T` is the column type; a `defaultOnEmpty` value
 * must have exactly that type.
 */
trait CanInJsonColumnEmpty[T, E]:
    def convert(x: E): Option[IrJsonQueryEmptyBehavior]

object CanInJsonColumnEmpty:
    given unset[T]: CanInJsonColumnEmpty[T, JsonOnEmpty.Unset.type] with
        def convert(x: JsonOnEmpty.Unset.type): Option[IrJsonQueryEmptyBehavior] =
            None

    given errorCase[T]: CanInJsonColumnEmpty[T, JsonOnEmpty.Error.type] with
        def convert(x: JsonOnEmpty.Error.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.Error)

    given nullCase[T]: CanInJsonColumnEmpty[T, JsonOnEmpty.Null.type] with
        def convert(x: JsonOnEmpty.Null.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.Null)

    given emptyObject[T]: CanInJsonColumnEmpty[T, JsonOnEmpty.EmptyObject.type] with
        def convert(x: JsonOnEmpty.EmptyObject.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.EmptyObject)

    given emptyArray[T]: CanInJsonColumnEmpty[T, JsonOnEmpty.EmptyArray.type] with
        def convert(x: JsonOnEmpty.EmptyArray.type): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.EmptyArray)

    given default[T, V](using eq: V =:= T): CanInJsonColumnEmpty[T, JsonOnEmpty.Default[V]] with
        def convert(x: JsonOnEmpty.Default[V]): Option[IrJsonQueryEmptyBehavior] =
            Some(IrJsonQueryEmptyBehavior.Default(x.expr))

    inline given defaultMismatch[T, V](using NotGiven[V =:= T]): CanInJsonColumnEmpty[T, JsonOnEmpty.Default[V]] =
        error("The defaultOnEmpty value must have the same type as the pathColumn result.")

    inline given fallback[T, E](using NotGiven[CanInJsonColumnEmpty[T, E]]): CanInJsonColumnEmpty[T, E] =
        error("The pathColumn onEmpty clause accepts errorOnEmpty, nullOnEmpty, emptyObjectOnEmpty, emptyArrayOnEmpty, or defaultOnEmpty.")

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