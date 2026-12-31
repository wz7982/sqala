package sqala.static.dsl.table

import sqala.static.dsl.Wrap

import scala.NamedTuple.NamedTuple

/**
 * Flattens nested JSON table column labels into top-level named tuple
 * labels.
 */
type JsonTableColumnLabels[N <: Tuple, V <: Tuple] <: Tuple =
    (N, V) match
        case (hn *: tn, hv *: tv) =>
            hv match
                case JsonNestedColumns[n, v] =>
                    Tuple.Concat[JsonTableColumnLabels[n, v], JsonTableColumnLabels[tn, tv]]
                case _ =>
                    hn *: JsonTableColumnLabels[tn, tv]
        case (EmptyTuple, EmptyTuple) =>
            EmptyTuple

/**
 * Flattens nested JSON table column value types into top-level value
 * types.
 */
type JsonTableColumnValues[V <: Tuple] <: Tuple =
    V match
        case h *: t =>
            h match
                case JsonNestedColumns[n, v] =>
                    Tuple.Concat[JsonTableColumnValues[v], JsonTableColumnValues[t]]
                case JsonOrdinalColumn =>
                    Int *: JsonTableColumnValues[t]
                case JsonPathColumn[x] =>
                    Wrap[x, Option] *: JsonTableColumnValues[t]
                case JsonExistsColumn =>
                    Boolean *: JsonTableColumnValues[t]
        case EmptyTuple =>
            EmptyTuple

/**
 * The flattened row type of a JSON table.
 */
type JsonTableRow[N <: Tuple, V <: Tuple] =
    NamedTuple[JsonTableColumnLabels[N, V], JsonTableColumnValues[V]]

/**
 * A JSON table source produced by `jsonTable`.
 */
final class JsonTableSource[R] private[sqala] ()

/**
 * A named list of JSON table column definitions.
 */
final class JsonColumns[N <: Tuple, V <: Tuple] private[sqala] ()

/**
 * Marker trait for JSON table column definitions.
 */
sealed trait JsonTableColumn

/**
 * A `FOR ORDINALITY` column.
 */
final class JsonOrdinalColumn private[sqala] () extends JsonTableColumn

/**
 * A JSON path value column.
 */
final class JsonPathColumn[T] private[sqala] () extends JsonTableColumn

/**
 * A JSON path existence column.
 */
final class JsonExistsColumn private[sqala] () extends JsonTableColumn

/**
 * A nested JSON path column group.
 */
final class JsonNestedColumns[N <: Tuple, V <: Tuple] private[sqala] () extends JsonTableColumn