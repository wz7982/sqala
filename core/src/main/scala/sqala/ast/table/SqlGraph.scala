package sqala.ast.table

import sqala.ast.expr.SqlExpr
import sqala.util.NonEmptyList

/**
 * Rows mode for `GRAPH_TABLE`.
 */
enum SqlGraphRowsMode:
    /**
     * One row per match.
     *
     * Renders as `ONE ROW PER MATCH`.
     */
    case Match

    /**
     * One row per vertex.
     *
     * Renders as `ONE ROW PER VERTEX ("name") [IN ("path" [, ...])]`.
     */
    case Vertex(
        name: String,
        inPaths: List[String]
    )

    /**
     * One row per step traversing an edge.
     *
     * Renders as `ONE ROW PER STEP (vertex1, edge, vertex2) [IN ("path" [, ...])]`.
     */
    case Step(
        vertex1: String,
        edge: String,
        vertex2: String,
        inPaths: List[String]
    )

/**
 * Export mode for `GRAPH_TABLE`.
 */
enum SqlGraphExportMode:
    /**
     * Export all singletons, optionally excepting the given patterns.
     *
     * Renders as `EXPORT ALL SINGLETONS [EXCEPT (pattern [, ...])]`.
     */
    case AllSingletons(exceptPatterns: List[String])

    /**
     * Export only the given singletons.
     *
     * Renders as `EXPORT SINGLETONS (pattern [, ...])`.
     */
    case Singletons(patterns: NonEmptyList[String])

    /**
     * Do not export singletons.
     *
     * Renders as `EXPORT NO SINGLETONS`.
     */
    case NoSingletons

/**
 * Match mode for `GRAPH_TABLE`.
 */
enum SqlGraphMatchMode:
    /**
     * Repeatable matching.
     *
     * Renders as `REPEATABLE ELEMENT|ELEMENT BINDINGS|ELEMENTS`.
     */
    case Repeatable(mode: SqlGraphRepeatableMode)

    /**
     * Different matching.
     *
     * Renders as `DIFFERENT EDGE|EDGE BINDINGS|EDGES`.
     */
    case Different(mode: SqlGraphDifferentMode)

/**
 * Repeatable mode for graph matching.
 */
enum SqlGraphRepeatableMode:
    /**
     * Repeatable element.
     *
     * Renders as `ELEMENT`.
     */
    case Element

    /**
     * Repeatable element bindings.
     *
     * Renders as `ELEMENT BINDINGS`.
     */
    case ElementBindings

    /**
     * Repeatable elements.
     *
     * Renders as `ELEMENTS`.
     */
    case Elements

/**
 * Different mode for graph matching.
 */
enum SqlGraphDifferentMode:
    /**
     * Different edge.
     *
     * Renders as `EDGE`.
     */
    case Edge

    /**
     * Different edge bindings.
     *
     * Renders as `EDGE BINDINGS`.
     */
    case EdgeBindings

    /**
     * Different edges.
     *
     * Renders as `EDGES`.
     */
    case Edges

/**
 * A graph pattern within a `GRAPH_TABLE` expression.
 *
 * Renders as `["name" = ] [prefix] term`.
 */
case class SqlGraphPattern(
    name: Option[String],
    prefix: Option[SqlGraphPathPrefix],
    term: SqlGraphPatternTerm
)

/**
 * A graph pattern term describing vertices, edges, and their relationships.
 */
enum SqlGraphPatternTerm(val precedence: Int):
    /**
     * A quantified pattern term.
     *
     * Renders as `term quantifier`.
     */
    case Quantified(
        term: SqlGraphPatternTerm,
        quantifier: SqlGraphQuantifier
    ) extends SqlGraphPatternTerm(30)

    /**
     * A vertex pattern term.
     *
     * Renders as `(["name"] [IS "label"] [WHERE expr])`.
     */
    case Vertex(
        name: Option[String],
        label: Option[SqlGraphLabel],
        where: Option[SqlExpr]
    ) extends SqlGraphPatternTerm(40)

    /**
     * An edge pattern term.
     *
     * Renders as `symbol["name" [IS "label"] [WHERE expr]]symbol`.
     */
    case Edge(
        leftSymbol: SqlGraphSymbol,
        name: Option[String],
        label: Option[SqlGraphLabel],
        where: Option[SqlExpr],
        rightSymbol: SqlGraphSymbol
    ) extends SqlGraphPatternTerm(40)

    /**
     * Concatenation of two pattern terms.
     *
     * Renders as `term term` separated by a space.
     */
    case Concatenation(
        left: SqlGraphPatternTerm,
        right: SqlGraphPatternTerm
    ) extends SqlGraphPatternTerm(20)

    /**
     * Union of two pattern terms.
     *
     * Renders as `term | term`.
     */
    case Union(
        left: SqlGraphPatternTerm,
        right: SqlGraphPatternTerm
    ) extends SqlGraphPatternTerm(10)

    /**
     * Alternation of two pattern terms.
     *
     * Renders as `term |+| term`.
     */
    case Alternation(
        left: SqlGraphPatternTerm,
        right: SqlGraphPatternTerm
    ) extends SqlGraphPatternTerm(10)

    /**
     * A parenthesized path pattern expression.
     *
     * Renders as `([subpath = ] [prefix] term [WHERE expr])`.
     */
    case Parenthesized(
        subpathVariable: Option[String],
        prefix: Option[SqlGraphPathPrefix],
        term: SqlGraphPatternTerm,
        where: Option[SqlExpr]
    ) extends SqlGraphPatternTerm(40)

    /**
     * A simplified path pattern expression written as a regular expression
     * of edge labels.
     *
     * Renders as the simplified delimiter form, e.g. `/-contents-/`.
     */
    case Simplified(pattern: SqlGraphSimplifiedPattern) extends SqlGraphPatternTerm(40)

/**
 * A graph label used in vertex and edge patterns.
 *
 * Preceded by `IS` in the pattern term rendering.
 */
enum SqlGraphLabel(val precedence: Int):
    /**
     * A named label.
     *
     * Renders as `"name"`.
     */
    case Label(name: String) extends SqlGraphLabel(40)

    /**
     * Wildcard label (any label).
     *
     * Renders as `%`.
     */
    case Percent extends SqlGraphLabel(40)

    /**
     * Negated label.
     *
     * Renders as `!(label)`.
     */
    case Negation(label: SqlGraphLabel) extends SqlGraphLabel(30)

    /**
     * Conjunction of two labels.
     *
     * Renders as `label & label`.
     */
    case Conjunction(left: SqlGraphLabel, right: SqlGraphLabel) extends SqlGraphLabel(20)

    /**
     * Union of two labels.
     *
     * Renders as `label | label`.
     */
    case Union(left: SqlGraphLabel, right: SqlGraphLabel) extends SqlGraphLabel(10)

/**
 * A quantifier for graph pattern terms.
 */
enum SqlGraphQuantifier:
    /**
     * Zero or more repetitions.
     *
     * Renders as `*`.
     */
    case Asterisk

    /**
     * Zero or one repetition (optional).
     *
     * Renders as `?`.
     */
    case Question

    /**
     * One or more repetitions.
     *
     * Renders as `+`.
     */
    case Plus

    /**
     * Between `start` and `end` repetitions.
     *
     * Renders as `{[expr], [expr]}`.
     */
    case Between(start: Option[SqlExpr], end: Option[SqlExpr])

    /**
     * Exact quantity of repetitions.
     *
     * Renders as `{expr}`.
     */
    case Quantity(quantity: SqlExpr)

/**
 * Edge symbols for graph pattern direction.
 */
enum SqlGraphSymbol:
    /**
     * Undirected dash.
     *
     * Renders as `-`.
     */
    case Dash

    /**
     * Undirected tilde.
     *
     * Renders as `~`.
     */
    case Tilde

    /**
     * Left-directed arrow.
     *
     * Renders as `<-`.
     */
    case LeftArrow

    /**
     * Right-directed arrow.
     *
     * Renders as `->`.
     */
    case RightArrow

    /**
     * Left-directed tilde arrow.
     *
     * Renders as `<~`.
     */
    case LeftTildeArrow

    /**
     * Right-directed tilde arrow.
     *
     * Renders as `~>`.
     */
    case RightTildeArrow

    /**
     * Bidirectional arrow.
     *
     * Renders as `<->`.
     */
    case LeftRightArrow

/**
 * A path mode restricting how a path may traverse graph elements.
 */
enum SqlGraphPathMode:
    /**
     * Walk mode: elements may repeat.
     *
     * Renders as `WALK`.
     */
    case Walk

    /**
     * Trail mode: edges may not repeat.
     *
     * Renders as `TRAIL`.
     */
    case Trail

    /**
     * Simple mode: vertices may not repeat.
     *
     * Renders as `SIMPLE`.
     */
    case Simple

    /**
     * Acyclic mode: no cycles.
     *
     * Renders as `ACYCLIC`.
     */
    case Acyclic

/**
 * A path pattern prefix: a path mode prefix or a path search prefix.
 */
enum SqlGraphPathPrefix:
    /**
     * A path mode prefix.
     *
     * Renders as `WALK|TRAIL|SIMPLE|ACYCLIC [PATHS]`.
     */
    case Mode(mode: SqlGraphPathMode, withPaths: Boolean)

    /**
     * All path search.
     *
     * Renders as `ALL [mode] [PATHS]`.
     */
    case All(mode: Option[SqlGraphPathMode], withPaths: Boolean)

    /**
     * Any path search.
     *
     * Renders as `ANY [count] [mode] [PATHS]`.
     */
    case Any(count: Option[SqlExpr], mode: Option[SqlGraphPathMode], withPaths: Boolean)

    /**
     * All shortest path search.
     *
     * Renders as `ALL SHORTEST [mode] [PATHS]`.
     */
    case AllShortest(mode: Option[SqlGraphPathMode], withPaths: Boolean)

    /**
     * Any shortest path search.
     *
     * Renders as `ANY SHORTEST [mode] [PATHS]`.
     */
    case AnyShortest(mode: Option[SqlGraphPathMode], withPaths: Boolean)

    /**
     * Counted shortest path search.
     *
     * Renders as `SHORTEST count [mode] [PATHS]`.
     */
    case Shortest(count: SqlExpr, mode: Option[SqlGraphPathMode], withPaths: Boolean)

    /**
     * Counted shortest group search.
     *
     * Renders as `SHORTEST [count] [mode] [PATHS] GROUPS`.
     */
    case ShortestGroups(count: Option[SqlExpr], mode: Option[SqlGraphPathMode], withPaths: Boolean)

/**
 * A direction used by simplified path pattern expressions, both for the
 * outer defaulting delimiters and for inner direction overrides.
 */
enum SqlGraphSimplifiedDirection:
    /**
     * Left-pointing.
     *
     * Renders as `<-/ ... /-` as outer delimiters, or `<contents` as an
     * override.
     */
    case Left

    /**
     * Undirected.
     *
     * Renders as `~/ ... /~` as outer delimiters, or `~contents` as an
     * override.
     */
    case Undirected

    /**
     * Right-pointing.
     *
     * Renders as `-/ ... /->` as outer delimiters, or `contents>` as an
     * override.
     */
    case Right

    /**
     * Left or undirected.
     *
     * Renders as `<~/ ... /~` as outer delimiters, or `<~contents` as an
     * override.
     */
    case LeftOrUndirected

    /**
     * Undirected or right.
     *
     * Renders as `~/ ... /~>` as outer delimiters, or `~contents>` as an
     * override.
     */
    case UndirectedOrRight

    /**
     * Left or right.
     *
     * Renders as `<-/ ... /->` as outer delimiters, or `<contents>` as an
     * override.
     */
    case LeftOrRight

    /**
     * Any direction.
     *
     * Renders as `-/ ... /-` as outer delimiters, or `-contents` as an
     * override.
     */
    case AnyDirection

/**
 * The contents of a simplified path pattern expression: a regular
 * expression of edge labels.
 */
enum SqlGraphSimplifiedTerm(val precedence: Int):
    /**
     * A label name.
     *
     * Renders as `"name"`.
     */
    case Label(name: String) extends SqlGraphSimplifiedTerm(60)

    /**
     * A parenthesized contents.
     *
     * Renders as `(contents)`.
     */
    case Parenthesized(contents: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(60)

    /**
     * A negated primary.
     *
     * Renders as `!contents`.
     */
    case Negation(contents: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(50)

    /**
     * A direction override.
     *
     * Renders as the override markers around the contents.
     */
    case Override(direction: SqlGraphSimplifiedDirection, contents: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(50)

    /**
     * A conjunction of two contents.
     *
     * Renders as `left & right`.
     */
    case Conjunction(left: SqlGraphSimplifiedTerm, right: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(30)

    /**
     * A concatenation of two contents.
     *
     * Renders as `left right`.
     */
    case Concatenation(left: SqlGraphSimplifiedTerm, right: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(20)

    /**
     * A quantified contents.
     *
     * Renders as `contents quantifier`.
     */
    case Quantified(contents: SqlGraphSimplifiedTerm, quantifier: SqlGraphQuantifier) extends SqlGraphSimplifiedTerm(40)

    /**
     * A questioned contents.
     *
     * Renders as `contents?`.
     */
    case Questioned(contents: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(40)

    /**
     * A union of two terms.
     *
     * Renders as `term | term`.
     */
    case Union(left: SqlGraphSimplifiedTerm, right: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(10)

    /**
     * A multiset alternation of two terms.
     *
     * Renders as `term |+| term`.
     */
    case Alternation(left: SqlGraphSimplifiedTerm, right: SqlGraphSimplifiedTerm) extends SqlGraphSimplifiedTerm(10)

/**
 * A simplified path pattern expression with its outer defaulting direction.
 *
 * Renders as the delimiter pair determined by the direction around the
 * contents, e.g. `/-contents-/`.
 */
case class SqlGraphSimplifiedPattern(
    direction: SqlGraphSimplifiedDirection,
    contents: SqlGraphSimplifiedTerm
)

/**
 * The predicate part of a graph element predicate.
 */
enum SqlGraphElementPredicatePart:
    /**
     * Tests whether an edge is directed.
     *
     * Renders as `element IS [NOT] DIRECTED`.
     */
    case Directed(element: String, withNot: Boolean)

    /**
     * Tests whether an element satisfies a label expression.
     *
     * Renders as `element IS [NOT] LABELED label`.
     */
    case Labeled(element: String, label: SqlGraphLabel, withNot: Boolean)

    /**
     * Tests whether a vertex is the source of an edge.
     *
     * Renders as `element IS [NOT] SOURCE OF edge`.
     */
    case SourceOf(element: String, edge: String, withNot: Boolean)

    /**
     * Tests whether a vertex is the destination of an edge.
     *
     * Renders as `element IS [NOT] DESTINATION OF edge`.
     */
    case DestinationOf(element: String, edge: String, withNot: Boolean)

    /**
     * Tests whether an element variable has any bindings.
     *
     * Renders as `element IS [NOT] BOUND [AS variable]`.
     */
    case Bound(element: String, variable: Option[String], withNot: Boolean)

    /**
     * Tests whether all elements are distinct.
     *
     * Renders as `ALL_DIFFERENT(element [, ...])`.
     */
    case AllDifferent(elements: NonEmptyList[String])

    /**
     * Tests whether all elements are the same.
     *
     * Renders as `SAME(element [, ...])`.
     */
    case Same(elements: NonEmptyList[String])

    /**
     * Tests whether an element has a property.
     *
     * Renders as `PROPERTY_EXISTS(element, property)`.
     */
    case PropertyExists(element: String, property: String)