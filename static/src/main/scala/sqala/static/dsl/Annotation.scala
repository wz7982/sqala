package sqala.static.dsl

import scala.annotation.StaticAnnotation

/**
 * Marks a function as a scalar SQL function.
 */
final class scalarFunction(name: String, withBracket: Boolean = true) extends StaticAnnotation

/**
 * Marks a function as an aggregate SQL function.
 */
final class aggFunction(name: String) extends StaticAnnotation

/**
 * Marks a function as a window SQL function.
 */
final class windowFunction(name: String) extends StaticAnnotation

/**
 * Marks a function as a row pattern recognition function.
 */
final class rowPatternFunction(name: String, defineAllowed: Boolean = true) extends StaticAnnotation

/**
 * Marks an expression as a row pattern match phase expression.
 */
private[sqala] final class matchPhase(name: String) extends StaticAnnotation

/**
 * Marks a method as a SQL table function.
 */
final class tableFunction(name: String, withOrdinality: Boolean = false) extends StaticAnnotation