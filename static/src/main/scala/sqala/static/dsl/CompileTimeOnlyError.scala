package sqala.static.dsl

/**
 * Thrown when a compile-time-only DSL method is reached at runtime.
 */
final class CompileTimeOnlyError(operation: String)
    extends Error(s"Method `$operation` can only be used at compile time.")