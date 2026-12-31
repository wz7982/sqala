package userland

import scala.compiletime.testing.typeCheckErrors

class A14_CompilerVisibility extends munit.FunSuite:
    test("internal query compiler entry points are hidden from user code"):
        val compilerErrors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Item(id: Int)
def query = QueryCompiler.compile(from[Item])
"""
        )
        assert(compilerErrors.nonEmpty)
        assert(
            compilerErrors.exists(_.message.contains("QueryCompiler")),
            compilerErrors.map(_.message).mkString("\n---\n")
        )

        val removedAliasErrors = typeCheckErrors(
            """import sqala.static.dsl.*
case class Item(id: Int)
def query = sqala.static.compiler.compileQuery(from[Item])
"""
        )
        assert(removedAliasErrors.nonEmpty)

        val primaryKeyImplErrors = typeCheckErrors(
            """def useImpl = sqala.static.compiler.PrimaryKeyQueryCompiler.derivedImpl
"""
        )
        assert(
            primaryKeyImplErrors.exists(error =>
                error.message.contains("derivedImpl") &&
                    (error.message.contains("cannot be accessed") ||
                        error.message.contains("not accessible") ||
                        error.message.contains("is private"))
            ),
            primaryKeyImplErrors.map(_.message).mkString("\n---\n")
        )