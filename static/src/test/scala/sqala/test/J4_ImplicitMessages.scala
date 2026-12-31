package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.table.*

/**
 * implicitNotFound messages of the JSON conversion type classes.
 * Every summon targets a type with no given instance, so the compiler
 * must surface the trait's own annotation message.
 */
class J4_ImplicitMessages extends munit.FunSuite:
    private def check(errors: String, msg: String): Unit =
        assert(errors.contains(msg), s"expected message: $msg")

    test("AsJsonObject reports its conversion message"):
        check(compileErrors("summon[sqala.static.dsl.AsJsonObject[Thread]]"), "This value cannot be converted to a JSON object member.")

    test("Json array conversions report their messages"):
        check(compileErrors("summon[sqala.static.dsl.AsJsonArray[Thread]]"), "This value cannot be converted to a JSON array.")
        check(compileErrors("summon[sqala.static.dsl.AsJsonArrayItem[Thread]]"), "This value cannot be converted to a JSON array element.")

    test("AsJsonPassing reports its conversion message"):
        check(compileErrors("summon[sqala.static.dsl.AsJsonPassing[Thread]]"), "This value cannot be converted to a JSON passing argument.")