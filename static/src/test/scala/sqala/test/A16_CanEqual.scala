package sqala.test

import scala.language.strictEquality

class A16_CanEqual extends munit.FunSuite:
    test("CanEqual given does not conflict with standard equality"):
        assert(1 == 1)
        assert(1L == 1L)
        assert(Option(1) == Option(1))
        assert(Option(1L) == Option(1L))
        assert(Some(1) == Some(1))
        assert("a" == "a")
        assert((1, "a") == (1, "a"))
        assert(List(1) == List(1))