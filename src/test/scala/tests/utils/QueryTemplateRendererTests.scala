package com.sneaksanddata.arcane.framework
package tests.utils

import exceptions.FatalStreamFailException
import utils.QueryTemplateRenderer

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.io.Source
import scala.util.Using

class QueryTemplateRendererTests extends AnyFlatSpec with Matchers:

  "render" should "substitute a single variable" in {
    QueryTemplateRenderer.render("select * from {{sink}}", Map("sink" -> "target_table"), Map.empty) should equal(
      "select * from target_table"
    )
  }

  it should "substitute multiple distinct variables" in {
    val template  = "merge into {{sink}} using {{batch}}"
    val variables = Map("sink" -> "target_table", "batch" -> "staging_table")

    QueryTemplateRenderer.render(template, variables, Map.empty) should equal(
      "merge into target_table using staging_table"
    )
  }

  it should "substitute the same variable every time it is used" in {
    val template  = "{{sink_alias}}.a = {{sink_alias}}.b"
    val variables = Map("sink_alias" -> "tgt")

    QueryTemplateRenderer.render(template, variables, Map.empty) should equal("tgt.a = tgt.b")
  }

  it should "expand a for-loop construct over an empty list to an empty string" in {
    val template = "insert ({{\"src.$sink_field\" for sink_field in sink_fields}})"
    QueryTemplateRenderer.render(template, Map.empty, Map("sink_fields" -> Seq.empty)) should equal("insert ()")
  }

  it should "expand a for-loop construct over a single-element list" in {
    val template = "values ({{\"src.$sink_field\" for sink_field in sink_fields}})"
    QueryTemplateRenderer.render(template, Map.empty, Map("sink_fields" -> Seq("col_a"))) should equal(
      "values (src.col_a)"
    )
  }

  it should "expand a for-loop construct over a multi-element list, joining with comma-space" in {
    val template = "values ({{\"src.$sink_field\" for sink_field in sink_fields}})"
    QueryTemplateRenderer.render(
      template,
      Map.empty,
      Map("sink_fields" -> Seq("col_a", "col_b", "col_c"))
    ) should equal("values (src.col_a, src.col_b, src.col_c)")
  }

  it should "reproduce the exact for-loop example from docs/delete_insert.md" in {
    val rendered = QueryTemplateRenderer.render(
      """{{"src.$sink_field" for sink_field in sink_fields}}""",
      Map.empty,
      Map("sink_fields" -> Seq("col_a", "col_b"))
    )

    rendered should equal("src.col_a, src.col_b")
  }

  it should "render a combined template mixing plain variables and a for-loop, matching docs/delete_insert.md" in {
    val template = Using(Source.fromURL(getClass.getResource("/custom_merge_template.sql.template"))) {
      _.getLines().mkString("\n")
    }.get

    val variables = Map(
      "sink"        -> "target_table",
      "batch"       -> "staging_table",
      "sink_alias"  -> "tgt",
      "sink_fields" -> "location, product, segment"
    )
    val lists = Map("sink_fields" -> Seq("location", "product", "segment"))

    val rendered = QueryTemplateRenderer.render(template, variables, lists)

    val expected = Using(Source.fromURL(getClass.getResource("/custom_merge_template_expected.sql"))) {
      _.getLines().mkString("\n")
    }.get

    rendered should equal(expected)
  }

  it should "fail with a clear error when referencing an unknown variable" in {
    val exception = intercept[FatalStreamFailException] {
      QueryTemplateRenderer.render("select * from {{unknown_var}}", Map("sink" -> "target_table"), Map.empty)
    }

    exception.getMessage should include("unknown_var")
  }

  it should "fail with a clear error when a for-loop references an unknown list" in {
    val exception = intercept[FatalStreamFailException] {
      QueryTemplateRenderer.render(
        """{{"src.$x" for x in unknown_list}}""",
        Map.empty,
        Map("sink_fields" -> Seq("col_a"))
      )
    }

    exception.getMessage should include("unknown_list")
  }

  it should "fail with a clear error on a malformed for-expression (missing 'in' clause)" in {
    val exception = intercept[FatalStreamFailException] {
      QueryTemplateRenderer.render(
        """{{"src.$x" for x}}""",
        Map.empty,
        Map("sink_fields" -> Seq("col_a"))
      )
    }

    exception.getMessage should include("Malformed")
  }

  it should "fail with a clear error on a malformed tag (not a variable nor a for-expression)" in {
    val exception = intercept[FatalStreamFailException] {
      QueryTemplateRenderer.render("{{sink + batch}}", Map("sink" -> "a", "batch" -> "b"), Map.empty)
    }

    exception.getMessage should include("Malformed")
  }

  it should "fail with a clear error on a nested {{...}} tag" in {
    val exception = intercept[FatalStreamFailException] {
      QueryTemplateRenderer.render("{{ {{sink}} }}", Map("sink" -> "target_table"), Map.empty)
    }

    exception.getMessage should include("Malformed")
  }
