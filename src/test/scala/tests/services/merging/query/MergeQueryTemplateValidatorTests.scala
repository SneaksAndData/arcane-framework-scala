package com.sneaksanddata.arcane.framework
package tests.services.merging.query

import services.merging.query.{MergeQueryTemplateValidator, MergeQueryValidationResult}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.io.Source

class MergeQueryTemplateValidatorTests extends AnyFlatSpec with Matchers:

  private def readResource(name: String): String =
    val source = Source.fromResource(name)
    try source.mkString
    finally source.close()

  private val validTemplate = readResource("custom_merge_template.sql.template")

  "validate" should "accept a syntactically valid MERGE template" in {
    MergeQueryTemplateValidator.validate(validTemplate) should equal(MergeQueryValidationResult.Valid)
  }

  it should "reject a template containing a DROP TABLE statement instead of MERGE" in {
    val result = MergeQueryTemplateValidator.validate("drop table {{sink}}")

    result shouldBe a[MergeQueryValidationResult.Invalid]
  }

  it should "reject a template containing a CREATE TABLE statement instead of MERGE" in {
    val result = MergeQueryTemplateValidator.validate("create table {{sink}} (id int)")

    result shouldBe a[MergeQueryValidationResult.Invalid]
  }

  it should "reject a template containing a TRUNCATE TABLE statement instead of MERGE" in {
    val result = MergeQueryTemplateValidator.validate("truncate table {{sink}}")

    result shouldBe a[MergeQueryValidationResult.Invalid]
  }

  it should "reject a template that renders to syntactically valid SQL which is not a MERGE statement" in {
    val result = MergeQueryTemplateValidator.validate("select * from {{sink}} where 1 = 1")

    result match
      case MergeQueryValidationResult.Invalid(reason) =>
        reason should include("MERGE")
      case other => fail(s"expected Invalid, got $other")
  }

  it should "reject a template referencing 'target_alias', which the real generator does not supply" in {
    // regression test: the validator's synthetic placeholders must exactly mirror
    // CustomTemplateMergeQueryGenerator's real variable set (sink/batch/sink_alias/batch_alias/source_alias/
    // sink_fields), or a template could pass validation yet fail to render for a real batch.
    val result =
      MergeQueryTemplateValidator.validate("merge into {{sink}} as {{target_alias}} using {{batch}} on 1 = 1")

    result match
      case MergeQueryValidationResult.Invalid(reason) =>
        reason should include("target_alias")
      case other => fail(s"expected Invalid, got $other")
  }

  it should "reject a template smuggling a second statement after the MERGE via a semicolon" in {
    val smuggledTemplate =
      s"""$validTemplate;
         |drop table {{sink}}""".stripMargin

    val result = MergeQueryTemplateValidator.validate(smuggledTemplate)

    result shouldBe a[MergeQueryValidationResult.Invalid]
  }

  it should "reject a syntactically broken template (missing WHEN MATCHED clause)" in {
    val brokenTemplate = "merge into {{sink}} as {{sink_alias}} using {{batch}} as src on 1 = 1"

    val result = MergeQueryTemplateValidator.validate(brokenTemplate)

    result match
      case MergeQueryValidationResult.Invalid(reason) => reason should not be empty
      case other                                      => fail(s"expected Invalid, got $other")
  }

  it should "reject a syntactically broken template with unbalanced parentheses" in {
    val brokenTemplate =
      "merge into {{sink}} as {{sink_alias}} using (select * from {{batch}} as src on 1 = 1 when matched then delete"

    val result = MergeQueryTemplateValidator.validate(brokenTemplate)

    result shouldBe a[MergeQueryValidationResult.Invalid]
  }

  it should "reject garbage text that is not SQL at all" in {
    val result = MergeQueryTemplateValidator.validate("this is not a sql statement at all")

    result shouldBe a[MergeQueryValidationResult.Invalid]
  }

  it should "reject a template referencing an unknown variable with a useful, non-throwing result" in {
    val result = MergeQueryTemplateValidator.validate("merge into {{nonexistent_variable}} as tgt using tgt on 1 = 1")

    result match
      case MergeQueryValidationResult.Invalid(reason) =>
        reason should include("nonexistent_variable")
      case other => fail(s"expected Invalid, got $other")
  }
