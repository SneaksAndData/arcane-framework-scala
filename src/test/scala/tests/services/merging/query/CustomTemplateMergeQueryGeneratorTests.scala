package com.sneaksanddata.arcane.framework
package tests.services.merging.query

import models.queries.{MergeQueryCommons, RenderedQuery}
import models.schemas.ArcaneType.StringType
import models.schemas.{ArcaneSchema, Field, MergeKeyField, VersionField}
import services.merging.query.CustomTemplateMergeQueryGenerator

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CustomTemplateMergeQueryGeneratorTests extends AnyFlatSpec with Matchers:

  private val schema: ArcaneSchema = Seq(
    Field("location", StringType),
    Field("product", StringType),
    Field("segment", StringType)
  )

  "CustomTemplateMergeQueryGenerator" should "substitute sink/batch/sink_alias and produce a RenderedQuery" in {
    val generator = CustomTemplateMergeQueryGenerator(
      "merge into {{sink}} as {{sink_alias}} using {{batch}}"
    )

    val result = generator("test.target_table", "test.staging_table", schema)

    result shouldBe a[RenderedQuery]
    result.query should equal(
      s"merge into test.target_table as ${MergeQueryCommons.TARGET_ALIAS} using test.staging_table"
    )
  }

  it should "resolve sink_fields from the batch schema's field names for plain substitution" in {
    val generator = CustomTemplateMergeQueryGenerator("insert ({{sink_fields}})")

    val result = generator("test.target_table", "test.staging_table", schema)

    result.query should equal("insert (location, product, segment)")
  }

  it should "resolve sink_fields from the batch schema's field names for the for-loop construct" in {
    val generator = CustomTemplateMergeQueryGenerator(
      """values ({{"src.$sink_field" for sink_field in sink_fields}})"""
    )

    val result = generator("test.target_table", "test.staging_table", schema)

    result.query should equal("values (src.location, src.product, src.segment)")
  }

  it should "resolve an empty sink_fields list for an empty schema" in {
    val generator = CustomTemplateMergeQueryGenerator(
      """insert ({{sink_fields}}) values ({{"src.$sink_field" for sink_field in sink_fields}})"""
    )

    val result = generator("test.target_table", "test.staging_table", ArcaneSchema.empty())

    result.query should equal("insert () values ()")
  }

  it should "exclude the synthetic MergeKeyField/VersionField columns from sink_fields" in {
    val schemaWithSyntheticColumns: ArcaneSchema = Seq(
      Field("location", StringType),
      Field("product", StringType),
      MergeKeyField,
      VersionField
    )
    val generator = CustomTemplateMergeQueryGenerator(
      """insert ({{sink_fields}}) values ({{"src.$sink_field" for sink_field in sink_fields}})"""
    )

    val result = generator("test.target_table", "test.staging_table", schemaWithSyntheticColumns)

    result.query should equal("insert (location, product) values (src.location, src.product)")
  }

  "empty" should "produce a blank RenderedQuery for watermark-only batches" in {
    CustomTemplateMergeQueryGenerator.empty should equal(RenderedQuery(""))
  }
