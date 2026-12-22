package com.sneaksanddata.arcane.framework
package tests.services.pullstream

import models.batches.{
  PullStreamChangeTrackingMergeBatch,
  PullStreamChangeTrackingWatermarkOnlyBatch,
  TemplatedMergeBatch,
  TemplatedWatermarkOnlyBatch
}
import models.queries.RenderedQuery
import models.schemas.ArcaneType.StringType
import models.schemas.{ArcaneSchema, Field, MergeKeyField, VersionField}
import models.settings.staging.{CustomQueryGenerator, DefaultQueryGenerator}
import services.pullstream.PullStreamStagedBatchFactory

import zio.test.{Spec, TestEnvironment, ZIOSpecDefault, assertTrue}
import zio.Scope

/** Pure unit coverage for `PullStreamStagedBatchFactory`'s generator selection (Stage 5 of `docs/delete_insert.md`): no
  * docker-backed services are required since the factory only pattern-matches a pre-resolved `ResolvedQueryGenerator`
  * and delegates batch construction to already-tested batch classes.
  */
object PullStreamStagedBatchFactoryTests extends ZIOSpecDefault:

  // mirrors the schema InsertUpdateDeleteSource produces: business fields plus the unconditionally injected
  // surrogate merge-key/version columns.
  private val batchSchema: ArcaneSchema = ArcaneSchema(
    Seq(
      Field("location", StringType),
      Field("product", StringType),
      Field("segment", StringType),
      MergeKeyField,
      VersionField
    )
  )

  private val sapInventoryTemplate =
    """merge into {{sink}} as {{sink_alias}}
      |using (
      |    select *, 'insert' as type from {{batch}}
      |) as src
      |on {{sink_alias}}.location = src.location
      |when matched then delete
      |when not matched and src.type='insert'
      |    then insert ({{sink_fields}})
      |        values ({{"src.$sink_field" for sink_field in sink_fields}})
      |""".stripMargin

  override def spec: Spec[TestEnvironment & Scope, Any] = suite("PullStreamStagedBatchFactory")(
    suite("when queryGenerator is the default")(
      test("createDataBatch produces a PullStreamChangeTrackingMergeBatch with the pre-Stage-5 SQL") {
        for
          factory <- zio.ZIO.succeed(new PullStreamStagedBatchFactory(DefaultQueryGenerator))
          batch   <- factory.createDataBatch("test.staging_table", "test.target_table", batchSchema)
          expected = PullStreamChangeTrackingMergeBatch(
            "test.staging_table",
            batchSchema,
            "test.target_table",
            models.settings.EmptyTablePropertiesSettings
          )
          isExpectedType      = batch.isInstanceOf[PullStreamChangeTrackingMergeBatch]
          renderedSql: String = batch.batchQuery.query
          expectedSql: String = expected.batchQuery.query
        yield assertTrue(isExpectedType, renderedSql == expectedSql)
      },
      test("createWatermarkBatch produces a PullStreamChangeTrackingWatermarkOnlyBatch with the pre-Stage-5 SQL") {
        for
          factory <- zio.ZIO.succeed(new PullStreamStagedBatchFactory(DefaultQueryGenerator))
          batch   <- factory.createWatermarkBatch("test.target_table", "1234")
          expected            = PullStreamChangeTrackingWatermarkOnlyBatch("test.target_table", "1234")
          isExpectedType      = batch.isInstanceOf[PullStreamChangeTrackingWatermarkOnlyBatch]
          renderedSql: String = batch.batchQuery.query
          expectedSql: String = expected.batchQuery.query
        yield assertTrue(isExpectedType, renderedSql == expectedSql, batch.completedWatermarkValue.contains("1234"))
      }
    ),
    suite("when queryGenerator is absent (None.resolve equivalent)")(
      test("createDataBatch falls back to the default generator") {
        for
          factory <- zio.ZIO.succeed(
            new PullStreamStagedBatchFactory(
              Option
                .empty[models.settings.staging.QueryGeneratorSetting]
                .map(_.resolve)
                .getOrElse(DefaultQueryGenerator)
            )
          )
          batch <- factory.createDataBatch("test.staging_table", "test.target_table", batchSchema)
          isExpectedType = batch.isInstanceOf[PullStreamChangeTrackingMergeBatch]
        yield assertTrue(isExpectedType)
      }
    ),
    suite("when queryGenerator is custom")(
      test("createDataBatch produces a TemplatedMergeBatch whose rendered SQL reflects the template") {
        for
          factory <- zio.ZIO.succeed(new PullStreamStagedBatchFactory(CustomQueryGenerator(sapInventoryTemplate)))
          batch   <- factory.createDataBatch("test.staging_table", "test.target_table", batchSchema)
          isExpectedType      = batch.isInstanceOf[TemplatedMergeBatch]
          isRenderedQuery     = batch.batchQuery.isInstanceOf[RenderedQuery]
          renderedSql: String = batch.batchQuery.query
        yield assertTrue(
          isExpectedType,
          isRenderedQuery,
          renderedSql.contains("merge into test.target_table as t_o"),
          renderedSql.contains("using (\n    select *, 'insert' as type from test.staging_table\n)"),
          renderedSql.contains("insert (location, product, segment)"),
          renderedSql.contains("values (src.location, src.product, src.segment)")
        )
      },
      test("createDataBatch's sink_fields excludes the synthetic merge-key/version columns") {
        for
          factory <- zio.ZIO.succeed(
            new PullStreamStagedBatchFactory(CustomQueryGenerator("insert ({{sink_fields}})"))
          )
          batch <- factory.createDataBatch("test.staging_table", "test.target_table", batchSchema)
          renderedSql: String = batch.batchQuery.query
        yield assertTrue(
          renderedSql == "insert (location, product, segment)",
          !renderedSql.toLowerCase.contains(MergeKeyField.name.toLowerCase),
          !renderedSql.toLowerCase.contains(VersionField.name.toLowerCase)
        )
      },
      test("createWatermarkBatch produces a TemplatedWatermarkOnlyBatch carrying the watermark value") {
        for
          factory <- zio.ZIO.succeed(new PullStreamStagedBatchFactory(CustomQueryGenerator(sapInventoryTemplate)))
          batch   <- factory.createWatermarkBatch("test.target_table", "5678")
          isExpectedType     = batch.isInstanceOf[TemplatedWatermarkOnlyBatch]
          renderedSqlIsEmpty = batch.batchQuery.query.isEmpty
        yield assertTrue(isExpectedType, renderedSqlIsEmpty, batch.completedWatermarkValue.contains("5678"))
      }
    )
  )
