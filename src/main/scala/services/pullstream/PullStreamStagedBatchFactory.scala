package com.sneaksanddata.arcane.framework
package services.pullstream

import models.app.PluginStreamContext
import models.batches.{
  MergeableBatch,
  PullStreamChangeTrackingMergeBatch,
  PullStreamChangeTrackingWatermarkOnlyBatch,
  StagedVersionedBatch,
  TemplatedMergeBatch,
  TemplatedWatermarkOnlyBatch
}
import models.schemas.ArcaneSchema
import models.settings.EmptyTablePropertiesSettings
import models.settings.staging.{CustomQueryGenerator, DefaultQueryGenerator, ResolvedQueryGenerator}
import services.streaming.batching.StagedBatchFactory

import zio.{Task, ZIO, ZLayer}

/** Staged batch factory for the pull-stream plugin.
  *
  * Selects between the built-in, `InsertUpdateDeleteSource`-bound merge-query generation (the `DefaultQueryGenerator`
  * resolution, used when `staging.queryGenerator` is absent or resolves to `default`) and a user-supplied custom
  * merge-query template (the `CustomQueryGenerator` resolution, see `docs/delete_insert.md`), resolved once at
  * construction time from `PluginStreamContext.staging.queryGenerator`.
  *
  * @param queryGenerator
  *   the resolved merge-query generation strategy to use for every batch produced by this factory
  */
class PullStreamStagedBatchFactory(queryGenerator: ResolvedQueryGenerator) extends StagedBatchFactory:
  override type OutputBatch    = StagedVersionedBatch & MergeableBatch
  override type WatermarkBatch = StagedVersionedBatch & MergeableBatch

  override def createDataBatch(
      stagedTableName: String,
      targetTableName: String,
      batchSchema: ArcaneSchema
  ): Task[OutputBatch] =
    ZIO.succeed(queryGenerator match
      case DefaultQueryGenerator =>
        PullStreamChangeTrackingMergeBatch(
          stagedTableName,
          batchSchema,
          targetTableName,
          EmptyTablePropertiesSettings
        )
      case CustomQueryGenerator(template) =>
        TemplatedMergeBatch(stagedTableName, batchSchema, targetTableName, template))

  override def createWatermarkBatch(
      targetTableName: String,
      watermark: String
  ): Task[WatermarkBatch] =
    ZIO.succeed(queryGenerator match
      case DefaultQueryGenerator   => PullStreamChangeTrackingWatermarkOnlyBatch(targetTableName, watermark)
      case CustomQueryGenerator(_) => TemplatedWatermarkOnlyBatch(targetTableName, watermark))

object PullStreamStagedBatchFactory:
  val layer: ZLayer[PluginStreamContext, Nothing, PullStreamStagedBatchFactory] =
    ZLayer.fromZIO {
      for context <- ZIO.service[PluginStreamContext]
      yield new PullStreamStagedBatchFactory(
        context.staging.queryGenerator.map(_.resolve).getOrElse(DefaultQueryGenerator)
      )
    }
