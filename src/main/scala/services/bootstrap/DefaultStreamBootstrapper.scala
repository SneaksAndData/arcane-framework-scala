package com.sneaksanddata.arcane.framework
package services.bootstrap

import exceptions.FatalStreamFailException
import logging.ZIOLogAnnotations.{zlog, zlogWarning}
import migrations.base.CurrentMigration
import models.MetadataKeys
import models.app.{PluginStreamContext, StreamDocumentation}
import models.ddl.CreateTableRequest
import models.settings.backfill.BackfillBehavior.Overwrite
import models.settings.sink.SinkSettings
import models.settings.staging.{CustomQueryGenerator, DefaultQueryGenerator, StagingSettings}
import services.base.StreamingSource
import services.bootstrap.base.StreamBootstrapper
import services.iceberg.base.{SinkEntityManager, SinkPropertyManager, StagingEntityManager}
import services.iceberg.{given_Conversion_ArcaneSchema_Schema, given_Conversion_Schema_ArcaneSchema}
import services.merging.query.{MergeQueryTemplateValidator, MergeQueryValidationResult}
import services.migration.MigrationService
import services.naming.NameGenerator

import zio.{Task, ZIO, ZLayer}

class DefaultStreamBootstrapper(
    stagingEntityManager: StagingEntityManager,
    sinkEntityManager: SinkEntityManager,
    sinkPropertyManager: SinkPropertyManager,
    migrationService: MigrationService,
    streamingSource: StreamingSource,
    nameGenerator: NameGenerator,
    stagingSettings: StagingSettings,
    sinkSettings: SinkSettings,
    isOverwriting: Boolean,
    isMigrating: Boolean,
    documentation: StreamDocumentation
) extends StreamBootstrapper:
  override def cleanupStagingTables: Task[Unit] = for
    prefix <- nameGenerator.getStagingTablePrefix
    _      <- zlog("Looking for staging tables from previous run, using prefix %s", prefix)
    _      <- stagingEntityManager.deleteTables(prefix)
  yield ()

  override def cleanupOutdatedBackfill: Task[Unit] = for _ <- ZIO.unless(isOverwriting) {
      for
        _      <- zlog("Looking for outdated backfill tables")
        prefix <- nameGenerator.getBackfillTablesPrefix.map(v => s"${v}__")
        _      <- stagingEntityManager.deleteTables(prefix)
        _      <- streamingSource.deleteShards(prefix)
      yield ()
    }
  yield ()

  override def createBackFillTable: Task[Unit] =
    for _ <- ZIO.when(isOverwriting) {
        for
          schema    <- streamingSource.getSchema
          tableName <- nameGenerator.getBackfillTableName
          _         <- zlog("Creating backfill table %s", tableName)
          _ <- stagingEntityManager.createTable(
            CreateTableRequest(
              name = tableName,
              schema = schema,
              replace = false
            )
          )
        yield ()
      }
    yield ()

  override def createTargetTable: Task[Unit] = for
    schema         <- streamingSource.getSchema
    targetFullName <- nameGenerator.getTargetTableFullName
    targetName     <- nameGenerator.getTargetTableName
    _              <- zlog("Creating target table %s", targetFullName)
    _ <- sinkEntityManager.createTable(
      CreateTableRequest(
        name = targetName,
        schema = schema,
        partitionSpec = None,
        replace = false,
        sortOrder = sinkSettings.targetTableProperties.getSortOder(schema),
        parquetBloomFilterFields = Seq.empty,
        properties = Map(
          MetadataKeys.getFrameworkKey(MetadataKeys.migrationKey) -> CurrentMigration.toString,
          "comment"                                               -> documentation.asComment
        )
        // TODO: https://github.com/SneaksAndData/arcane-framework-scala/issues/307
      )
    )
    _ <- checkMigrations
    // pre-migrate sources with unified schema and skip migration of each staged batch
    _ <- ZIO.when(!isMigrating && stagingSettings.table.isUnifiedSchema) {
      for
        targetSchema <- sinkPropertyManager.getTableSchema(targetName)
        // note that if a table was not created by Arcane, this will lead to merge failure later on, as we assume target schema has MergeKeyField
        // in case when a target was not created by Arcane, it should be dropped and re-created by the bootstrapper
        _ <- sinkEntityManager.migrateSchema(targetSchema, schema, targetName)
      yield ()
    }
  yield ()

  override def checkMigrations: Task[Unit] =
    if isMigrating then ZIO.unit
    else
      for
        sinkMigration <- migrationService.getSinkMigration
        _ <- ZIO.unless(sinkMigration.exists(migrationService.isCurrent))(
          ZIO.fail(
            FatalStreamFailException(
              "Sink has missing or unapplied migrations. Please run the app with `STREAMCONTEXT__RUNMODE=Migrate` before attempting a restart."
            )
          )
        )
      yield ()

  override def validateQueryGeneratorTemplate: Task[Unit] =
    stagingSettings.queryGenerator.map(_.resolve).getOrElse(DefaultQueryGenerator) match
      case DefaultQueryGenerator => ZIO.unit
      case CustomQueryGenerator(template) =>
        MergeQueryTemplateValidator.validate(template) match
          case MergeQueryValidationResult.Valid => zlog("Custom merge-query template passed validation")
          case MergeQueryValidationResult.Invalid(reason) =>
            zlogWarning("Custom merge-query template failed validation: %s", reason) *>
              ZIO.fail(FatalStreamFailException(s"Invalid staging.queryGenerator.custom.template: $reason"))

object DefaultStreamBootstrapper:
  val layer = ZLayer {
    for
      context              <- ZIO.service[PluginStreamContext]
      stagingEntityManager <- ZIO.service[StagingEntityManager]
      sinkEntityManager    <- ZIO.service[SinkEntityManager]
      sinkPropertyManager  <- ZIO.service[SinkPropertyManager]
      migrationService     <- ZIO.service[MigrationService]
      streamingSource      <- ZIO.service[StreamingSource]
      isBackfilling        <- context.isBackfilling.orElseSucceed(false)
      nameGenerator        <- ZIO.service[NameGenerator]
      documentation        <- StreamDocumentation.fromEnvironment
      isMigrating          <- context.isMigrating
    yield new DefaultStreamBootstrapper(
      stagingEntityManager = stagingEntityManager,
      sinkEntityManager = sinkEntityManager,
      sinkPropertyManager = sinkPropertyManager,
      migrationService = migrationService,
      streamingSource = streamingSource,
      nameGenerator = nameGenerator,
      stagingSettings = context.staging,
      sinkSettings = context.sink,
      isOverwriting = isBackfilling && context.streamMode.backfill.backfillBehavior == Overwrite,
      isMigrating = isMigrating,
      documentation = documentation
    )
  }
