package com.sneaksanddata.arcane.framework
package models.settings.staging

import models.settings.Mergeable
import models.settings.iceberg.{DefaultIcebergStagingSettings, IcebergCatalogSettings, OverrideIcebergCatalogSettings}

import upickle.ReadWriter

/** Staging configuration
  */
trait StagingSettings extends Mergeable:
  /** Settings for staging tables management
    */
  val table: StagingTableSettings

  /** Iceberg REST Catalog configuration for staging tables
    */
  val icebergCatalog: IcebergCatalogSettings

  /** Selects the merge-query generation strategy used for staging batches.
    *
    * The default generator (used when this is `None`, or when configured with an explicit `default: {}` block) is the
    * one bound to `InsertUpdateDeleteSource` (merge-key + version field) semantics: absent config reproduces that
    * behavior unchanged. Set `custom` to render merge queries from a user-supplied template instead.
    */
  val queryGenerator: Option[QueryGeneratorSetting] = None

case class DefaultStagingSettings(
    override val table: DefaultStagingTableSettings,
    override val icebergCatalog: DefaultIcebergStagingSettings,
    override val queryGenerator: Option[QueryGeneratorSetting] = None
) extends StagingSettings,
      Mergeable derives ReadWriter:

  override type MergeableFrom = OverrideStagingSettings
  override type MergeResult   = DefaultStagingSettings

  override def merge(overrides: Option[MergeableFrom]): MergeResult =
    DefaultStagingSettings(
      table = this.table.merge(overrides.flatMap(_.table)),
      icebergCatalog = this.icebergCatalog.merge(overrides.flatMap(_.icebergCatalog)),
      queryGenerator = overrides.flatMap(_.queryGenerator).orElse(this.queryGenerator)
    )
