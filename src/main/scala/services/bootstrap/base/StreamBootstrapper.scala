package com.sneaksanddata.arcane.framework
package services.bootstrap.base

import zio.Task

trait StreamBootstrapper:
  /** Cleans up streaming staging tables left after previous run. This method is used to ensure that the staging tables
    * are cleaned up after the streaming job restart. .
    */
  def cleanupStagingTables: Task[Unit]

  /** Creates the target table.
    *
    * @return
    *   The result of the target table creation operation.
    */
  def createTargetTable: Task[Unit]

  /** Creates the backfill staging table.
    *
    * @return
    *   The result of the backfill staging table creation operation.
    */
  def createBackFillTable: Task[Unit]

  /** Cleans up backfill tables from previous backfills: shard staging tables and shard combine table. This is a
    * safeguard in case backfill process doesn't complete the cleanup or is interrupted midway.
    * @return
    */
  def cleanupOutdatedBackfill: Task[Unit]

  /** Checks if the sink has migrations required by current version applied. If STREAMCONTEXT__RUN_MODE=Migrate, skips
    * the check
    * @return
    */
  def checkMigrations: Task[Unit]

  /** Validates the custom merge-query template configured via `staging.queryGenerator.custom`, if any, fails fast
    * (before streaming starts) if it is not a syntactically valid, sanitized `MERGE` statement. A no-op when the
    * resolved query generator is the default one.
    * @return
    */
  def validateQueryGeneratorTemplate: Task[Unit]
