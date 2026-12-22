package com.sneaksanddata.arcane.framework
package models.settings.staging

import models.settings.CompositeSetting

import upickle.default.*

/** Resolved choice of merge-query generation strategy for staging batches.
  *
  * This is the runtime-facing ADT produced by resolving [[QueryGeneratorSetting]]; it is what the rest of the framework
  * (merge-query generators, batch factories) pattern-matches on.
  */
sealed trait ResolvedQueryGenerator

/** Use the built-in merge-query generator.
  *
  * This is the generator bound to `InsertUpdateDeleteSource` (merge-key + version field) semantics: it builds a single
  * `MERGE` statement keyed on a surrogate merge key, with `WHEN MATCHED` update/delete and `WHEN NOT MATCHED` insert
  * segments derived from the batch schema. Absent `queryGenerator` configuration resolves here, reproducing today's
  * behavior unchanged.
  */
case object DefaultQueryGenerator extends ResolvedQueryGenerator

/** Use a custom, user-supplied merge-query template.
  *
  * @param template
  *   the raw template text to render for each batch.
  */
case class CustomQueryGenerator(template: String) extends ResolvedQueryGenerator

/** Explicit opt-in marker for the default query generator.
  *
  * Serializes to an empty object (`{}`) in the `queryGenerator.default` YAML/JSON block. Its presence is purely
  * informational: both an omitted `queryGenerator` and an explicit `default: {}` resolve to the same
  * [[DefaultQueryGenerator]].
  */
case class DefaultQueryGeneratorSettings() derives ReadWriter

/** A custom merge-query template supplied via the `queryGenerator.custom` configuration block.
  *
  * @param template
  *   the raw template text, rendered per-batch by the custom template merge-query generator.
  */
case class CustomQueryGeneratorSettings(template: String) derives ReadWriter

/** Settings for selecting the merge-query generation strategy used for staging batches.
  *
  * At most one of `default`/`custom` is expected to be set at a time. Unlike other composite settings in this package
  * (e.g. `FieldSelectorSetting`), having neither set is a valid, common configuration: it means the entire
  * `queryGenerator` block was omitted, in which case [[resolve]] falls back to [[DefaultQueryGenerator]] instead of
  * failing.
  *
  * @param default
  *   explicit opt-in to the built-in query generator
  * @param custom
  *   a custom merge-query template to use instead of the built-in generator
  */
case class QueryGeneratorSetting(
    default: Option[DefaultQueryGeneratorSettings] = None,
    custom: Option[CustomQueryGeneratorSettings] = None
) extends CompositeSetting[ResolvedQueryGenerator] derives ReadWriter:
  override def resolve: ResolvedQueryGenerator = custom
    .map(c => CustomQueryGenerator(c.template))
    .getOrElse(DefaultQueryGenerator)
