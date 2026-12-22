package com.sneaksanddata.arcane.framework
package tests.settings

import models.settings.iceberg.DefaultIcebergStagingSettings
import models.settings.staging.*

import org.scalatest.Inspectors.forAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.must.Matchers
import org.scalatest.matchers.should.Matchers.should
import upickle.default.*

class QueryGeneratorSettingsTests extends AnyFlatSpec with Matchers:

  private val testCases = List(
    (QueryGeneratorSetting(), """{}"""),
    (QueryGeneratorSetting(default = Some(DefaultQueryGeneratorSettings())), """{"default":{}}"""),
    (
      QueryGeneratorSetting(custom = Some(CustomQueryGeneratorSettings("merge into {{sink}} ..."))),
      """{"custom":{"template":"merge into {{sink}} ..."}}"""
    )
  )

  it should "serialize correctly" in {
    forAll(testCases) { (settings, expected) =>
      write(settings) should equal(expected)
    }
  }

  it should "deserialize correctly" in {
    forAll(testCases) { (settings, expected) =>
      read[QueryGeneratorSetting](expected) should equal(settings)
    }
  }

  it should "resolve to the default generator when neither default nor custom are configured" in {
    QueryGeneratorSetting().resolve should equal(DefaultQueryGenerator)
  }

  it should "resolve to the default generator when an explicit default block is configured" in {
    QueryGeneratorSetting(default = Some(DefaultQueryGeneratorSettings())).resolve should equal(DefaultQueryGenerator)
  }

  it should "resolve to a custom generator carrying the configured template" in {
    val template = "merge into {{sink}} using {{batch}} on ..."
    QueryGeneratorSetting(custom = Some(CustomQueryGeneratorSettings(template))).resolve should equal(
      CustomQueryGenerator(template)
    )
  }

  it should "prefer custom over default when both are configured" in {
    val template = "merge into {{sink}} ..."
    QueryGeneratorSetting(
      default = Some(DefaultQueryGeneratorSettings()),
      custom = Some(CustomQueryGeneratorSettings(template))
    ).resolve should equal(CustomQueryGenerator(template))
  }

  it should "default DefaultStagingSettings.queryGenerator to None for backward compatibility" in {
    val settings = DefaultStagingSettings(
      table = DefaultStagingTableSettings(
        maxRowsPerFile = Some(10000),
        stagingCatalogName = "demo",
        stagingSchemaName = "test",
        isUnifiedSchema = false
      ),
      icebergCatalog = DefaultIcebergStagingSettings(
        catalogProperties = Map.empty,
        namespace = "test",
        catalogUri = "http://localhost:20001/catalog",
        warehouse = "demo"
      )
    )

    settings.queryGenerator should equal(None)
  }

  it should "preserve an unset queryGenerator after merging with an empty override" in {
    val settings = DefaultStagingSettings(
      table = DefaultStagingTableSettings(
        maxRowsPerFile = Some(10000),
        stagingCatalogName = "demo",
        stagingSchemaName = "test",
        isUnifiedSchema = false
      ),
      icebergCatalog = DefaultIcebergStagingSettings(
        catalogProperties = Map.empty,
        namespace = "test",
        catalogUri = "http://localhost:20001/catalog",
        warehouse = "demo"
      )
    )

    val merged = settings.merge(Some(DefaultOverrideStagingSettings()))

    merged.queryGenerator should equal(None)
  }

  it should "apply a queryGenerator override on merge" in {
    val settings = DefaultStagingSettings(
      table = DefaultStagingTableSettings(
        maxRowsPerFile = Some(10000),
        stagingCatalogName = "demo",
        stagingSchemaName = "test",
        isUnifiedSchema = false
      ),
      icebergCatalog = DefaultIcebergStagingSettings(
        catalogProperties = Map.empty,
        namespace = "test",
        catalogUri = "http://localhost:20001/catalog",
        warehouse = "demo"
      )
    )

    val overrideSetting = QueryGeneratorSetting(custom = Some(CustomQueryGeneratorSettings("merge into {{sink}} ...")))
    val merged          = settings.merge(Some(DefaultOverrideStagingSettings(queryGenerator = Some(overrideSetting))))

    merged.queryGenerator should equal(Some(overrideSetting))
  }
