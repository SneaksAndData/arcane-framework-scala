package com.sneaksanddata.arcane.framework
package tests.mssql

import models.batches.SqlServerChangeTrackingMergeBatch
import models.schemas.*
import models.schemas.ArcaneType.*
import models.settings.*
import models.settings.mssql.MsSqlServerDatabaseSourceSettings
import models.settings.sources.modification.{
  ExcludeFieldSelector,
  ExcludeFieldSelectorImpl,
  FrozenSurrogateTimestamp,
  IncludeFieldSelector,
  IncludeFieldSelectorImpl
}
import services.iceberg.given_Conversion_ArcaneSchema_Schema
import services.iceberg.{IcebergCatalogFactory, IcebergS3CatalogWriter, IcebergStagingEntityManager}
import services.merging.JdbcMergeServiceClient
import services.metrics.DeclaredMetrics
import services.mssql.QueryProvider
import services.mssql.QueryProvider.getBackfillQuery
import services.mssql.base.MsSqlStreamingSource
import services.mssql.query.ResultSetIterator
import services.mssql.versioning.MsSqlWatermark
import services.naming.DefaultNameGenerator
import tests.mssql.util.MsSqlTestServices
import tests.mssql.util.MsSqlTestServices.*
import tests.shared.{
  IcebergCatalogInfo,
  IcebergUtil,
  TestDynamicSinkSettings,
  TestJdbcMergeServiceClientSettings,
  TestSinkSettings,
  TestStagingSettings,
  TestTrinoConnection
}
import utils.HashUtils

import org.scalatest.*
import org.scalatest.matchers.should.Matchers.*
import zio.stream.ZStream
import zio.test.*
import zio.test.Assertion.{equalTo, fails, hasMessage}
import zio.test.TestAspect.timeout
import zio.{Scope, Task, ZIO}

import java.sql.Connection
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.time.*
import scala.List
import scala.language.postfixOps

object MsSqlStreamingSourceTests extends ZIOSpecDefault:
  private implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global

  private val fieldString =
    "(x int not null, y int, z DECIMAL(30, 6), a VARBINARY(MAX), b DATETIME, [c/d] int, e real)"
  private val pkString                     = "primary key(x)"
  private val formatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")

  def insertData(con: Connection, tableName: String): Task[Unit] =
    for
      _ <- ZIO.acquireReleaseWith(ZIO.attempt(con.createStatement()))(statement =>
        ZIO.attemptBlocking(statement.close()).orDie
      ) { statement =>
        ZIO.foreach(1 to 10) { index =>
          val insertCmd =
            s"use arcane; insert into dbo.$tableName values($index, ${index + 1}, null, CAST(123456 AS VARBINARY(MAX)), '2023-10-01 12:34:56', 0, 0)"
          ZIO.attemptBlocking(statement.execute(insertCmd))
        }
      }
      _ <- ZIO.acquireReleaseWith(ZIO.attempt(con.createStatement()))(statement =>
        ZIO.attemptBlocking(statement.close()).orDie
      ) { statement =>
        ZIO.foreach(1 to 10) { index =>
          val updateCmd =
            s"use arcane; insert into dbo.$tableName values(${index * 1000}, ${index * 1000 + 1}, ${index * 1000 + 2}, CAST(123456 AS VARBINARY(MAX)), '2023-10-01 12:34:56', 0, 0)"
          ZIO.attemptBlocking(statement.execute(updateCmd))
        }
      }
    yield ()

  def updateData(con: Connection, tableName: String): Task[Unit] =
    for _ <- ZIO.acquireReleaseWith(ZIO.attempt(con.createStatement()))(statement =>
        ZIO.attemptBlocking(statement.close()).orDie
      ) { statement =>
        ZIO.foreach(1 to 10) { index =>
          val updateCmd =
            s"use arcane; update dbo.$tableName set y = ${index * scala.util.Random.nextInt()};"
          ZIO.attemptBlocking(statement.execute(updateCmd))
        }
      }
    yield ()

  def deleteData(connection: Connection, primaryKeys: Seq[Int], tableName: String): ZIO[Any, Throwable, Unit] =
    ZIO.scoped {
      for
        statement <- ZIO.attempt(connection.prepareStatement(s"use arcane; delete from dbo.$tableName where x = ?"))
        _ <- ZIO.foreachDiscard(primaryKeys) { number =>
          ZIO.attempt {
            statement.setInt(1, number)
            statement.executeUpdate()
          }
        }
      yield ()
    }

  private val nameGenerator =
    new DefaultNameGenerator(
      sinkSettings = TestSinkSettings,
      backfillId = "",
      streamId = "mssql_reader_tests"
    )

  override def spec: Spec[TestEnvironment & Scope, Any] = suite("MsSqlStreamingSourceTests")(
    test("QueryProvider generates columns query") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection => ZIO.attemptBlocking(createTable("columns_query_test", connection, fieldString, pkString))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "columns_query_test"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        query <- QueryProvider.getColumnSummariesQuery(
          streamingSource.connectionSettings.schemaName,
          streamingSource.connectionSettings.tableName,
          streamingSource.catalog
        )
      yield assertTrue(query.contains("case when kcu.CONSTRAINT_NAME is not null then 1 else 0 end as IsPrimaryKey"))
    },
    test("QueryProvider generates schema query") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection => ZIO.attemptBlocking(createTable("schema_query_test", connection, fieldString, pkString))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "schema_query_test"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        query <- QueryProvider.getSchemaQuery("dbo", "schema_query_test", "arcane", streamingSource.columnSummaries)
      yield assertTrue(query.contains("ct.SYS_CHANGE_VERSION"))
    },
    test("QueryProvider generates time-based query") {
      for
        currentTime <- ZIO.succeed(OffsetDateTime.ofInstant(Instant.now().minus(Duration.ofHours(-1)), ZoneOffset.UTC))
        query       <- ZIO.succeed(QueryProvider.getVersionFromTimestampQuery(currentTime, formatter))
        formatted   <- ZIO.succeed(formatter.format(currentTime))
      yield assertTrue(
        query.contains("SELECT MIN(commit_ts)") && query.contains(s"WHERE commit_time >= '$formatted'")
      )
    },
    test("QueryProvider generates backfill query") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection => ZIO.attemptBlocking(createTable("backfill_query", connection, fieldString, pkString))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "backfill_query"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        expected <- ZIO.succeed("""SELECT
            |tq.[x],
            |CAST(0 as BIGINT) as SYS_CHANGE_VERSION,
            |'I' as SYS_CHANGE_OPERATION,
            |tq.[y],
            |tq.[z],
            |tq.[a],
            |tq.[b],
            |tq.[c/d],
            |tq.[e],
            |CAST(0 as bigint) AS 'ChangeTrackingVersion'
            |FROM [arcane].[dbo].[backfill_query] tq""".stripMargin)
        summaries <- streamingSource.getFilteredSummaries
        query     <- QueryProvider.getBackfillQuery("arcane", "dbo", "backfill_query", summaries)
      yield assertTrue(query == expected)
    },
    test("QueryProvider handles field selection rule") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection => ZIO.attemptBlocking(createTable("field_selection_rule", connection, fieldString, pkString))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "field_selection_rule"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq(
              IncludeFieldSelectorImpl(include =
                IncludeFieldSelector(
                  fields = Set("x", "y", "e")
                )
              )
            )
          )
        expected <- ZIO.succeed("""SELECT
              |tq.[x],
              |CAST(0 as BIGINT) as SYS_CHANGE_VERSION,
              |'I' as SYS_CHANGE_OPERATION,
              |tq.[y],
              |tq.[e],
              |CAST(0 as bigint) AS 'ChangeTrackingVersion'
              |FROM [arcane].[dbo].[field_selection_rule] tq""".stripMargin)
        summaries <- streamingSource.getFilteredSummaries
        query     <- QueryProvider.getBackfillQuery("arcane", "dbo", "field_selection_rule", summaries)
      yield assertTrue(query == expected)
    },
    test("MsSqlStreamingSource extracts schema columns from the database") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection => ZIO.attemptBlocking(createTable("extracts_schema_columns", connection, fieldString, pkString))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "extracts_schema_columns"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        expected <- ZIO.succeed(
          List(
            IndexedField("x", IntType, 0),
            IndexedField("SYS_CHANGE_VERSION", LongType, 1),
            IndexedField("SYS_CHANGE_OPERATION", StringType, 2),
            IndexedField("y", IntType, 3),
            IndexedField("z", BigDecimalType(30, 6), 4),
            IndexedField("a", ByteArrayType, 5),
            IndexedField("b", TimestampType, 6),
            IndexedField("cd", IntType, 7),
            IndexedField("e", FloatType, 8),
            IndexedMergeKeyField(10),
            IndexedField(VersionField.name, LongType, 11)
          )
        )
        schema <- streamingSource.getSchema
      yield zio.test.assert(expected)(equalTo(schema.collect { case f: ArcaneSchemaField =>
        f
      }))
    },
    test("MsSqlStreamingSource returns correct number of rows on a shard stream") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("backfill_rows", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "backfill_rows"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "backfill_rows"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )

        summaries <- streamingSource.getFilteredSummaries
        rows <- ZStream.fromZIO(streamingSource.createShardStream("backfill_rows", summaries)).flatMap(_._1).runCollect
      yield assertTrue(rows.size == 20)
    },
    test("MsSqlStreamingSource adds required merge key and version fields") {
      val testTableName    = "surrogate_merge_key"
      val primaryKeyValue1 = "string-key-1"
      val primaryKeyValue2 = "string-key-2"

      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie) {
          connection =>
            ZIO.attemptBlocking {
              createTable(
                testTableName,
                connection,
                "(id1 varchar(128) not null, id2 varchar(128) not null, value int)",
                "primary key(id1, id2)"
              )
              val statement = connection.createStatement()
              try
                statement.executeUpdate(
                  s"use arcane; insert into dbo.$testTableName values('$primaryKeyValue1', '$primaryKeyValue2', 1)"
                )
              finally statement.close()
            }
        }
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = testTableName
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        schema    <- streamingSource.getSchema
        summaries <- streamingSource.getFilteredSummaries
        rows <- ZStream
          .fromZIO(streamingSource.createShardStream(testTableName, summaries))
          .flatMap(_._1)
          .runCollect
        mergeKey         = rows.head.find(_.name == MergeKeyField.name).map(_.value)
        arcaneVersion    = rows.head.find(_.name == VersionField.name).map(_.value)
        expectedMergeKey = HashUtils.murmur3(s"$primaryKeyValue1#$primaryKeyValue2")
      yield assertTrue(
        schema.exists {
          case _: IndexedMergeKeyField => true
          case _                       => false
        },
        schema.exists(_.name == VersionField.name),
        !schema.exists(_.name == "ChangeTrackingVersion"),
        mergeKey.contains(expectedMergeKey),
        arcaneVersion.contains(0L),
        !rows.head.exists(_.name == "ChangeTrackingVersion")
      )
    },
    test("MsSqlStreamingSource adds the configured load timestamp to its schema and rows") {
      val testTableName  = "load_timestamp"
      val fixedTimestamp = LocalDateTime.of(2026, 9, 4, 12, 30).atOffset(ZoneOffset.UTC)

      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable(testTableName, connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, testTableName))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = testTableName
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq(FrozenSurrogateTimestamp(fixedTimestamp))
          )
        schema    <- streamingSource.getSchema
        summaries <- streamingSource.getFilteredSummaries
        rows <- ZStream
          .fromZIO(streamingSource.createShardStream(testTableName, summaries))
          .flatMap(_._1)
          .runCollect
      yield assertTrue(
        schema.exists(field =>
          field.name == LoadTimestampField.name && field.fieldType == LoadTimestampField.fieldType
        ),
        rows.nonEmpty,
        rows.forall(
          _.find(_.name == LoadTimestampField.name).exists(cell =>
            cell.Type == LoadTimestampField.fieldType && cell.value == fixedTimestamp.toLocalDateTime
          )
        )
      )
    },
    test("MsSqlStreamingSource returns correct number of columns on a shard stream") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("backfill_columns", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "backfill_columns"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "backfill_columns"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )

        summaries <- streamingSource.getFilteredSummaries
        rows <- ZStream
          .fromZIO(streamingSource.createShardStream("backfill_columns", summaries))
          .flatMap(_._1)
          .runCollect
      yield assertTrue(rows.head.size == 11)
    },
    test("MsSqlStreamingSource returns correct number of columns on a shard stream with filter") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("backfill_columns_filtered", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "backfill_columns_filtered"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "backfill_columns_filtered"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq(
              IncludeFieldSelectorImpl(include =
                IncludeFieldSelector(
                  fields = Set("x", "a", "b")
                )
              )
            )
          )
        expected <- ZIO.succeed(
          List(
            "x",
            "SYS_CHANGE_VERSION",
            "SYS_CHANGE_OPERATION",
            "a",
            "b",
            MergeKeyField.name,
            VersionField.name
          )
        )

        summaries <- streamingSource.getFilteredSummaries
        rows <- ZStream
          .fromZIO(streamingSource.createShardStream("backfill_columns_filtered", summaries))
          .flatMap(_._1)
          .runCollect
      yield zio.test.assert(rows.head.map(_.name))(equalTo(expected))
    },
    test("MsSqlStreamingSource returns correct number of rows on getChanges") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("get_changes_rows", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "get_changes_rows"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "get_changes_rows"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        rows <- streamingSource
          .getChanges(
            MsSqlWatermark.epoch,
            MsSqlWatermark(
              version = Long.MaxValue.toString,
              timestamp = OffsetDateTime.ofInstant(Instant.now().plus(Duration.ofDays(365)), ZoneOffset.UTC)
            )
          )
          .flatMap(_._1)
          .runCollect
      yield assertTrue(rows.size == 20)
    },
    test("MsSqlStreamingSource returns correct number of rows on getChanges with filter") {
      for
        expected <- ZIO.succeed(
          List(
            "x",
            "SYS_CHANGE_VERSION",
            "SYS_CHANGE_OPERATION",
            "a",
            MergeKeyField.name,
            VersionField.name
          )
        )
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("get_changes_rows_filtered", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "get_changes_rows_filtered"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "get_changes_rows_filtered"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq(
              IncludeFieldSelectorImpl(include =
                IncludeFieldSelector(
                  fields = Set("x", "a")
                )
              )
            )
          )
        rows <- streamingSource
          .getChanges(
            MsSqlWatermark.epoch,
            MsSqlWatermark(
              version = Long.MaxValue.toString,
              timestamp = OffsetDateTime.ofInstant(Instant.now().plus(Duration.ofDays(365)), ZoneOffset.UTC)
            )
          )
          .flatMap(_._1)
          .runCollect
      yield zio.test.assert(rows.head.map(_.name))(equalTo(expected))
    },
    test("MsSqlStreamingSource returns correct number of columns on getChanges") {
      for
        expected <- ZIO.succeed(
          List(
            "x",
            "SYS_CHANGE_VERSION",
            "SYS_CHANGE_OPERATION",
            "y",
            "z",
            "a",
            "b",
            "cd",
            "e",
            MergeKeyField.name,
            VersionField.name
          )
        )
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("get_changes_columns", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "get_changes_columns"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "get_changes_columns"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        rows <- streamingSource
          .getChanges(
            MsSqlWatermark.epoch,
            MsSqlWatermark(
              version = Long.MaxValue.toString,
              timestamp = OffsetDateTime.ofInstant(Instant.now().plus(Duration.ofDays(365)), ZoneOffset.UTC)
            )
          )
          .flatMap(_._1)
          .runCollect
      yield zio.test.assert(rows.head.map(_.name))(equalTo(expected))
    },
    test("MsSqlStreamingSource handles deletes") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("get_changes_deletes", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "get_changes_deletes"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "get_changes_deletes"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        nextTime     <- ZIO.succeed(OffsetDateTime.ofInstant(Instant.now(), ZoneOffset.UTC))
        startTime    <- ZIO.succeed(nextTime.minus(Duration.ofDays(1)))
        maybeVersion <- streamingSource.getVersion(QueryProvider.getVersionFromTimestampQuery(startTime, formatter))
        version      <- ZIO.getOrFail(maybeVersion)
        commitTime   <- streamingSource.getVersionCommitTime(version)
        rows <- streamingSource
          .getChanges(
            MsSqlWatermark.fromChangeTrackingVersion(version, commitTime),
            MsSqlWatermark.fromChangeTrackingVersion(Long.MaxValue, commitTime.plusDays(365))
          )
          .runCollect
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection => deleteData(connection, Seq(2), "get_changes_deletes")
        )

        rowsAfterDelete <- streamingSource
          .getChanges(
            MsSqlWatermark.fromChangeTrackingVersion(version, nextTime),
            MsSqlWatermark.fromChangeTrackingVersion(Long.MaxValue, nextTime.plusDays(365))
          )
          .flatMap(_._1)
          .runCollect
      yield assertTrue(
        rowsAfterDelete.exists(row => row.contains(DataCell("SYS_CHANGE_OPERATION", StringType, "D")))
      )
    },
    test("QueryProvider bounds the change capture range by SYS_CHANGE_VERSION") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection => ZIO.attemptBlocking(createTable("range_limit_query", connection, fieldString, pkString))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "range_limit_query"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        summaries <- streamingSource.getFilteredSummaries
        query <- QueryProvider.getChangesForVersionRangeQuery(
          "dbo",
          "range_limit_query",
          "arcane",
          5,
          42,
          summaries
        )
      yield assertTrue(
        // the upper bound has to filter the change table, not compare two substituted constants
        query.contains("WHERE ct.SYS_CHANGE_VERSION <= 42"),
        !query.contains("WHERE CAST(5 AS bigint) <= 42")
      )
    },
    test("MsSqlStreamingSource getChanges applies the change capture upper bound") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie)(
          connection =>
            ZIO
              .attemptBlocking(createTable("get_changes_range_limit", connection, fieldString, pkString))
              .flatMap(_ => insertData(connection, "get_changes_range_limit"))
        )
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "get_changes_range_limit"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        startWatermark = MsSqlWatermark.epoch
        unboundedWatermark = MsSqlWatermark(
          version = Long.MaxValue.toString,
          timestamp = OffsetDateTime.ofInstant(Instant.now().plus(Duration.ofDays(365)), ZoneOffset.UTC)
        )
        // insertData writes 20 rows, each insert bumping SYS_CHANGE_VERSION, so the full range returns all of them
        allRows <- streamingSource.getChanges(startWatermark, unboundedWatermark).flatMap(_._1).runCollect
        // resolve the version window the limit would pick for a range limit of 5
        limitedVersion <- streamingSource.getVersionInRange(startWatermark, unboundedWatermark, 5)
        limitedRows    <- streamingSource.getChanges(startWatermark, limitedVersion).flatMap(_._1).runCollect
        maxVersionInLimitedRows = limitedRows
          .flatMap(_.find(_.name == "SYS_CHANGE_VERSION"))
          .map(_.value.toString.toLong)
          .maxOption
      yield assertTrue(
        allRows.size == 20,
        // the bounded read must be a strict subset, not the whole changeset
        limitedRows.size < allRows.size,
        limitedRows.nonEmpty,
        maxVersionInLimitedRows.exists(_ <= limitedVersion.version.toLong)
      )
    },
    test("MsSqlStreamingSource deleteShards correctly filters matching tables minimizing LIKE wildcards impact") {
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie) {
          connection =>
            ZIO.attemptBlocking {
              val st = connection.createStatement()
              st.execute(
                "use arcane; drop table if exists dbo.[table1]; create table dbo.[table1] (x int primary key)"
              )
              st.execute(
                "use arcane; alter table dbo.[table1] enable change_tracking;"
              )
              st.execute(
                "use arcane; drop table if exists dbo.[backfill__s1__table1]; create table dbo.[backfill__s1__table1] (x int)"
              )
              st.execute(
                "use arcane; drop table if exists dbo.[backfill__s1__table2]; create table dbo.[backfill__s1__table2] (x int)"
              )
              st.execute(
                "use arcane; drop table if exists dbo.[backfill__s11__table1]; create table dbo.[backfill__s11__table1] (x int)"
              )
              st.execute(
                "use arcane; drop table if exists dbo.[backfill__s11__table2]; create table dbo.[backfill__s11__table2] (x int)"
              )
              st.close()
            }
        }
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = "table1"
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        _ <- streamingSource.deleteShards("backfill__s1__")
        remainingTables <- ZIO.acquireReleaseWith(getConnection)(connection =>
          ZIO.attemptBlocking(connection.close()).orDie
        ) { connection =>
          ZIO
            .attemptBlocking {
              val st = connection.createStatement()
              new ResultSetIterator(
                st.executeQuery(
                  QueryProvider.getFindMatchingTablesQuery("backfill__s1", "dbo")
                )
              )
            }
            .flatMap(iter =>
              ZIO.foldLeft(iter.to(Iterable))(List[String]())((agg, v) => ZIO.succeed(agg :+ v.head.value.toString))
            )
        }
      yield assertTrue(remainingTables == List("backfill__s11__table1", "backfill__s11__table2"))
    },
    test(
      "MsSqlStreamingSource getChanges populates arcane_version with row change version greater than base watermark"
    ) {
      val testTableName = "get_changes_version_advance"
      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie) {
          connection =>
            ZIO.attemptBlocking {
              createTable(testTableName, connection, fieldString, pkString)
              val st = connection.createStatement()
              st.execute(
                s"use arcane; insert into dbo.$testTableName values (1, 10, null, CAST(123 AS VARBINARY(MAX)), '2023-10-01 12:34:56', 0, 0)"
              )
              st.execute(
                s"use arcane; insert into dbo.$testTableName values (2, 20, null, CAST(123 AS VARBINARY(MAX)), '2023-10-01 12:34:56', 0, 0)"
              )
              st.close()
            }
        }
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = testTableName
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        snapshotWatermark <- streamingSource.getCurrentVersion
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie) {
          connection =>
            ZIO.attemptBlocking {
              val st = connection.createStatement()
              st.execute(s"use arcane; update dbo.$testTableName set y = 99 where x = 1")
              st.close()
            }
        }
        afterUpdateWatermark <- streamingSource.getCurrentVersion
        changes <- streamingSource.getChanges(snapshotWatermark, afterUpdateWatermark).flatMap(_._1).runCollect
        updatedRow       = changes.find(r => r.find(_.name == "x").exists(_.value == 1))
        rowArcaneVersion = updatedRow.flatMap(_.find(_.name == VersionField.name)).map(_.value.toString.toLong)
      yield assertTrue(
        changes.nonEmpty,
        rowArcaneVersion.exists(_ > snapshotWatermark.version.toLong)
      )
    },
    test("updates occurring during backfill merge successfully into target table") {
      val testTableName  = s"bf_upd_${UUID.randomUUID().toString.replace("-", "").take(8)}"
      val targetFullName = s"iceberg.test.$testTableName"
      val sinkSettings   = TestDynamicSinkSettings(targetFullName)
      val icebergUtil    = IcebergUtil(sinkSettings.icebergCatalog)
      val mergeClient = new JdbcMergeServiceClient(
        TestJdbcMergeServiceClientSettings,
        "iceberg",
        "test",
        DeclaredMetrics(),
        false
      )

      for
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie) {
          connection =>
            ZIO.attemptBlocking {
              createTable(testTableName, connection, fieldString, pkString)
              val st = connection.createStatement()
              st.execute(
                s"use arcane; insert into dbo.$testTableName values (1, 10, null, CAST(123 AS VARBINARY(MAX)), '2023-10-01 12:34:56', 0, 0)"
              )
              st.close()
            }
        }
        streamingSource <-
          MsSqlStreamingSource.fromSettings(
            new MsSqlServerDatabaseSourceSettings {
              override val connectionUrl: String                          = MsSqlTestServices.connectionUrl
              override val schemaName: String                             = "dbo"
              override val tableName: String                              = testTableName
              override val fetchSize: Option[Int]                         = None
              override val extraConnectionParameters: Map[String, String] = Map.empty
              override val shardSizeMegabytes: Option[Int]                = None
              override val backfillShardSchemaName: String                = "dbo"
            },
            nameGenerator,
            Seq.empty
          )
        sourceSchema <- streamingSource.getSchema
        summaries    <- streamingSource.getFilteredSummaries

        // 1. Snapshot watermark at backfill start
        snapshotWatermark <- streamingSource.getCurrentVersion

        // 2. An update occurs concurrently in SQL Server while backfill is running
        _ <- ZIO.acquireReleaseWith(getConnection)(connection => ZIO.attemptBlocking(connection.close()).orDie) {
          connection =>
            ZIO.attemptBlocking {
              val st = connection.createStatement()
              st.execute(s"use arcane; update dbo.$testTableName set y = 99 where x = 1")
              st.close()
            }
        }
        afterUpdateWatermark <- streamingSource.getCurrentVersion

        // 3. Shard stream executes (after the update committed) to read initial data for backfill
        backfillRows <- ZStream
          .fromZIO(streamingSource.createShardStream(testTableName, summaries))
          .flatMap(_._1)
          .runCollect
        backfillRowVersion = backfillRows.head
          .find(_.name == VersionField.name)
          .flatMap(c => Option(c.value))
          .map(_.toString.toLong)

        // 4. Backfill writes initial data into Iceberg target table
        targetEntityManager <- icebergUtil.getSinkEntityManager
        result <- ZIO.acquireReleaseWith(
          targetEntityManager.createTable(models.ddl.CreateTableRequest(testTableName, sourceSchema, true))
        )(_ => targetEntityManager.delete(testTableName).orDie) { _ =>
          for
            factory <- IcebergCatalogFactory.live(IcebergCatalogInfo.defaultIcebergStagingSettings)
            stagingEntityManager = IcebergStagingEntityManager(
              IcebergCatalogInfo.defaultIcebergStagingSettings,
              factory
            )
            writer = IcebergS3CatalogWriter(stagingEntityManager, TestStagingSettings())
            _ <- writer.append(backfillRows, testTableName, sourceSchema, Seq.empty)

            // 5. Stream resumes and extracts the change from snapshotWatermark
            changes <- streamingSource.getChanges(snapshotWatermark, afterUpdateWatermark).flatMap(_._1).runCollect
            streamedRowVersion = changes
              .find(r => r.find(_.name == "x").exists(_.value == 1))
              .flatMap(_.find(_.name == VersionField.name))
              .map(_.value.toString)

            // 6. Stage and merge the change batch into the target table
            stagingTableName = s"staged_${UUID.randomUUID().toString.replace("-", "").take(8)}"
            _ <- writer.write(changes, stagingTableName, sourceSchema, Seq.empty)
            batch = new SqlServerChangeTrackingMergeBatch(
              s"iceberg.test.$stagingTableName",
              sourceSchema,
              targetFullName,
              EmptyTablePropertiesSettings
            )
            _ <- mergeClient.applyBatch(batch)

            // 7. Verify the update was merged into the target table with the new version
            trinoCon <- ZIO.acquireRelease(TestTrinoConnection.newTrinoConnection)(c =>
              ZIO.attemptBlocking(c.close()).orDie
            )
            (valAfter, verAfter) <- ZIO.scoped {
              ZIO
                .fromAutoCloseable(
                  ZIO.attempt(trinoCon.prepareStatement(s"select y, arcane_version from $targetFullName where x = 1"))
                )
                .map { st =>
                  val rs = st.executeQuery()
                  if rs.next() then (rs.getString(1), rs.getString(2)) else ("", "")
                }
            }
          yield assertTrue(
            valAfter == "99",
            verAfter == afterUpdateWatermark.version,
            streamedRowVersion.contains(afterUpdateWatermark.version)
          )
        }
      yield result
    }
  ) @@ timeout(zio.Duration.fromSeconds(30)) @@ TestAspect.withLiveClock
