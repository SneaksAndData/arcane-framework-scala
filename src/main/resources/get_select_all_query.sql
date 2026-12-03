SELECT
{ChangeTrackingColumnsStatement},
CAST(0 as bigint) AS 'ChangeTrackingVersion'
FROM [{dbName}].[{schema}].[{tableName}] tq
