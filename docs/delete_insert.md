Delete - Insert 

This mode is allows the user to perform in-place updates/overwrites on target data sets.


The user provides a query template and parameters in YAML:

```YAML
staging:
  queryGenerator:
    custom:
      template: EOF>"""
        merge into {{sink}} as {{sink_alias}}
        using (
            select
                *
                , 'insert' as type
            from {{batch}}
            /* maybe deduplicate here  if single batch contains multiple snapshots */

            union all

            select
                {{sink}}.*
                , 'delete' as type
            from {{sink}}
            /* find target table rows to delete */
            inner join (select distinct location, product, segment from {{batch}}) as keys
                on {{sink}}.location = keys.location
                and {{sink}}.product = keys.product
                and {{sink}}.segment = keys.segment
        ) as src
        on {{sink_alias}}.location = src.location
            and {{sink_alias}}.product = src.product
            and {{sink_alias}}.segment = src.segment
            and src.available_from = {{sink_alias}}.available_from
            and src.type='delete'

        when matched then delete
        when not matched and src.type='insert'
            then insert ({{sink_fields}})
                values ({{"src.$sink_field" for sink_field in sink_fields}})
        """<EOF

```



The output query can look something like this:
```sql
merge into target_table as tgt
using (
    select
*
, 'insert' as type
from staging_table
/* maybe deduplicate here  if single batch contains multiple snapshots */

union all

select
target_table.*
, 'delete' as type
from target_table
/* find target table rows to delete */
inner join (select distinct location, product, segment from staging_table) as keys
on target_table.location = keys.location
and target_table.product = keys.product
and target_table.segment = keys.segment
) as src
on tgt.location = src.location
and tgt.product = src.product
and tgt.segment = src.segment
and src.available_from = tgt.available_from
and src.type='delete'

when matched then delete
when not matched and src.type='insert'
then insert (...)
```

## Query sanitization and validation
On new YAML resource creation, the SQL Query is validated and sanitized.

Validation gives early feedback to the user that the query is faulty and the
SQL engine will not be able to run it. This speeds up developer experience.

Sanitization makes sure that certain operations (e.g.: DROP TABLE, CREATE
TABLE, DROP Schema) are not allowed. This is a basic-level of protection
against SQL based user interface.



# User-story: SAP inventory feed

Ticket: https://github.com/SneaksAndData/arcane-framework-scala/issues/212


The integration teams sends us this data every time there is a change in the
inventory on a warehouse (I think). So the payload is a snapshot of the
inventory for the products that were changed conceptually it looks something
like this

```JSON
{
          "TransactionId": "c5dd4410bcc911f1ad6500001e085f3e",
          "TransactionDate": "2026-09-30T14:23:45",
          "Location": "5501",
          "Type": "DC",
          "Segment": "0K1",
          "SegmentType": "Retail",
          "Lines": {
            "Line": [
              {
                "EAN": "0737431658882",
                "Quantity": 271,
                "QuantityPhysical": 275,
                "AvailableFrom": "0001-01-01"
              },
              {
                "EAN": "0737431658882",
                "Quantity": 12,
                "QuantityPhysical": 0,
                "AvailableFrom": "2026-10-01"
              }
            ]
          }
        }
```

The data both contains the physical inventory but also outstanding inventory
that is on its way to the warehouse including the expected arrival date. The
problem comes from the fact that when the shipment arrives to the warehouse the
physical inventory is increased( availableFrom=0001-01-01) but the row that had
the outstanding order is just removed in the new payload. e.g tomorrow it could
look like this:
```JSON
{
          "TransactionId": "c5dd4410bcc911f1ad6500001e085f3e",
          "TransactionDate": "2026-09-30T14:23:45",
          "Location": "5501",
          "Type": "DC",
          "Segment": "0K1",
          "SegmentType": "Retail",
          "Lines": {
            "Line": [
              {
                "EAN": "0737431658882",
                "Quantity": 283,
                "QuantityPhysical": 275,
                "AvailableFrom": "0001-01-01"
              }
            ]
          }
        }
```

So just doing a merge by primary key, will leave a lot of orphan rows that
shouldn't be there anymore. What we currently do in our Spark job is to first
remove all rows for this product in this warehouse, and afterwards insert the
rows from the input
 
There has previously been some talk about different fill modes, but in order
for us to be able to migrate the inventory feed we would have to come up with
something.


# Development notes
- start with extracting merge query generation into a service
- first we need to make current merge approach optional and bound to source
  implementation (InsertUpdateDeleteSource)

## Testing and verification
- set-up a push-stream data-route with HTTP endpoint and boxer authentication
- set-up pull-stream plugin with the newly implemented merge strategy and SQL
  template
- create a simple cronjob that takes JSON from where legacy drops it and pushes
  it to push stream
