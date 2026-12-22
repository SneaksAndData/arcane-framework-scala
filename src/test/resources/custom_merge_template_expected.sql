merge into target_table as tgt
using (
    select
        *
        , 'insert' as type
    from staging_table

    union all

    select
        target_table.*
        , 'delete' as type
    from target_table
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
    then insert (location, product, segment)
        values (src.location, src.product, src.segment)
