-- Dashboard tile: top 5 UPI error codes by frequency.
with u as (select * from {{ ref('stg_upi_responses') }})
select
    response_code,
    count(*) as error_count
from u
where response_code <> 'SUCCESS'
group by response_code
order by error_count desc
limit 5
