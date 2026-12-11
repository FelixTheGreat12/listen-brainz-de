with hourly as (

    select
        listen_hour,
        count(*)                  as listens,
        count(distinct user_name) as users
    from {{ ref('stg_listens') }}
    group by listen_hour

)

select
    listen_hour,
    listens,
    users,
    round(100.0 * listens / sum(listens) over (), 2) as pct_of_total
from hourly