with daily as (

    select
        listen_date,
        count(*)                    as listens,
        count(distinct user_name)   as users,
        count(distinct artist_name) as artists
    from {{ ref('stg_listens') }}
    group by listen_date

)

select
    listen_date,
    listens,
    users,
    artists,
    round(100.0 * listens / sum(listens) over (), 2) as pct_of_total
from daily