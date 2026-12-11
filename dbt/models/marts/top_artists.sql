select
    artist_name,
    count(*)                  as listens,
    count(distinct user_name) as users,
    min(timestamp)            as first_listen,
    max(timestamp)            as last_listen
from {{ ref('stg_listens') }}
where artist_name is not null
group by artist_name