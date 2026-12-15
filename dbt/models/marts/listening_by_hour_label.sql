-- Horas como texto 00-23 para el dashboard: evita que Looker
-- agrupe la hora numerica en rangos.
select
    format('%02d', listen_hour) as hora,
    listens,
    users,
    pct_of_total
from {{ ref('listening_by_hour') }}
