-- No debe devolver ninguna fila. Si devuelve algo, el MERGE duplico
-- escuchas y la clave (user_name, timestamp, recording_msid) no es unica.
select
    user_name,
    timestamp,
    recording_msid,
    count(*) as filas
from {{ ref('stg_listens') }}
group by user_name, timestamp, recording_msid
having count(*) > 1