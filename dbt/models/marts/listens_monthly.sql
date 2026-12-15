-- Serie mensual del dashboard.
-- Se excluye nov y dic 2026: contienen los 3 dias de cobertura completa
-- (~1,5 M escuchas/dia) y aplastarian la escala del resto de la serie.
-- Si se amplia la ingesta (MAX_DUMPS), hay que mover la fecha de corte.
with monthly as (

    select
        date_trunc(listen_date, month) as mes,
        sum(listens)                   as listens,
        avg(users)                     as usuarios_medios_dia
    from {{ ref('listens_daily') }}
    where listen_date < date '2026-11-01'
    group by mes

)

select
    mes,
    listens,
    cast(round(usuarios_medios_dia, 0) as int64) as usuarios_medios_dia
from monthly
