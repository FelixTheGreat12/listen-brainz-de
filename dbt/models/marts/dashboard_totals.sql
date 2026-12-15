-- Una sola fila con los totales de las tarjetas del dashboard.
select
    (select sum(listens) from {{ ref('listens_daily') }}) as escuchas_totales,
    (select count(*)     from {{ ref('top_artists') }})   as artistas_distintos
