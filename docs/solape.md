# Solape entre dumps incrementales

- A: `data\raw\2824.tar.zst`
- B: `data\raw\2826.tar.zst`
- Modo: dumps completos
- Ventana A: 2026-12-01 00:00:03.433891+00:00 -> 2026-12-02 00:00:03.067017+00:00
- Ventana B: 2026-12-02 00:00:03.078701+00:00 -> 2026-12-03 00:00:02.866525+00:00

## Volumen

| | A | B |
|---|---|---|
| Filas leidas | 16,000,494 | 23,672,513 |
| Claves unicas | 16,000,494 | 23,672,513 |

## Solape

- Claves en ambos dumps: **104,388**
- Porcentaje de A que ya esta en B: **0.65%**
- Porcentaje de B que ya estaba en A: **0.44%**

## Naturaleza del solape

| | filas en el solape | de ellas, backfill (timestamp < START) |
|---|---|---|
| A | 104,388 | 104,282 (99.90%) |
| B | 104,388 | 104,388 (100.00%) |

## Consecuencia para la carga

- Union real de ambos dumps: **39,568,619** claves
- Un `INSERT` ingenuo (A + B sin deduplicar) escribiria **39,673,007** filas
- Filas duplicadas que crearia ese `INSERT`: **104,388** (0.26%)

Conclusion: un `INSERT` ingenuo duplicaria 104,388 filas. La carga
entre dumps debe ser un `MERGE` sobre
`(user_name, timestamp, recording_msid)`, no un `INSERT`.
