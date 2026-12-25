# Real-Time Subway Operations and Historical Ridership Analytics

Platforma koja objedinjuje istorijske podatke o posećenosti njujorškog metroa i GTFS-Realtime podatke o saobraćaju. Predmet: Arhitektura sistema velikih skupova podataka.

![Dijagram arhitekture](KT2/Dijagram_Arhitekture.png)

## Kome služi

| Korisnik | Potreba | Pitanja |
|---|---|---|
| Marcus Johnson, rukovodilac smene u Rail Control Center-u | koje linije i stanice sada kasne i koliko putnika to pogađa | S1–S5 |
| Elena Rodriguez, planerka prevoza | dugoročni trendovi i ad-hoc SQL nad istorijom | B1–B10 |

## Podaci

| Skup | Vrsta | Izvor |
|---|---|---|
| MTA Subway Hourly Ridership 2020–2024 | istorijski, CSV | data.ny.gov (`wujg-7c2s`) |
| MTA GTFS-Realtime | tok, protobuf | api.mta.info |
| MTA Subway Stations and Complexes | referentni, CSV | data.ny.gov (`5f5g-n3cz`) |

## Rezultati

| Operativna tabla (S1–S5) | Planerska tabla (B1–B10) |
|---|---|
| ![Operativna tabla](arhitektura/metabase/slike/operativna_tabla.png) | ![Planerska tabla](arhitektura/metabase/slike/planerska_tabla.png) |

## Sadržaj

| Folder | Šta je unutra |
|---|---|
| [`arhitektura/`](arhitektura/README.md) | ceo sistem: Docker Compose, Airflow DAG-ovi, Spark poslovi, producer, table. Uputstvo za pokretanje je u njegovom README-u. |
| [`KT2/`](KT2) | dokument *Sesije projektovanja arhitekture* i dijagram |
| [`PredlogASVSP.qmd`](PredlogASVSP.qmd) | predlog projekta i analitička pitanja |

## Brzi početak

```bash
cd arhitektura
./scripts/start.sh
./scripts/run_pipeline.sh
```

Prva skripta podiže klaster, a druga učitava podatke, pokreće paketnu obradu i uključuje obradu toka.
