# Real-Time Subway Operations and Historical Ridership Analytics — arhitektura

Kompletna arhitektura sistema (odluke AO1–AO14 iz dokumenta *Sesije projektovanja arhitekture*) kao Docker Compose projekat `mta`. Svi servisi rade u Docker mreži `asvsp`.

## Pokretanje

Preduslovi: Docker 24+ sa Compose v2 i oko 10 GB slobodne memorije.

```bash
./scripts/start.sh            # kreira mrežu asvsp, .env (ako ne postoji) i podiže sve servise
./scripts/run_pipeline.sh     # učitava podatke, izvršava batch obradu i uključuje obradu toka
./scripts/status.sh           # stanje servisa i adrese web interfejsa
./scripts/stop.sh             # gasi servise, podaci ostaju u volumenima
./scripts/stop.sh -v          # gasi servise i briše sve podatke
```

`run_pipeline.sh` podrazumevano učitava četiri meseca (septembar–decembar 2024, oko 9,5 miliona redova i 1 GB CSV-a) i traje desetak minuta. Drugi period se zadaje kao `./scripts/run_pipeline.sh 2020-01 2024-12`, a mesec koji je već preuzet u celosti se preskače. `--stream` uključuje samo obradu toka, a `--stop` je zaustavlja.

Prvo pokretanje gradi slike za Spark, Airflow, Hue i producer, pa traje duže. Servisi imaju `restart: unless-stopped`, pa se posle restarta računara klaster podiže sam, osim ako nije ugašen sa `stop.sh`.

Pri pokretanju se automatski izvršavaju jednokratni koraci:

| Servis | Šta radi |
|---|---|
| `hdfs-init` | kreira `/data/bronze`, `/data/silver`, `/data/gold`, `/checkpoints` na HDFS-u |
| `catalog-init` | registruje Hive baze `silver` i `gold` nad HDFS zonama (Spark → Hive Metastore) |
| `kafka-init` | kreira teme `mta.trip_updates`, `mta.alerts`, `mta.stop_events`, `mta.dlq` (RF 2, retencija 3 dana, zstd) |
| `citus-init` | registruje Citus workere, kreira šeme `realtime` i `marts` i distribuirane tabele S1–S5 |
| `airflow-init` | migracija Airflow baze, konekcije `SPARK_CONNECTION`, `HDFS_CONNECTION`, `HIVE_CONNECTION`, `CITUS_CONNECTION` i pool `spark` (2 slota) |
| `metabase-init` | administratorski nalog, veza sa Citus-om i dve table (*Operativna tabla* i *Planerska tabla*) |
| `hue-init` | administratorski nalog za Hue |
| `jdk21` | puni volumen sa Javom 21 za MapReduce kontejnere na YARN-u (Hive 4.2 zahteva Javu 21) |

## Komponente i portovi

| Odluka | Komponenta | Servisi | Pristup |
|---|---|---|---|
| AO6 | HDFS | `namenode`, `datanode1`, `datanode2` | http://localhost:9870 |
| AO7 | YARN (MapReduce za Hive) | `resourcemanager`, `nodemanager1`, `nodemanager2`, `historyserver` | http://localhost:8088, http://localhost:8188/applicationhistory/ |
| AO7 | Hive Metastore, HiveServer2 | `hive-metastore`, `hive-metastore-postgresql`, `hive-server` | `jdbc:hive2://localhost:10000` (lokalno), http://localhost:10002 |
| AO9–AO11 | Spark standalone | `spark-master`, `spark-worker-1`, `spark-worker-2` | http://localhost:8000 |
| AO5 | Kafka (KRaft) | `broker1`, `broker2`, `kafka-ui` | http://localhost:8092, `localhost:29092` (lokalno) |
| AO4 | GTFS-Realtime producer | `gtfs-rt-producer` | `docker compose logs -f gtfs-rt-producer` |
| AO12 | Citus | `citus-coordinator`, `citus-worker1`, `citus-worker2` | `localhost:5432` (lokalno), kredencijali iz `.env` |
| AO13 | Metabase | `metabase`, `metabase-postgres` | http://localhost:3000 |
| AO13 | Hue | `hue`, `postgres-hue-db` | http://localhost:8888 |
| AO14 | Airflow 3 (CeleryExecutor) | `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-worker`, `airflow-postgres`, `airflow-redis` | http://localhost:8080 |

Spolja su izloženi samo web interfejsi. JDBC (10000), Citus (5432) i Kafka (29092, 29093) vezani su na `127.0.0.1` i dostupni su samo sa samog servera, za administraciju; servisi međusobno komuniciraju unutar mreže `asvsp`.

Nalozi za Metabase i Hue se prave automatski, sa kredencijalima iz `.env` (`METABASE_ADMIN_*`, `HUE_*`). Table su definisane u `metabase/setup.py`; posle izmene se osvežavaju sa `docker compose up metabase-init`.

## Memorija

Svaki kontejner ima `mem_limit`, određen prema JVM heap-u ili ulozi servisa. Limit je gornja granica, a ne rezervacija: u mirovanju ceo klaster troši oko 6,7 GB.

| Servisi | Limit | Osnov |
|---|---|---|
| NameNode | 1 GB | heap 384 MB |
| DataNode-ovi, ResourceManager, historyserver | 768 MB | heap 256 MB |
| NodeManager-i | 2,5 GB | daemon + YARN kontejneri (1536 MB po čvoru) |
| Hive Metastore / HiveServer2 | 1 / 2 GB | heap 512 MB / 1 GB |
| Spark master / workeri | 1 / 5 GB | worker daje executorima 3 GB |
| Kafka brokeri / Kafka UI | 1 GB / 768 MB | heap 384 MB / 192 MB |
| Citus čvorovi | 1 GB | PostgreSQL |
| Metabase / Hue | 2 / 1 GB | heap 600 MB / Python |
| Airflow worker | 5 GB | Celery + driveri Spark poslova (client mode) |
| ostali Airflow servisi, PostgreSQL baze, Redis, producer | 1 GB i manje | |

Spark klaster ima 8 jezgara i 6 GB za executore. Svaki posao ima jedan executor: streaming aplikacije i mali poslovi 1 jezgro i 512 MB, a glavni batch poslovi 2 jezgra i 1 GB (najviše dva istovremeno, pool `spark`).

**Batch i tok ne rade istovremeno.** Tri streaming aplikacije sa driverima troše oko 3 GB, pa na serveru sa 16 GB nema mesta i za batch poslove. Zato svaki batch DAG počinje taskom `pause_stream`, a završava taskom `resume_stream` (teardown, izvršava se i kada neki korak padne). Poruke za to vreme čekaju u Kafki, a obrada nastavlja od checkpoint-a bez gubitka i duplikata.

## Orkestracija (Airflow)

DAG-ovi su u `airflow/dags` i pauzirani su pri kreiranju; uključuje ih `run_pipeline.sh`.

| DAG | Raspored | Taskovi |
|---|---|---|
| `refresh_stations` | `@weekly` | `pause_stream` → `download_stations` → `bronze_to_silver_stations` → `silver_to_gold_dimensions` → `resume_stream` |
| `ingest_batch` | ručno, parametri `od` i `do` | `pause_stream` → `list_months` → `download_month` × broj meseci → `validate_bronze` → okida `batch_pipeline` → `resume_stream` |
| `batch_pipeline` | okida ga `ingest_batch` | `pause_stream` → `bronze_to_silver_*` → `silver_to_gold_dimensions` → `silver_to_gold_fact` → `gold_avg_station_hour` → `batch_q01`…`batch_q10` → `export_marts_to_citus` → `resume_stream` |
| `streaming_jobs` | `@continuous` | senzori (Kafka teme, `avg_station_hour`) → `stream_archive` ∥ `stream_enrich` ∥ `stream_queries` |

Spark poslovi se pokreću sa `SparkSubmitOperator` (client mode, driver na `airflow-worker`) i nalaze se u `airflow/files/jobs/<task_id>.py`.

## Obrada

### Paketna obrada (B1–B10)

| Posao | Rezultat | Najvažnije transformacije |
|---|---|---|
| `batch_q01` | prosečan broj putnika po satu, radni dan i vikend | agregacija u dva nivoa, uslovni prosek, udeo i rang (window) |
| `batch_q02` | ukupno putnika po opštini | spajanje, `COUNT(DISTINCT)`, udeo i rang (window) |
| `batch_q03` | vožnje po tarifnoj kategoriji | dva spajanja, udeo, kumulativni udeo i rang (window) |
| `batch_q04` | najprometnije stanice radnim danima unutar opštine | agregacija u dva nivoa, rang i prosek po opštini (window) |
| `batch_q05` | razlika jutarnjeg i večernjeg špica po stanici | tri spajanja, uslovna agregacija, dva ranga (window) |
| `batch_q06` | OMNY i MetroCard po mesecima | `LAG` i udeo po mesecu (window) |
| `batch_q07` | udeo presedanja po stanici | agregacija sa `HAVING`, `RANK` i `PERCENT_RANK` (window) |
| `batch_q08` | mesečni rast i pad po stanici | prosek po danu, `LAG`, rang rasta i rang pada po mesecu (window) |
| `batch_q09` | posećenost i pokretni tromesečni prosek | window `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` |
| `batch_q10` | odstupanja od uobičajene posećenosti | `AVG` i `STDDEV` po stanici, danu i satu (window), z-vrednost |

Rezultati su u Hive tabelama `gold.mart_b01`…`gold.mart_b10` i u Citus šemi `marts`.

### Obrada toka (S1–S5)

| Aplikacija | Šta radi |
|---|---|
| `stream_archive` | sirove poruke iz `mta.trip_updates` i `mta.alerts` upisuje u Bronze `gtfs_rt/` |
| `stream_enrich` | iz uzastopnih prognoza izvodi kašnjenje i promenu dolaska (stanje po vožnji), dodaje stanicu i piše u `mta.stop_events` |
| `stream_queries` | računa S1–S5 i upisuje ih u Citus šemu `realtime` |

| Pitanje | Prozor | Rezultat |
|---|---|---|
| S1 | klizni 15 min, korak 1 min | prijavljena kašnjenja po minutu i broj vozova koji kasne, po liniji |
| S2 | klizni 30 min, korak 1 min | stanice sa najviše aktivnih obaveštenja (spajanje sa stanicama) |
| S3 | session, razmak 5 min | trajanje epizode kašnjenja jednog voza; prosek po liniji |
| S4 | klizni 15 min, korak 1 min | promene očekivanog dolaska po liniji |
| S5 | klizni 15 min, korak 1 min | vozovi koji kasne × uobičajen broj putnika (spajanje toka sa istorijom) |

Kašnjenje je razlika poslednje i prve prognoze dolaska istog voza na istu stanicu, od 120 s naviše. Promena dolaska se broji od 30 s naviše. Trigger je 30 s, a watermark 2 min.

## Struktura

```
docker-compose.yml     glavni fajl: uključuje celine iz compose/ (include)
compose/
  hadoop.yml           AO6, AO7: HDFS, YARN, hdfs-init, jdk21
  hive.yml             AO7: Hive Metastore i njegova PostgreSQL baza, HiveServer2
  spark.yml            AO9–AO11: Spark master i workeri, catalog-init
  kafka.yml            AO4, AO5: Kafka brokeri, kafka-init, Kafka UI, GTFS-RT producer
  citus.yml            AO12: Citus koordinator i workeri, citus-init
  vizualizacija.yml    AO13: Metabase, Hue, njihove baze, metabase-init i hue-init
  airflow.yml          AO14: Airflow komponente, PostgreSQL, Redis, airflow-init
.env.example           šablon kredencijala (start.sh pravi .env sa nasumičnim lozinkama)
hadoop/                Dockerfile, core/hdfs/mapred/yarn-site.xml, init_hdfs.sh
hive/                  Dockerfile, hive-site.xml (Hadoop konfiguracija se montira iz hadoop/config)
spark/                 Dockerfile, spark-defaults.conf, hive-site.xml, init_catalog.py
kafka/                 create_topics.sh
citus/                 init.sh, init.sql (šeme realtime i marts)
producer/              GTFS-Realtime producer (Python, confluent-kafka)
airflow/               Dockerfile, DAG-ovi (dags/), Spark poslovi (files/jobs/), config/setup_objects.sh
hue/                   Dockerfile, hue.ini
metabase/              setup.py (nalog, veza sa Citus-om, table), slike/
scripts/               start.sh, run_pipeline.sh, status.sh, stop.sh
```

Fajlovi u `compose/` se uključuju sa `project_directory: .`, pa su putanje u njima (npr. `./hadoop/config`) i `.env` relativni u odnosu na koren projekta. Zavisnosti između celina (npr. Hive čeka NameNode, Hue čeka HiveServer2) rade jer Compose sve uključene fajlove spaja u jedan projekat. Pojedinačna celina se pokreće sa `docker compose up -d <servis>`, a Compose sam podiže servise od kojih ona zavisi.
