# Stream Drop-off Detector

Sistem koji u realnom vremenu otkriva na kom mestu gledaoci odustaju od filma na streaming platformi.

## 1. Opis problema i događaja

Kada mnogo gledalaca prekine film u istom delu, uzrok može biti loša scena ili tehnički problem (zvuk, titl). Platforma to obično sazna kasno. Ovaj sistem prati gledanja i sam prijavljuje kritičnu scenu.

**Pravilo:** ako 5 različitih gledalaca u roku od sat vremena odustane u istom petominutnom delu filma, nastaje događaj `CRITICAL_SCENE_DETECTED`.

| Tip događaja | Značenje | Šalje ga |
|---|---|---|
| `VIEWING_STARTED` | Gledalac je pustio film | `producer.py` |
| `VIEWING_ABANDONED` | Gledalac je odustao u određenom minutu | `producer.py` |
| `VIEWING_FINISHED` | Gledalac je odgledao film do kraja | `producer.py` |
| `CRITICAL_SCENE_DETECTED` | Otkrivena je kritična scena | `detector.py` |

Struktura događaja (event schema):

```json
{
  "event_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "event_type": "VIEWING_ABANDONED",
  "event_timestamp": "2026-12-22T18:10:48Z",
  "title_id": "movie-1",
  "payload": {
    "viewing_id": "viewing-a1b2c3d4",
    "viewer_id": "viewer-27",
    "title": "North Harbor",
    "minute": 42
  }
}
```

- `event_id`: jedinstveni identifikator događaja
- `event_type`: tip događaja
- `event_timestamp`: vreme nastanka
- `title_id`: poslovni identifikator (film)
- `payload`: dodatni podaci, različiti za svaki tip

Šema je definisana pomoću biblioteke Pydantic u fajlu `schemas.py`.

## 2. Arhitektura sistema

```mermaid
flowchart LR
  P[producer.py] --> V[viewings]
  V --> C[consumer.py]
  V --> D[detector.py]
  D <--> R[(Redis)]
  D --> S[critical-scenes]
  S --> C
  C --> DB[(SQLite)]
  C --> Q[viewings-dlq]
  DB --> UI[dashboard.py]
```

| Fajl | Uloga |
|---|---|
| `docker-compose.yml` | Kafka, Kafka UI i Redis |
| `config.py` | Čita podešavanja iz `.env` |
| `create_topics.py` | Kreira topic-e |
| `schemas.py` | Šeme i validacija događaja |
| `producer.py` | Producer, simulira gledaoce |
| `consumer.py` | Consumer, validacija, upis u bazu i DLQ |
| `detector.py` | Producer-Consumer, otkriva kritične scene |
| `database.py` | Tabele i upis u bazu |
| `dashboard.py` | Prikaz statistike iz baze |

### Topic-i

| Topic | Particije | Svrha |
|---|---|---|
| `viewings` | 3 | Glavni topic. Do tri consumer-a iz iste grupe mogu da čitaju paralelno. |
| `critical-scenes` | 1 | Otkrivene kritične scene. Malo poruka, pa je jedna particija dovoljna. |
| `viewings-dlq` | 1 | Neispravne poruke. |

Kafka radi lokalno u Docker-u, kao jedan broker u KRaft režimu (bez ZooKeeper-a). Zato je replication factor 1. Automatsko kreiranje topic-a je isključeno, da greška u imenu ne bi napravila novi topic.

## 3. Producer i consumer logika

**Producer** šalje oko 300 slučajnih događaja. Oko 10% je namerno neispravno, a oko 5% ispravnih se šalje dvaput. Ključ poruke je `title_id`, pa svi događaji istog filma idu u istu particiju i zadržavaju redosled. Za svaku poruku se loguju ključ, particija i offset.

**Consumer** loguje dodeljene particije, proverava svaku poruku i upisuje ispravne u bazu. Offset potvrđuje ručno, tek posle upisa u bazu ili slanja u DLQ. Ako program padne pre potvrde, poruka se čita ponovo i ne gubi se.

**Detektor** je Producer-Consumer aplikacija. Čita `viewings`, a u Redisu pamti koji su gledaoci odustali na kom delu filma i kada. Kada broj različitih gledalaca dostigne prag, šalje novi događaj u `critical-scenes`. Za isti deo filma javlja najviše jednom u toku sat vremena. Ima svoju consumer grupu, pa radi nezavisno od consumer-a.

## 4. DLQ mehanizam

Poruka je neispravna ako nije ispravan JSON, ako joj nedostaje obavezno polje, ako ima nepoznat tip ili nedozvoljenu vrednost (npr. negativan minut).

Takva poruka se šalje u `viewings-dlq` zajedno sa razlogom greške, originalnim sadržajem, topic-om, particijom i offset-om. Consumer zatim nastavlja sa radom.

## 5. Perzistencija

Koristi se SQLite, jer je lokalna baza u jednom fajlu i ne zahteva poseban server.

| Tabela | Sadržaj |
|---|---|
| `events` | Događaji gledalaca |
| `critical_scenes` | Otkrivene kritične scene, sa vezom ka događaju koji ih je izazvao (`cause_event_id`) |

Obe tabele sadrže `event_id`, `event_type`, `title_id`, `event_timestamp` i `payload` (ceo originalni JSON).

**Idempotentnost:** `event_id` je primarni ključ, a upis koristi `ON CONFLICT DO NOTHING`. Isti događaj zato ne može biti upisan dva puta. Identifikator kritične scene se računa iz događaja koji ju je izazvao, pa ni ona ne može da se duplira.

## 6. Pokretanje

Potrebni su Docker i Python 3.

```bash
git clone https://github.com/rmarija/stream-dropoff-detector.git
cd stream-dropoff-detector
cp .env.example .env
docker compose up -d

python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python create_topics.py
```

Zatim svaku komandu pokrenuti u posebnom terminalu, uz prethodno `source venv/bin/activate`:

```bash
python consumer.py
python detector.py
streamlit run dashboard.py
python producer.py
```

- Dashboard: http://localhost:8501
- Kafka UI: http://localhost:8080

Zaustavljanje: `Ctrl+C` u terminalima, zatim `docker compose stop`.

### Podešavanja (`.env`)

| Promenljiva | Značenje |
|---|---|
| `KAFKA_SERVER`, `REDIS_URL`, `DB_PATH` | Adrese servisa i putanja do baze |
| `TOPIC_VIEWINGS`, `TOPIC_CRITICAL_SCENES`, `TOPIC_DLQ` | Nazivi topic-a |
| `EVENT_COUNT`, `PAUSE_SECONDS` | Broj događaja i pauza između njih |
| `SEGMENT_MINUTES` | Dužina dela filma u minutima |
| `VIEWER_THRESHOLD` | Broj gledalaca potreban za upozorenje |
| `WINDOW_SECONDS` | Vremenski period u kom se broje odustajanja |

## 7. Ograničenja i moguća unapređenja

- Prag od 5 gledalaca je izabran prema količini simuliranih podataka. Na pravoj platformi bi bolji bio procenat gledalaca.
- Podaci su simulirani.
- Sistem pokazuje gde gledaoci odustaju, ali ne i zašto.

## 8. Korišćenje generativne veštačke inteligencije

U izradi je korišćen alat Claude (Anthropic).

- **Uloga alata:** predlozi teme, izrada koda, objašnjenja koncepata, pomoć pri rešavanju grešaka i nacrt ove dokumentacije.
- **Uloga studenta:** izbor domena i teme, postavljanje okruženja, pokretanje i provera sistema i provera rezultata.
- **Provera:** sistem je pokrenut lokalno. Provereni su raspored po particijama, odbijanje duplikata, slanje neispravnih poruka u DLQ i otkrivanje kritičnih scena.
