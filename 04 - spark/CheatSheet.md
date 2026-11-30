# Cheatsheet Spark (Java): schema di studio per il laboratorio valutato NSDS

Schema di studio per il laboratorio valutato di **Apache Spark** in Java (NSDS, Politecnico di Milano). Il documento raccoglie i concetti fondamentali, le API principali, i pattern ricorrenti e gli errori più comuni.

## Indice

1. [Batch, Streaming e RDD: concetti e confronto](#1-batch-streaming-e-rdd-concetti-e-confronto)
   - [Batch (Dataset/DataFrame)](#11-batch-datasetdataframe)
   - [Streaming (Structured Streaming)](#12-streaming-structured-streaming)
   - [RDD (JavaRDD / JavaPairRDD)](#13-rdd-javardd--javapairrdd)
   - [Similitudini](#14-similitudini)
   - [Differenze e tabella comparativa](#15-differenze-e-tabella-comparativa)
   - [Quando usare cosa](#16-quando-usare-cosa)
   - [Conversioni tra le astrazioni](#17-conversioni-tra-le-astrazioni)
   - [Errori concettuali comuni](#18-errori-concettuali-comuni)
2. [Spark SQL: Dataset/DataFrame (batch)](#2-spark-sql-datasetdataframe-batch)
3. [Cache e algoritmi iterativi](#3-cache-e-algoritmi-iterativi)
4. [API RDD (JavaRDD / JavaPairRDD)](#4-api-rdd-javardd--javapairrdd)
5. [Structured Streaming](#5-structured-streaming)
6. [Errori da non fare](#6-errori-da-non-fare)

---

## 1. Batch, Streaming e RDD: concetti e confronto

Spark offre tre modi principali di lavorare sui dati: **Batch** (Dataset/DataFrame letti con `spark.read()`), **Streaming** (Structured Streaming con `spark.readStream()`) e **RDD** (`JavaRDD` / `JavaPairRDD`). Comprenderne il modello mentale permette di scegliere lo strumento corretto e di evitare errori concettuali.

### 1.1 Batch (Dataset/DataFrame)

**Definizione.** Il batch opera su dati **finiti e limitati**, ad esempio un file CSV su disco, letti con `spark.read()`.

**Modello mentale.** La query viene eseguita **una sola volta**, produce **un risultato** e **termina**.

- Le **azioni** (`show`, `count`, `collect`, `write`) fanno scattare il calcolo.
- Il Dataset possiede uno **schema**: colonne con nome e tipo.
- L'ottimizzatore **Catalyst** ottimizza il piano logico e fisico.

**Esempi di riferimento:** Bank, Cities, FriendsComputation.

### 1.2 Streaming (Structured Streaming)

**Definizione.** Lo streaming opera su dati **illimitati** che arrivano continuamente (socket, rate, Kafka), letti con `spark.readStream()`.

**Modello mentale.** Si usa la **stessa API** dei Dataset/DataFrame, ma la query è **continua**: viene definita, avviata con `start()` e rieseguita su **micro-batch** di nuovi dati. Si ragiona come se lo stream fosse una **tabella infinita** a cui vengono aggiunte righe.

Elementi necessari:

- **output mode** (`append` / `update` / `complete`);
- **sink** (`console`, ecc.);
- eventuale **event time**, **window** e **watermark**, per gestire lo stato e i dati in ritardo.

Non si usano `show` / `count` / `collect`, ma `writeStream().start()` e `awaitTermination()`.

**Esempi di riferimento:** WindowedCount, EventEnrichment.

### 1.3 RDD (JavaRDD / JavaPairRDD)

**Definizione.** Gli RDD sono l'API di **basso livello** e la struttura originaria di Spark: una collezione **distribuita e immutabile** di oggetti Java, **senza schema**.

**Modello mentale.** Si lavora con trasformazioni funzionali (`map`, `flatMap`, `filter`, `mapToPair`, `reduceByKey`). **Non c'è ottimizzazione automatica di Catalyst**: è il programmatore a decidere come eseguire il calcolo.

Si usano quando i dati **non hanno struttura tabellare** o quando serve **controllo fine**.

**Esempi di riferimento:** InvestmentSimulator, WordCount.

### 1.4 Similitudini

Le tre astrazioni condividono le seguenti caratteristiche:

- **Distribuite**: i dati sono partizionati sul cluster.
- **Immutabili**: ogni trasformazione crea un nuovo oggetto.
- **Lazy**: le trasformazioni costruiscono un DAG/lineage; il calcolo parte solo con un'azione o con `start()`.
- **Tolleranti ai guasti**, grazie al lineage.
- Stessi concetti di **partizione**, **shuffle**, trasformazioni **narrow/wide**, **cache/persist**.
- **Dataset e Streaming** condividono la stessa API (`select`, `filter`, `groupBy`, `agg`, `join`, `union`) e lo stesso motore SQL.
- I **Dataset sono costruiti sopra gli RDD**.

### 1.5 Differenze e tabella comparativa

| Aspetto | Batch (Dataset/DataFrame) | Streaming (Structured Streaming) | RDD |
|---------|---------------------------|----------------------------------|-----|
| **Tipo di dati** | Finiti | Illimitati | Oggetti generici |
| **API principale** | `spark.read()`, Dataset/DataFrame | `spark.readStream()`, Dataset/DataFrame | `JavaRDD`, `JavaPairRDD` |
| **Schema** | Sì (colonne con nome e tipo) | Sì (colonne con nome e tipo) | No |
| **Ottimizzazione** | Sì (Catalyst) | Sì (Catalyst) | No (decide il programmatore) |
| **Avvio del calcolo** | Azione | `start()` | Azione |
| **Risultato** | Singolo | Continuo | Singolo |
| **Stato** | Nessuno | Gestito da Spark (window e watermark) | Gestito dal programmatore |
| **Join** | Qualsiasi | Stream-static e stream-stream, con limiti | Join su `JavaPairRDD` |
| **Azioni disponibili** | `show`, `count`, `collect` | `writeStream`, `awaitTermination` | `count`, `collect`, `reduce`, `take`, `foreach` |
| **Casi d'uso tipici** | Analisi su dati statici (Bank, Cities, FriendsComputation) | Dati nel tempo con risposta continua (WindowedCount, EventEnrichment) | Logica custom, dati non strutturati (InvestmentSimulator, WordCount) |

### 1.6 Quando usare cosa

- **Batch**: analisi su **dati statici**.
- **Streaming**: i dati **arrivano nel tempo** e serve una **risposta continua**.
- **RDD**: **logica custom**, **dati non strutturati** o **algoritmi iterativi a basso livello**.

### 1.7 Conversioni tra le astrazioni

| Conversione | Istruzione |
|-------------|------------|
| Dataset → RDD | `df.javaRDD()` |
| RDD → Dataset | `spark.createDataFrame(rdd, schema)` |
| Contesto RDD dalla `SparkSession` | `JavaSparkContext.fromSparkContext(spark.sparkContext())` |

```java
// Dataset -> RDD
JavaRDD<Row> rdd = df.javaRDD();

// RDD -> Dataset
Dataset<Row> df2 = spark.createDataFrame(rdd, schema);

// Contesto RDD ottenuto dalla SparkSession
JavaSparkContext jsc = JavaSparkContext.fromSparkContext(spark.sparkContext());
```

### 1.8 Errori concettuali comuni

> **⚠️ Attenzione: errori concettuali frequenti**
>
> - **Aspettarsi che le trasformazioni eseguano subito il calcolo.** Sono *lazy*: il calcolo parte solo con un'azione (o con `start()` nello streaming).
> - **Usare `show()` / `count()` su un Dataset di streaming.** Non è consentito: si usa `writeStream`.
> - **Dimenticare che lo stato in streaming cresce senza watermark.**

---

## 2. Spark SQL: Dataset/DataFrame (batch)

### 2.1 Lettura di un CSV

Per leggere un CSV **senza header** serve lo **schema esplicito** (`StructType`). Con `header=false` e senza schema le colonne si chiamano `_c0`, `_c1`, ecc.

Import utile:

```java
import static org.apache.spark.sql.functions.*; // col, sum, max, count, window, split...
```

### 2.2 Operazioni principali

| Operazione | Esempio |
|------------|---------|
| Selezione | `df.select(col("a"), col("b").multiply(-1).as("b"))` |
| Filtro | `df.filter(col("x").lt(0))`, anche `.gt()`, `.equalTo()`, `.geq()`, `.notEqual()` |
| Nuova colonna | `df.withColumn("c", col("a").plus(col("b")))` |
| Aggregazione | `df.groupBy("k").agg(sum("v").as("tot"), count("*").as("n"), max("v").as("mx"))` |
| Aggregazione globale | `df.agg(max("tot").as("m"))` |
| Join | `a.join(b, a.col("id").equalTo(b.col("id")))` oppure `a.join(b, "id")` |
| Unione | `a.union(b)` |
| Ordinamento | `df.orderBy(col("x").desc())` |
| Altro | `distinct()`, `limit(n)`, `show()`, `printSchema()` |

### 2.3 Regole da ricordare

1. **Nomi delle colonne dopo un'aggregazione.** `sum("amount")` produce la colonna `sum(amount)`. Usa sempre `.agg(sum("amount").as("total"))`.
2. **`.as()` su un Dataset assegna un alias al Dataset, non alla colonna.** Usa `col(...).as(...)`.
3. **`union` è posizionale.** Gli schemi devono avere lo stesso numero e ordine di colonne: seleziona le stesse colonne su entrambi i lati.
4. **`join(b, "col")`** (con il nome) tiene **una sola copia** della colonna. Con una **condizione esplicita** le colonne di entrambi i lati restano e, se hanno lo stesso nome, compare ambiguità. In tal caso usa `as("x")` e `col("x.nome")`, oppure `ds.col("nome")`.
5. **`groupBy` sul Dataset corretto.** Riferisci le colonne al Dataset su cui stai lavorando, non a uno diverso.
6. **Dopo `sum`, `max` e simili la colonna originale non esiste più.**

> **⚠️ Attenzione**
>
> Le regole 1, 2 e 4 sono le cause più frequenti di errori di compilazione o di esecuzione negli esercizi di Spark SQL.

### 2.4 Pattern ricorrenti

#### Massimo con la persona associata (Bank Q2)

Il join sul massimo restituisce **anche i pari merito**.

```java
Dataset<Row> tot = df.groupBy("person").agg(sum("amount").as("total"));
Dataset<Row> mx = tot.agg(max("total").as("maxTotal"));
Dataset<Row> res = tot.join(mx, tot.col("total").equalTo(mx.col("maxTotal"))).select("person","total");
// Alternativa, una sola riga: tot.orderBy(col("total").desc()).limit(1)
```

#### Saldo = depositi - prelievi (Bank Q3/Q4)

```java
Dataset<Row> balances = deposits
    .union(withdrawals.select(col("person"), col("account"), col("amount").multiply(-1).as("amount")))
    .groupBy("account").agg(sum("amount").as("balance"));
```

#### Filtro sul risultato dell'aggregazione

```java
.filter(col("balance").lt(0))
```

Un `filter` dopo `agg` funziona come un **`HAVING`**.

#### Count e max per gruppo (Cities Q2)

```java
groupBy("region").agg(count("*"), max("population"))
```

---

## 3. Cache e algoritmi iterativi

### 3.1 Principi

- Un Dataset viene **ricalcolato dal suo lineage a ogni azione** (`count`, `show`, `collect`, `write`). Usa `cache()` per i Dataset riutilizzati più volte.
- `cache()` è **lazy**: la cache si riempie alla prima azione successiva.
- Nei cicli iterativi l'ordine è sempre:

  **`next.cache()` → `next.count()` → `old.unpersist()`**

  Se fai `unpersist()` prima del `count()`, perdi il vantaggio della cache.
- **Condizione di terminazione**: confronta `count()` tra due iterazioni consecutive. Con `union` il numero di righe non può diminuire, quindi se resta uguale hai raggiunto il **punto fisso**.
- Ricorda **`distinct()` dopo ogni `union`**, altrimenti il conteggio cresce all'infinito.
- Nella **chiusura transitiva** si fa il join tra `closure.friend` e `input.person`, poi `select(person, friend)`.

> **⚠️ Attenzione**
>
> L'ordine **cache → count → unpersist** è vincolante. Invertendo `count()` e `unpersist()` il Dataset precedente viene rimosso prima che il nuovo sia materializzato.

### 3.2 Esempio completo: chiusura transitiva (FriendsComputation)

```java
Dataset<Row> closure = input.distinct();
if (useCache) closure.cache();
long count = 0;
long nextCount = closure.count();
while (nextCount != count) {
    count = nextCount;
    final Dataset<Row> newFriends = closure.as("c")
        .join(input.as("i"), col("c.friend").equalTo(col("i.person")))
        .select(col("c.person").as("person"), col("i.friend").as("friend"));
    final Dataset<Row> next = closure.union(newFriends).distinct();
    if (useCache) next.cache();           // 1. cache
    nextCount = next.count();             // 2. materializza
    if (useCache) closure.unpersist();    // 3. rimuovi il vecchio
    closure = next;
}
```

### 3.3 Note

- Se l'amicizia è **simmetrica**, aggiungere le coppie invertite **prima del ciclo**.
- Con **cicli nel grafo** compaiono coppie `(A, A)`, eventualmente da filtrare.

---

## 4. API RDD (JavaRDD / JavaPairRDD)

Questa API serve per esercizi come **InvestmentSimulator** e **WordCount**.

### 4.1 Trasformazioni e azioni

| Categoria | Operazioni | Note |
|-----------|------------|------|
| **Trasformazioni** (lazy) | `map`, `flatMap`, `filter`, `mapToPair`, `reduceByKey`, `groupByKey`, `join`, `union`, `distinct` | Costruiscono il lineage, non eseguono il calcolo |
| **Azioni** (eseguono il calcolo) | `count`, `collect`, `reduce`, `take`, `foreach`, `first` | Fanno scattare l'esecuzione |

### 4.2 Wide e narrow

`reduceByKey`, `groupByKey` e `join` causano **shuffle**. Preferisci **`reduceByKey` a `groupByKey`**, perché combina i dati **localmente prima dello shuffle**.

### 4.3 Esempio: conteggio parole

```java
JavaPairRDD<String,Integer> counts = lines
    .flatMap(l -> Arrays.asList(l.split(" ")).iterator())
    .mapToPair(w -> new Tuple2<>(w, 1))
    .reduceByKey(Integer::sum);
```

### 4.4 Media, iterazioni e conversione

- **Media**: calcola `sum / count` con un **cast a `double`**, altrimenti ottieni una divisione intera.
- **Iterazioni su RDD**: applica lo stesso ordine **`cache()` → azione → `unpersist()`** del vecchio RDD.
- **Conversione**: `JavaSparkContext.fromSparkContext(spark.sparkContext())` e `spark.createDataFrame(...)`.

> **⚠️ Attenzione**
>
> Con la divisione tra interi il risultato viene troncato. Eseguire sempre il cast a `double` prima di dividere.

---

## 5. Structured Streaming

### 5.1 Sorgenti

| Sorgente | Colonne prodotte | Uso |
|----------|------------------|-----|
| `socket` | `value` (`String`) | Test con `ncat -lk <porta>` |
| `rate` | `timestamp`, `value` (`long` crescente) | Test con event time |

Per leggere campi da una riga del socket:

```java
Dataset<Row> parsed = lines.select(
    split(col("value"), ",").getItem(0).as("product"),
    split(col("value"), ",").getItem(1).cast("int").as("qty"));
```

> **⚠️ Attenzione**
>
> Con **Spark 4** la modalità **ANSI** è attiva di default: un `cast` non valido **genera un errore** invece di restituire `null`.

### 5.2 Output mode

| Mode | Quando usarla |
|------|---------------|
| `append` | Query **senza aggregazione**. Con aggregazione servono **watermark + window** e l'output compare solo a **finestra chiusa**. |
| `update` | Aggregazioni; emette **solo le righe cambiate**. È la **scelta più sicura per i test**. |
| `complete` | Aggregazioni; **riemette tutto lo stato** a ogni batch. |

### 5.3 Finestre e watermark

```java
Dataset<Row> res = input
    .withWatermark("timestamp", "10 seconds")   // va riassegnato!
    .groupBy(window(col("timestamp"), "30 seconds", "10 seconds"), col("value"))
    .count();
```

- `window(col, dimensione)` crea una finestra **tumbling**.
- `window(col, dimensione, slide)` crea una finestra **sliding**, in cui ogni evento cade in `dimensione/slide` finestre.
- `withWatermark` **restituisce un nuovo Dataset** e va chiamato **prima dell'aggregazione**.
- Se nel `groupBy` **non c'è una colonna temporale**, il watermark **non ha effetto** e lo stato **cresce senza limiti**.

> **⚠️ Attenzione**
>
> Il risultato di `withWatermark(...)` deve essere assegnato a una variabile (o concatenato nella stessa catena): chiamarlo senza riassegnare il Dataset lo rende inefficace.

### 5.4 Join

- **Stream-static** (EventEnrichment): `stream.join(staticDf, "key")`. Supporta **inner** e **left outer** con lo **stream a sinistra**.
- **Stream-stream** (Cities Q4): serve il **watermark su entrambi i lati** e, per l'outer join, una **condizione temporale**. Altrimenti lo stato cresce senza limiti.

### 5.5 Avvio e terminazione

```java
StreamingQuery q = df.writeStream().outputMode("update").format("console").start();
q.awaitTermination();                      // una query
spark.streams().awaitAnyTermination();     // più query insieme
spark.close();                             // dopo l'await
```

- Tutte le query vanno **definite e avviate (`start()`) prima** di bloccarti sull'await. Con più query, `awaitTermination()` su una sola **blocca le altre**.
- Avvia `ncat` **prima** dell'applicazione e verifica che la **porta coincida** con quella del codice.
- Per i test con più query, **avviane una alla volta**.

---

## 6. Errori da non fare

| Errore | Correzione |
|--------|------------|
| `sum("x").as("tot")` sul Dataset | `.agg(sum("x").as("tot"))` |
| `withWatermark(...)` non riassegnato | Assegna il risultato a una variabile |
| `writeStream().window()` | `window()` va nel `groupBy`, prima di `writeStream()` |
| `union` con colonne diverse | Seleziona le stesse colonne, nello stesso ordine |
| `toDF("a")` su Dataset con più colonne | Il numero di nomi deve coincidere con le colonne |
| `append` con aggregazione senza watermark | Usa `update` oppure aggiungi watermark e window |
| `close()` prima di `awaitTermination()` | `close()` sempre dopo |
| Cast intero → divisione intera | Usa `cast("double")` o `(double)` |
| Join ambiguo | Usa il join per nome o gli alias |

> **⚠️ Promemoria finale**
>
> Gli errori più frequenti derivano da tre cause: nomi di colonna non riferiti correttamente dopo aggregazioni e join, `withWatermark` non riassegnato, e ordine errato delle operazioni di cache e terminazione dello streaming.