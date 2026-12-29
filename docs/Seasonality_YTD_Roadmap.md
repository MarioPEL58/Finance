# 📈 Seasonality YTD

## Roadmap di sviluppo

**Obiettivo:** ampliare le funzionalità di Seasonality YTD per analizzare stagionalità, rendimenti storici, rischio e scenari probabilistici.

L'applicazione deve mantenere un'interfaccia semplice, intuitiva e multilingua.

---

## 📋 1. Funzionalità future

| Priorità | Funzionalità | Utilità | Difficoltà | Stato |
|---|---|---|---|---|
| ⭐⭐⭐ | Analisi stagionalità mensile | Individuare i mesi storicamente migliori e peggiori | Bassa | ✅ Completato |
| ⭐⭐⭐ | Drawdown storico | Misurare le perdite rispetto ai massimi precedenti | Bassa | ✅ Completato |
| ⭐⭐⭐ | Rolling Returns | Analizzare rendimenti mobili con orizzonti personalizzabili da 1 a 20 anni | Media | ✅ Completato |
| ⭐⭐⭐ | Confronto con benchmark | Confrontare portafoglio e indice di riferimento | Media | ⬜ Da fare |
| ⭐⭐⭐ | Probabilità di rendimento positivo | Stimare la frequenza degli scenari positivi nelle simulazioni | Bassa | ⬜ Da fare |
| ⭐⭐ | Volatilità storica | Misurare la variabilità dei rendimenti | Bassa | ⬜ Da fare |
| ⭐⭐ | Calendario stagionale | Visualizzare i rendimenti per mese e anno | Media | ⬜ Da fare |
| ⭐⭐ | Analisi dei periodi negativi | Studiare durata e recupero dei drawdown | Media | ⬜ Da fare |
| ⭐⭐ | Confronto tra portafogli | Confrontare diverse allocazioni | Media | ⬜ Da fare |
| ⭐⭐ | Esportazione Excel/PDF | Scaricare analisi, grafici e statistiche | Media | ⬜ Da fare |

> Le difficoltà sono indicative e potranno essere aggiornate durante lo sviluppo.

---

## ✅ 2. Funzionalità implementate

### Analisi finanziaria

- [x] Download prezzi storici da Yahoo Finance
- [x] Analisi dei rendimenti YTD
- [x] Rendimenti mensili
- [x] Heatmap mensile
- [x] Heatmap cumulata
- [x] Statistiche annuali
- [x] CAGR
- [x] Percentuale anni positivi
- [x] Nuovi massimi annuali
- [x] Scatter nuovi massimi vs rendimento
- [x] Conversione EUR/USD

### Portfolio Builder

- [x] Inserimento ticker singoli
- [x] Formule di portafoglio con pesi
- [x] Portafogli predefiniti
- [x] Modifica ticker e pesi
- [x] Ricerca ISIN
- [x] Sostituzione ISIN con ticker Yahoo
- [x] Controllo della somma dei pesi

### Monte Carlo

- [x] Simulazioni Block Bootstrap
- [x] Numero simulazioni configurabile
- [x] Dimensione blocchi configurabile
- [x] Orizzonte simulazione configurabile
- [x] Distribuzione rendimenti simulati
- [x] Rendimento cumulato
- [x] Rendimento annualizzato per orizzonti superiori a 252 sedute
- [x] Percentili 5% e 95%
- [x] Grafico delle traiettorie simulate
- [x] Bande di probabilità
- [x] Help metodologico

### Interfaccia

- [x] Italiano
- [x] Inglese
- [x] Tedesco
- [x] Traduzioni centralizzate in `app_config.toml`
- [x] Selettore lingua
- [x] Gestione degli strumenti con storico breve
- [x] Visualizzazione dei rendimenti parziali


### Qualità del software

- [x] Separazione tra `services/` e `components/`
- [x] Configurazione TOML
- [x] Introduzione di pytest
- [x] Test automatici della configurazione
- [x] Test automatici del Drawdown storico (10 passed)
- [x] Test automatici dei Rolling Returns (23 passed)
- [x] Test di compatibilità con quotazioni settimanali
- [x] Test della tolleranza temporale

---

## 🚀 3. Piano di sviluppo

### Fase 1 - Analisi della stagionalità

**Stato:** ✅ Completato

**Obiettivo:** approfondire il comportamento storico dei rendimenti mensili.

- [x] Calcolo rendimento medio per mese
- [x] Calcolo rendimento mediano per mese
- [x] Percentuale mesi positivi
- [x] Numero osservazioni per mese
- [x] Identificazione mese migliore
- [x] Identificazione mese peggiore
- [x] Identificazione mese più frequentemente positivo
- [x] Identificazione mese meno frequentemente positivo
- [x] Grafico rendimenti medi mensili
- [x] Colori coerenti con il grafico YTD
- [x] Visualizzazione in expander
- [x] Traduzioni IT/EN/DE

**Priorità:** Alta  
**Risultato:** Funzionalità completata.

---

### Fase 2 - Analisi del rischio

**Obiettivo:** misurare il rischio storico degli strumenti e dei portafogli.

#### Drawdown

**Stato:** ✅ Completato sul branch `dev`

- [x] Grafico drawdown storico
- [x] Maximum Drawdown
- [x] Maximum Drawdown ultimi 12 mesi
- [x] Drawdown corrente
- [x] Durata del drawdown corrente
- [x] Tempo massimo di recupero
- [x] Durata dell'ultimo recupero
- [x] Tre marcatori sul grafico
- [x] Tooltip e legenda IT/EN/DE
- [x] Help metodologico IT/EN/DE
- [x] Test automatici con pytest (10 passed)

**Risultato:** Funzionalità completata e verificata in locale.

**Pubblicazione:** Non ancora rilasciata su `main`.

#### Volatilità

- [ ] Volatilità annualizzata
- [ ] Volatilità rolling
- [ ] Confronto rischio/rendimento


#### Rolling Returns

**Stato:** ✅ Completato sul branch `dev`

**Obiettivo:** analizzare i rendimenti storici su periodi mobili con orizzonti temporali personalizzabili.

### Funzionalità implementate

- [x] Selezione dell'orizzonte da 1 a 20 anni
- [x] Calcolo basato sugli anni di calendario
- [x] Supporto alle quotazioni giornaliere e settimanali
- [x] Ricerca della quotazione iniziale precedente o coincidente
- [x] Tolleranza massima di 10 giorni di calendario
- [x] Rendimento cumulato
- [x] Rendimento annualizzato sulla durata effettiva
- [x] Rendimento medio
- [x] Rendimento mediano
- [x] Rendimento minimo
- [x] Rendimento massimo
- [x] Percentuale dei periodi mobili positivi
- [x] Numero di periodi mobili analizzati
- [x] Grafico storico dei Rolling Returns
- [x] Gestione degli storici insufficienti
- [x] Interfaccia multilingua IT/EN/DE
- [x] Help metodologico
- [x] Test automatici pytest (23 passed)

### Metodologia

I rendimenti vengono calcolati utilizzando periodi mobili
basati sugli anni di calendario.

La funzione utilizza l'ultima quotazione disponibile
precedente o coincidente con la data iniziale teorica,
con una tolleranza massima di 10 giorni.

Non vengono interpolati prezzi intermedi.

I rendimenti annualizzati utilizzano la durata effettiva
del periodo analizzato.

Le finestre mobili possono sovrapporsi e non rappresentano
osservazioni statisticamente indipendenti.

**Risultato:** Funzionalità completata e verificata in locale.

**Pubblicazione:** Non ancora rilasciata su `main`.

---

### Fase 3 - Analisi comparativa

**Obiettivo:** confrontare strumenti e portafogli.

#### Benchmark

- [ ] Selezione benchmark
- [ ] Confronto rendimenti cumulati
- [ ] Confronto CAGR
- [ ] Confronto volatilità
- [ ] Confronto Maximum Drawdown
- [ ] Correlazione con benchmark

#### Portafogli

- [ ] Confronto tra due portafogli
- [ ] Confronto rendimenti annuali
- [ ] Confronto rischio/rendimento
- [ ] Grafico andamento normalizzato
- [ ] Utilizzo dello stesso periodo storico

**Priorità:** Alta

---

### Fase 4 - Analisi probabilistica

**Obiettivo:** ampliare le informazioni ricavate dalle simulazioni Monte Carlo.

- [ ] Probabilità di rendimento positivo
- [ ] Probabilità di raggiungere un rendimento obiettivo
- [ ] Probabilità di perdita superiore a una soglia
- [ ] Distribuzione dei risultati per diversi orizzonti
- [ ] Confronto tra scenari simulati

> Le probabilità ottenute dalle simulazioni rappresentano frequenze simulate, non garanzie sui rendimenti futuri.

**Priorità:** Alta

---

### Fase 5 - Visualizzazione ed esportazione

**Obiettivo:** migliorare la presentazione e la condivisione delle analisi.

#### Calendario stagionale

- [ ] Calendario dei rendimenti mensili
- [ ] Evidenziazione mesi positivi e negativi
- [ ] Confronto visivo tra anni

#### Esportazione

- [ ] Download tabelle CSV
- [ ] Download Excel
- [ ] Esportazione grafici
- [ ] Report PDF
- [ ] Report riepilogativo del portafoglio

**Priorità:** Media

---

## 🛠️ 4. Principi di sviluppo

Durante lo sviluppo mantenere i seguenti criteri:

1. Non modificare i calcoli finanziari esistenti senza verificarli.
2. Separare la logica finanziaria dall'interfaccia Streamlit.
3. Utilizzare `services/` per i calcoli.
4. Utilizzare `components/` per la visualizzazione.
5. Centralizzare le traduzioni in `app_config.toml`.
6. Mantenere il supporto IT/EN/DE.
7. Aggiungere test automatici con pytest.
8. Testare localmente prima del rilascio.
9. Utilizzare Git per tracciare le modifiche.
10. Implementare una funzionalità alla volta.

---

## 🎯 5. Prossima funzionalità

### Confronto con benchmark

**Stato:** ⬜ Da sviluppare

**Obiettivo:** confrontare le performance storiche di uno strumento o portafoglio con un benchmark di riferimento, utilizzando lo stesso periodo temporale e la stessa valuta.

#### Funzionalità previste

- [ ] Selezione del benchmark tramite ticker Yahoo Finance
- [ ] Download dello storico del benchmark
- [ ] Conversione nella valuta selezionata (EUR/USD)
- [ ] Allineamento delle date tra portafoglio e benchmark
- [ ] Normalizzazione dei valori iniziali
- [ ] Grafico comparativo dei rendimenti cumulati
- [ ] Confronto dei rendimenti annualizzati (CAGR)
- [ ] Confronto della volatilità annualizzata
- [ ] Confronto del Maximum Drawdown
- [ ] Calcolo della correlazione
- [ ] Calcolo della sovraperformance rispetto al benchmark

#### Visualizzazione prevista

- [ ] Expander dedicato al confronto
- [ ] Selettore del benchmark
- [ ] Grafico con due curve normalizzate
- [ ] Tabella comparativa dei KPI
- [ ] Indicazione del periodo storico comune
- [ ] Help metodologico IT/EN/DE

#### Requisiti tecnici

- Riutilizzare la serie `close` del portafoglio
- Utilizzare i servizi Yahoo Finance e di conversione valutaria esistenti
- Confrontare i dati sullo stesso periodo temporale
- Gestire benchmark con storico insufficiente
- Non modificare i prezzi originali
- Separare calcoli e visualizzazione
- Supportare italiano, inglese e tedesco
- Aggiungere test automatici con pytest

**Priorità:** Alta

**Branch di sviluppo:** `dev`

---

| Funzionalità | Stato | Note |
|---|---|---|
| Analisi stagionalità mensile | ✅ Completato | Tabella, grafico, 4 KPI, IT/EN/DE |
| Drawdown storico | ✅ Completato | 6 KPI, grafico, 3 marcatori, help IT/EN/DE, 10 test |
| Rolling Returns | ✅ Completato | Orizzonti 1-20 anni, 6 KPI, grafico, help IT/EN/DE, 23 test |
| Confronto benchmark | ⬜ Da fare | |
| Probabilità Monte Carlo | ⬜ Da fare | |

## 📌 Legenda

- ⬜ Da fare
- 🔄 In sviluppo
- ✅ Completato
- ⏸️ Sospeso

---

**Progetto:** Seasonality YTD  
**Documentazione:** `docs/ROADMAP.md`