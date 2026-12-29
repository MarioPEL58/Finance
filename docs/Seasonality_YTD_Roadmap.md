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
| ⭐⭐⭐ | Rolling Returns | Analizzare rendimenti mobili a 1, 3 e 5 anni | Media | ⬜ Da fare |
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
- [ ] Ampliamento dei test automatici
- [ ] Test automatici dei calcoli finanziari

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

- [ ] Rendimenti rolling a 1 anno
- [ ] Rendimenti rolling a 3 anni
- [ ] Rendimenti rolling a 5 anni
- [ ] Rendimento rolling minimo
- [ ] Rendimento rolling massimo
- [ ] Rendimento rolling mediano
- [ ] Percentuale periodi positivi

**Priorità:** Alta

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

### Rolling Returns

**Stato:** ⬜ Da sviluppare

**Obiettivo:** analizzare i rendimenti mobili degli strumenti e dei portafogli su differenti orizzonti temporali.

#### Indicatori previsti

- [ ] Rendimenti rolling a 1 anno
- [ ] Rendimenti rolling a 3 anni
- [ ] Rendimenti rolling a 5 anni
- [ ] Rendimento minimo
- [ ] Rendimento massimo
- [ ] Rendimento mediano
- [ ] Percentuale periodi positivi
- [ ] Grafico storico dei rendimenti rolling

#### Requisiti tecnici

- Utilizzare la serie storica `close`
- Non modificare i prezzi originali
- Distinguere rendimenti cumulati e annualizzati
- Gestire gli storici insufficienti
- Supportare italiano, inglese e tedesco
- Aggiungere test automatici

**Priorità:** Alta

---

| Funzionalità | Stato | Note |
|---|---|---|
| Analisi stagionalità mensile | ✅ Completato | Tabella, grafico, 4 KPI, IT/EN/DE |
| Drawdown storico | ✅ Completato | 6 KPI, grafico, 3 marcatori, help IT/EN/DE, 10 test superati |
| Rolling Returns | ⬜ Da fare | Prossimo sviluppo |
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