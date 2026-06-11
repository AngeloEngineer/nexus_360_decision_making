# NEXUS-360° — Plateforme Fédérée d'Intelligence Décisionnelle en Temps Réel

> **Transformer la masse de données hétérogènes d'une entreprise en recommandations actionnables — exprimées en langage naturel, à l'oral ou à l'écrit — grâce à une IA générative intégrée, un score de confiance et une traçabilité complète des sources.**

---

## Table des matières

1. [Vision & Problème résolu](#1-vision--problème-résolu)
2. [Proposition de valeur unique](#2-proposition-de-valeur-unique)
3. [Architecture technique](#3-architecture-technique)
4. [Rôle de chaque base de données](#4-rôle-de-chaque-base-de-données)
5. [Fonctionnalités clés](#5-fonctionnalités-clés)
6. [IA Générative — NEXUS-AI Voice & Text](#6-ia-générative--nexus-ai-voice--text)
7. [Stack technologique complète](#7-stack-technologique-complète)
8. [Cas d'usage métier](#8-cas-dusage-métier)
9. [Structure du projet](#9-structure-du-projet)
10. [Installation & Démarrage rapide](#10-installation--démarrage-rapide)
11. [API Reference (aperçu)](#11-api-reference-aperçu)
12. [Roadmap](#12-roadmap)
13. [Contribuer](#13-contribuer)
14. [Licence](#14-licence)

---

## 1. Vision & Problème résolu

### Le problème

Dans un grand business (retail, finance, logistique, industrie), les données critiques sont **siloées** dans des systèmes hétérogènes :

- Les transactions financières vivent dans SQL Server
- Les profils clients dans MongoDB
- Les logs opérationnels dans Elasticsearch
- Les métriques IoT dans Cassandra
- Les sessions utilisateurs dans Redis
- Les données RH et opérationnelles dans PostgreSQL

Les décideurs naviguent entre **5 à 10 outils différents** pour construire manuellement une vision globale — processus lent, sujet aux erreurs, et qui manque les **corrélations inter-sources** qui génèrent la vraie valeur décisionnelle.

### La solution NEXUS-360°

NEXUS-360° est une **plateforme web/mobile** qui fédère ces six moteurs en une couche d'analyse unifiée. Son innovation principale est le **Decision Scoring Engine** : un moteur qui corrèle automatiquement les signaux à travers toutes les sources, génère des recommandations contextualisées avec un **score de confiance (0–100%)** et une **traçabilité complète** (quelle donnée, de quelle source, à quel moment a influencé la recommandation).

---

## 2. Proposition de valeur unique

| Problème actuel | Ce que fait NEXUS-360° |
|---|---|
| Données siloées dans 6+ systèmes | Fédération unifiée avec requêtage cross-source |
| Dashboards statiques | Recommandations actionnables avec score de confiance |
| Corrélations manquées entre silos | Moteur de corrélation PySpark multi-source en temps réel |
| Décisions sans traçabilité | Audit trail complet : quelle donnée a influencé quelle décision |
| Alertes bruitées | Filtrage par score de confiance et contexte métier |
| Pas de simulation | Moteur de scénarios "what-if" sur données fédérées |
| Rapports techniques illisibles | IA générative (Llama 3.3 70B) traduit les insights en langage naturel |
| Décideurs sans les mains libres | Mode vocal : recommandations lues à voix haute via synthèse TTS |

---

## 3. Architecture technique

```
┌─────────────────────────────────────────────────────────────────┐
│                     SOURCES DE DONNÉES                          │
│     ERP · CRM · IoT · Réseaux sociaux · APIs · Logs            │
└───────────────────────────┬─────────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│              COUCHE D'INGESTION                                  │
│         Apache Kafka (streaming) + Apache Spark (batch)         │
│         ETL/ELT normalisé · Schéma registry (Avro)              │
└──────┬──────────┬──────────┬──────────┬──────────┬──────────────┘
       │          │          │          │          │          │
┌──────▼──┐ ┌────▼────┐ ┌───▼────┐ ┌───▼────┐ ┌──▼──┐ ┌────▼────┐
│SQL      │ │Postgre  │ │MongoDB │ │Cassand.│ │Redis│ │ELK      │
│Server   │ │SQL      │ │        │ │        │ │     │ │Stack    │
│Transact.│ │Relation.│ │JSON    │ │Séries  │ │Cache│ │Logs     │
│financ.  │ │opérat.  │ │non str.│ │tempor. │ │RT   │ │recherche│
└──────┬──┘ └────┬────┘ └───┬────┘ └───┬────┘ └──┬──┘ └────┬────┘
       └─────────┴──────────┴──────────┴──────────┴─────────┘
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│              MOTEUR ANALYTIQUE FÉDÉRÉ                           │
│    PySpark · Spark MLlib · NLP Pipeline · Feature Engineering   │
│    Corrélation cross-sources · Modèles prédictifs (RF, LSTM)    │
└───────────────────────────┬─────────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│              DECISION SCORING ENGINE  ★ (innovation clé)        │
│    Score de confiance · Alertes contextualisées                 │
│    Traçabilité des sources · Recommandations actionnables       │
│    Moteur "what-if" · Priorisation par impact business          │
└───────────────────────────┬─────────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│        NEXUS-AI — COUCHE IA GÉNÉRATIVE  ✨ (nouveau)            │
│    LLM  : Llama 3.3 70B via Groq API (gratuit, 200-350 tok/s)   │
│    STT  : Whisper large-v3 via Groq (2 000 req/jour gratuit)    │
│    TTS  : Bark / Suno (open source, multilingue, 0€)            │
│    Recommandations en langage naturel · Mode vocal interactif   │
│    Chatbot décisionnel · Résumés narratifs · Q&A sur les données│
└───────────────────────────┬─────────────────────────────────────┘
                            │
┌───────────────────────────▼─────────────────────────────────────┐
│              INTERFACE WEB / MOBILE                             │
│    React (web) · React Native (mobile)                          │
│    API REST + GraphQL · WebSocket (alertes push temps réel)     │
│    Dashboards interactifs · Lecteur vocal intégré               │
└─────────────────────────────────────────────────────────────────┘
```

---

## 4. Rôle de chaque base de données

### SQL Server — Intelligence financière
Stocke les transactions, la comptabilité analytique, les budgets et les indicateurs financiers structurés. NEXUS-360° y puise pour détecter les anomalies de facturation, les dérives budgétaires et les opportunités de réduction de coûts.

**Exemple de signal décisionnel :** *"Dépenses marketing +18% vs budget Q3 alors que le CA recule — corrélation détectée avec baisse des leads entrants (MongoDB CRM). Recommandation : réévaluer l'allocation budgétaire. Score : 87%."*

---

### PostgreSQL — Référentiel opérationnel
Base relationnelle principale pour les données RH, la gestion des stocks, les fournisseurs et les contrats. Sert de source de vérité pour les entités métier (produits, employés, entités légales).

**Exemple de signal décisionnel :** *"Taux de rupture de stock +22% sur 3 références clés — croisé avec Cassandra (IoT entrepôt) et SQL Server (ventes). Recommandation : déclencher réapprovisionnement fournisseur B. Score : 92%."*

---

### MongoDB — Voix du client & données non structurées
Stocke les profils clients enrichis, les historiques d'interaction, les avis produits, les résultats d'enquêtes et les données JSON provenant d'APIs tierces (réseaux sociaux, partenaires).

**Exemple de signal décisionnel :** *"Sentiment client négatif en hausse sur 5 jours (NLP sur avis MongoDB) coïncide avec une mise à jour produit (logs ELK). Recommandation : rollback fonctionnalité X ou communication proactive. Score : 79%."*

---

### Cassandra — Capteurs IoT & séries temporelles
Gère les flux massifs de données temporelles : capteurs de production, métriques machines, données de géolocalisation de flotte, et tout signal à haute fréquence d'écriture.

**Exemple de signal décisionnel :** *"Vibration anormale détectée sur ligne de production 3 (IoT Cassandra) — pattern correspondant à une panne survenue il y a 8 mois. Recommandation : maintenance préventive sous 48h. Score : 94%."*

---

### Redis — Intelligence en temps réel
Cache hautes performances pour les sessions utilisateurs, les résultats de calculs récents, les limites de taux API et les données nécessitant une latence < 5ms. Alimente les alertes push instantanées.

**Rôle dans le système :** Redis est la mémoire vive de NEXUS-360°. Il permet aux alertes décisionnelles critiques d'atteindre les décideurs en moins d'une seconde après détection.

---

### ELK Stack (Elasticsearch + Logstash + Kibana)
Indexe et analyse les logs applicatifs, les traces d'accès, les événements de sécurité et les flux textuels non structurés. Logstash normalise les entrées ; Elasticsearch permet la recherche plein texte en millisecondes.

**Exemple de signal décisionnel :** *"Pics d'erreurs 500 sur l'API de paiement (Elasticsearch) corrélés avec une chute du taux de conversion (SQL Server). Recommandation : escalade équipe technique priorité P1. Score : 98%."*

---

## 5. Fonctionnalités clés

### 5.1 Decision Scoring Engine
Le cœur innovant de la plateforme. Pour chaque signal détecté :

- **Score de confiance (0–100%)** basé sur la cohérence des sources, la fraîcheur des données et les modèles ML entraînés
- **Impact business estimé** (€, % CA, risque opérationnel)
- **Traçabilité complète** : graphe de provenance des données ayant contribué à la décision
- **Priorisation automatique** : tri des recommandations par urgence × impact

```json
{
  "decision_id": "DEC-2024-08-1547",
  "title": "Risque de rupture supply chain — Fournisseur C",
  "score": 91,
  "impact_estimated": "€ 240 000 (manque à gagner 30j)",
  "urgency": "HIGH",
  "recommendation": "Activer fournisseur alternatif D immédiatement",
  "sources": [
    { "db": "cassandra", "table": "iot_warehouse_sensors", "weight": 0.35 },
    { "db": "postgresql", "table": "suppliers", "weight": 0.30 },
    { "db": "sql_server", "table": "sales_orders", "weight": 0.25 },
    { "db": "elasticsearch", "index": "logistics_logs", "weight": 0.10 }
  ],
  "generated_at": "2024-08-15T14:32:07Z"
}
```

### 5.2 Requêtage fédéré unifié
Une seule interface de requête (DSL maison ou GraphQL) qui traduit et orchestre automatiquement les requêtes vers les bons moteurs de stockage.

```graphql
query DecisionContext($period: DateRange!, $domain: BusinessDomain!) {
  federatedInsight(period: $period, domain: $domain) {
    financialSignals { source: "sql_server", kpis }
    customerSignals  { source: "mongodb",    sentiment, churnRisk }
    operationalKPIs  { source: "postgresql", stockLevel, hrMetrics }
    iotAlerts        { source: "cassandra",  anomalies }
    realtimeScore    { source: "redis",      liveMetrics }
    systemHealth     { source: "elk",        errorRate, latency }
    decisionScore
    recommendations { title, score, impact, traceability }
  }
}
```

### 5.3 Alertes intelligentes & push temps réel
- Alertes push sur mobile et web via WebSocket (Redis Pub/Sub)
- Filtrage par seuil de score de confiance configurable par rôle
- Escalade automatique selon la hiérarchie décisionnelle

### 5.4 Moteur de simulation "What-If"
Permet aux décideurs de simuler l'impact d'une décision avant de l'appliquer, en rejouant les modèles ML sur des hypothèses modifiées (ex : *"Que se passe-t-il si je réduis le budget marketing de 15% ?"*).

### 5.5 Rapports auto-générés
Génération automatique de rapports PDF/HTML périodiques (quotidiens, hebdomadaires, mensuels) compilant les décisions, leur exécution et leurs résultats mesurés.

---

## 6. IA Générative — NEXUS-AI Voice & Text

C'est la couche qui transforme NEXUS-360° d'un système analytique en un véritable **assistant décisionnel conversationnel**. Baptisée **NEXUS-AI**, elle s'appuie exclusivement sur des modèles gratuits et open source.

### 6.1 Choix des modèles — Pourquoi Llama 3.3 70B via Groq ?

| Critère | Llama 3.3 70B / Groq | Alternatives envisagées |
|---|---|---|
| Coût | **100% gratuit** (free tier) | GPT-4o : payant · Mistral Medium : payant |
| Vitesse | **200–350 tokens/s** (LPU Groq) | GPU standard : 30–80 tok/s |
| Qualité | Excellente pour le raisonnement métier | Comparable à GPT-3.5 Turbo |
| Contexte | 128 000 tokens (rapports longs) | Gemma 2 9B : seulement 8K |
| Quota gratuit | 30 req/min · 6 000 tok/min · 1 000 req/jour | — |
| Langue | Multilingue, bon niveau de français | — |

> **Comment obtenir la clé Groq gratuitement :** créer un compte sur [console.groq.com](https://console.groq.com) → API Keys → Create Key. Aucune carte bancaire requise.

### 6.2 Pipeline vocal complet (STT → LLM → TTS)

```
Utilisateur parle
       │
       ▼
┌─────────────────────────┐
│  STT — Whisper (Groq)   │  ← Transcription audio → texte
│  Modèle : whisper-large │    2 000 req/jour gratuit
│  Latence : ~1-2s        │    Français natif, 100+ langues
└──────────┬──────────────┘
           │ texte transcrit
           ▼
┌─────────────────────────────────────────────────────┐
│  LLM — Llama 3.3 70B (Groq API)                     │
│  Prompt système : contexte décisionnel NEXUS-360°    │
│  Données injectées : insights fédérés du moteur      │
│  Sortie : recommandation en langage naturel          │
│  Latence : ~0.5–2s pour 200 tokens (200–350 tok/s)  │
└──────────────────────────┬──────────────────────────┘
           │ texte généré
           ▼
┌─────────────────────────┐
│  TTS — Bark (Suno)      │  ← Texte → Audio MP3/WAV
│  Open source, gratuit   │    Multilingue, voix naturelle
│  Hébergé localement     │    pip install suno-bark
│  ou via Hugging Face    │
└──────────┬──────────────┘
           │ audio
           ▼
    Haut-parleur / Écouteurs
```

### 6.3 Fonctionnalités NEXUS-AI

**Mode texte — Chatbot décisionnel**

L'utilisateur tape une question en langage naturel ; NEXUS-AI interroge le Decision Scoring Engine, récupère les insights pertinents et génère une réponse structurée.

```
Utilisateur : "Quels sont les risques majeurs sur notre supply chain ce mois-ci ?"

NEXUS-AI : "J'ai analysé 4 sources de données pour vous. Trois signaux préoccupants
ont été détectés :

1. Fournisseur C — Score de risque : 91/100 (CRITIQUE)
   Capteurs IoT entrepôt indiquent des stocks sous le seuil minimal depuis 6 jours.
   Croisé avec les commandes en cours (SQL Server), un manque à gagner potentiel
   de 240 000€ est estimé sur 30 jours. Action recommandée : activer le fournisseur
   alternatif D sous 48h.

2. [...]

Souhaitez-vous que je génère un rapport PDF ou que je détaille l'un de ces points ?"
```

**Mode vocal — Briefing décisionnel matinal**

Au démarrage, NEXUS-AI lit à voix haute un résumé des alertes critiques de la nuit — idéal pour les dirigeants en déplacement ou en réunion.

**Mode Q&A analytique**

Posez des questions sur les données fédérées en langage naturel ; NEXUS-AI orchestre la requête cross-bases et reformule le résultat de façon compréhensible.

```
"Quel est le taux de churn prévu pour le prochain trimestre ?"
"Montre-moi les anomalies détectées sur la ligne de production 3 la semaine passée."
"Compare les performances régionales de nos équipes commerciales."
```

**Rapports narratifs automatiques**

Au lieu d'un PDF de tableaux, NEXUS-AI génère un rapport en prose journalistique, lisible par n'importe quel décideur sans formation technique.

### 6.4 Intégration technique

```python
# backend/ai_layer/nexus_ai.py

from groq import Groq
import os

client = Groq(api_key=os.environ["GROQ_API_KEY"])

SYSTEM_PROMPT = """Tu es NEXUS-AI, l'assistant décisionnel de la plateforme NEXUS-360°.
Tu analyses des données d'entreprise provenant de sources fédérées (SQL Server, PostgreSQL,
MongoDB, Cassandra, Redis, Elasticsearch) et tu génères des recommandations claires,
actionnables et en langage naturel pour des décideurs non-techniques.
Sois précis, concis, et toujours orienté action. Cite tes sources de données."""

def generate_recommendation(decision_context: dict) -> str:
    """Génère une recommandation en langage naturel à partir d'un contexte décisionnel."""
    user_prompt = f"""
    Voici les insights détectés par le Decision Scoring Engine :
    {decision_context}

    Génère une recommandation claire, structurée et actionnelle pour le décideur.
    """
    response = client.chat.completions.create(
        model="llama-3.3-70b-versatile",
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user",   "content": user_prompt}
        ],
        max_tokens=800,
        temperature=0.3,    # Faible température pour des réponses factuelles
        stream=True         # Streaming pour une UX fluide
    )
    return response


def transcribe_audio(audio_file_path: str) -> str:
    """Transcrit un fichier audio en texte via Whisper sur Groq."""
    with open(audio_file_path, "rb") as audio_file:
        transcription = client.audio.transcriptions.create(
            file=audio_file,
            model="whisper-large-v3",
            language="fr",
            response_format="text"
        )
    return transcription


def text_to_speech(text: str, output_path: str = "response.wav"):
    """Convertit du texte en audio via Bark (Suno) — exécuté localement."""
    from bark import SAMPLE_RATE, generate_audio, preload_models
    from scipy.io.wavfile import write as write_wav

    preload_models()
    audio_array = generate_audio(text, history_prompt="v2/fr_speaker_0")
    write_wav(output_path, SAMPLE_RATE, audio_array)
    return output_path
```

### 6.5 Variables d'environnement NEXUS-AI

```env
# IA Générative — Groq (gratuit)
GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxxxxxxxxxxxx   # console.groq.com
GROQ_LLM_MODEL=llama-3.3-70b-versatile
GROQ_STT_MODEL=whisper-large-v3

# TTS — Bark (local ou Hugging Face)
BARK_USE_SMALL_MODELS=false          # true = plus rapide, moins qualitatif
BARK_SPEAKER_VOICE=v2/fr_speaker_0   # voix française

# Configuration NEXUS-AI
AI_MAX_TOKENS=800
AI_TEMPERATURE=0.3
AI_STREAM_ENABLED=true
AI_VOICE_ENABLED=true
AI_LANGUAGE=fr
```

---

## 7. Stack technologique complète

### Backend
| Composant | Technologie | Rôle |
|---|---|---|
| API principale | FastAPI (Python) | REST + GraphQL (Strawberry) |
| Moteur analytique | PySpark 3.x | Traitement distribué, ML, feature engineering |
| Orchestration | Apache Airflow | Planification des pipelines batch |
| Streaming | Apache Kafka | Ingestion temps réel |
| Message broker | Redis Pub/Sub | Alertes push |
| Auth | Keycloak | SSO, RBAC, OAuth2 |

### IA Générative — NEXUS-AI (100% gratuit)
| Composant | Modèle / Service | Rôle | Coût |
|---|---|---|---|
| LLM | Llama 3.3 70B (Groq API) | Génération de recommandations textuelles | Gratuit |
| STT (Speech-to-Text) | Whisper large-v3 (Groq API) | Transcription vocale → texte | Gratuit |
| TTS (Text-to-Speech) | Bark / Suno (open source) | Synthèse vocale des recommandations | Gratuit |
| SDK Python | `groq` (PyPI) | Client officiel Groq | Gratuit |
| SDK TTS | `suno-bark` (PyPI) | Génération audio locale | Gratuit |

### Bases de données fédérées
| Moteur | Version | Usage principal |
|---|---|---|
| SQL Server | 2022 | Données financières transactionnelles |
| PostgreSQL | 15+ | Référentiel relationnel opérationnel |
| MongoDB | 7.x | Documents JSON, profils clients |
| Cassandra | 4.x | Séries temporelles, IoT |
| Redis | 7.x | Cache, sessions, Pub/Sub |
| Elasticsearch | 8.x (ELK) | Logs, recherche plein texte |

### Frontend
| Composant | Technologie |
|---|---|
| Application web | React 18 + TypeScript |
| Application mobile | React Native |
| Graphiques | Apache ECharts / Recharts |
| État global | Redux Toolkit + RTK Query |
| Temps réel | Socket.IO client |

### Infrastructure
| Composant | Technologie |
|---|---|
| Conteneurisation | Docker + Docker Compose |
| Orchestration (prod) | Kubernetes (Helm charts fournis) |
| CI/CD | GitHub Actions |
| Monitoring | Prometheus + Grafana |
| Traçabilité données | Apache Atlas / OpenLineage |

---

## 8. Cas d'usage métier

### Retail & Distribution
- Prévision de ruptures de stock croisée IoT + ventes + météo externe
- Détection précoce de fraude (comportements anormaux cross-sources)
- Optimisation dynamique des prix selon demande temps réel

### Finance & Banque
- Scoring de risque crédit multi-dimensionnel (comportemental + financier + marché)
- Détection d'anomalies réglementaires en temps réel
- Reporting prudentiel automatisé avec traçabilité complète

### Industrie & Manufacturing
- Maintenance prédictive basée sur corrélation IoT + historique pannes + météo
- Optimisation de la chaîne logistique (fournisseurs × stocks × demande)
- Tableau de bord ESG automatisé (énergie, CO₂, déchets)

### Télécommunications
- Prédiction du churn client (comportement + facturation + incidents réseau)
- Optimisation de la capacité réseau selon usage temps réel
- Détection proactive des incidents avant impact client

---

## 9. Structure du projet

```
nexus-360/
├── backend/
│   ├── api/                    # FastAPI — routes REST & GraphQL
│   ├── federation/             # Couche d'abstraction multi-DB
│   │   ├── connectors/         # Connecteurs SQL Server, PG, Mongo, Cassandra, Redis, ELK
│   │   ├── query_router.py     # Routage intelligent des requêtes fédérées
│   │   └── schema_registry.py  # Registre de schémas unifiés
│   ├── analytics/              # Moteur PySpark
│   │   ├── pipelines/          # Pipelines Spark (batch & streaming)
│   │   ├── ml_models/          # Modèles ML (RF, LSTM, NLP)
│   │   └── feature_store/      # Store de features partagées
│   ├── decision_engine/        # Decision Scoring Engine
│   │   ├── scorer.py           # Calcul du score de confiance
│   │   ├── correlator.py       # Corrélation cross-sources
│   │   ├── recommender.py      # Génération des recommandations
│   │   └── tracer.py           # Traçabilité des sources
│   ├── ai_layer/               # NEXUS-AI — IA Générative ✨
│   │   ├── nexus_ai.py         # Point d'entrée NEXUS-AI (LLM + STT + TTS)
│   │   ├── llm_client.py       # Client Groq API (Llama 3.3 70B)
│   │   ├── stt_client.py       # Transcription vocale (Whisper via Groq)
│   │   ├── tts_client.py       # Synthèse vocale (Bark / Suno)
│   │   ├── prompts/            # Templates de prompts métier
│   │   └── voice_pipeline.py   # Pipeline STT → LLM → TTS complet
│   ├── alerts/                 # Système d'alertes push (Redis + WebSocket)
│   └── reporting/              # Génération de rapports auto
│
├── frontend/
│   ├── web/                    # Application React
│   │   ├── src/
│   │   │   ├── pages/          # Dashboard, Alertes, Décisions, Simulation, Rapports, NEXUS-AI
│   │   │   ├── components/     # Composants réutilisables (dont VoiceButton, ChatWindow)
│   │   │   └── hooks/          # Hooks WebSocket, API, auth, useVoice
│   │   └── public/
│   └── mobile/                 # Application React Native
│
├── infra/
│   ├── docker/                 # Dockerfiles par service
│   ├── docker-compose.yml      # Environnement de développement complet
│   ├── kubernetes/             # Manifests K8s + Helm charts
│   └── monitoring/             # Config Prometheus + Grafana dashboards
│
├── data/
│   ├── seeds/                  # Données de démonstration par base
│   └── schemas/                # Schémas Avro pour Kafka
│
├── docs/
│   ├── architecture/           # Diagrammes d'architecture détaillés
│   ├── api/                    # Documentation API OpenAPI/Swagger
│   └── decisions/              # ADR (Architecture Decision Records)
│
├── tests/
│   ├── unit/
│   ├── integration/            # Tests cross-bases fédérées
│   └── e2e/
│
├── .env.example
├── docker-compose.yml
└── README.md                   # Ce fichier
```

---

## 10. Installation & Démarrage rapide

### Prérequis
- Docker Desktop 4.x+ et Docker Compose v2
- Node.js 18+ (pour le frontend)
- Python 3.10+ (pour le backend standalone)
- Java 11+ (pour Spark)
- 16 Go RAM minimum recommandés (6 bases + services analytiques)
- Clé API Groq gratuite — [console.groq.com](https://console.groq.com) (sans CB)

### Démarrage avec Docker Compose

```bash
# 1. Cloner le projet
git clone https://github.com/votre-org/nexus-360.git
cd nexus-360

# 2. Copier et configurer les variables d'environnement
cp .env.example .env
# Éditer .env avec vos paramètres (connexions DB, clés API, etc.)

# 3. Démarrer toute l'infrastructure (les 6 bases + services)
docker-compose up -d

# 4. Vérifier que tous les services sont UP
docker-compose ps

# 5. Initialiser les schémas et données de démonstration
docker-compose exec backend python scripts/init_databases.py
docker-compose exec backend python scripts/seed_demo_data.py

# 6. Installer les dépendances IA générative (hors Docker)
pip install groq suno-bark scipy
# Note : Bark télécharge les modèles TTS (~5 Go) au premier lancement

# 7. Accéder à l'interface
# Web app    → http://localhost:3000
# NEXUS-AI   → http://localhost:3000/ai  (chatbot + mode vocal)
# API docs   → http://localhost:8000/docs
# Grafana    → http://localhost:3001  (admin/admin)
# Kibana     → http://localhost:5601
```

### Variables d'environnement essentielles

```env
# SQL Server
SQLSERVER_HOST=sqlserver
SQLSERVER_PORT=1433
SQLSERVER_DB=nexus_financial
SQLSERVER_USER=sa
SQLSERVER_PASSWORD=YourStrong!Passw0rd

# PostgreSQL
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=nexus_operational
POSTGRES_USER=nexus
POSTGRES_PASSWORD=nexus_secret

# MongoDB
MONGO_URI=mongodb://mongo:27017/nexus_customers

# Cassandra
CASSANDRA_HOSTS=cassandra
CASSANDRA_KEYSPACE=nexus_iot

# Redis
REDIS_URL=redis://redis:6379/0

# Elasticsearch
ELASTICSEARCH_URL=http://elasticsearch:9200

# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:9092

# IA Générative — Groq (gratuit — console.groq.com)
GROQ_API_KEY=gsk_xxxxxxxxxxxxxxxxxxxxxxxxxxxx
GROQ_LLM_MODEL=llama-3.3-70b-versatile
GROQ_STT_MODEL=whisper-large-v3

# TTS — Bark (synthèse vocale locale)
BARK_USE_SMALL_MODELS=false
BARK_SPEAKER_VOICE=v2/fr_speaker_0

# Decision Engine
DECISION_SCORE_MIN_THRESHOLD=60    # Score minimum pour déclencher une alerte
DECISION_CONFIDENCE_MODEL=ensemble # ensemble | linear | neural
```

---

## 11. API Reference (aperçu)

### Endpoint principal — Insights fédérés

```http
GET /api/v1/insights?domain=finance&period=7d&min_score=70
Authorization: Bearer <token>
```

```json
{
  "generated_at": "2024-08-15T14:32:00Z",
  "domain": "finance",
  "period": "7d",
  "decisions": [
    {
      "id": "DEC-2024-08-1547",
      "title": "Anomalie facturation fournisseur C",
      "score": 91,
      "urgency": "HIGH",
      "impact": "€ 45 000",
      "recommendation": "Audit immédiat des factures août",
      "sources_count": 3,
      "created_at": "2024-08-15T14:30:17Z"
    }
  ],
  "total": 7,
  "high_urgency": 2
}
```

### Endpoint — Détail d'une décision avec traçabilité

```http
GET /api/v1/decisions/DEC-2024-08-1547/trace
```

Retourne le graphe de provenance complet : quelles données, dans quelle base, à quel moment, avec quel poids ont contribué au score final.

### WebSocket — Alertes en temps réel

```javascript
const ws = new WebSocket('wss://your-nexus.app/ws/alerts');
ws.onmessage = (event) => {
  const alert = JSON.parse(event.data);
  // { type: "DECISION_ALERT", score: 88, urgency: "HIGH", ... }
};
```

### Endpoint NEXUS-AI — Recommandation textuelle

```http
POST /api/v1/ai/recommend
Authorization: Bearer <token>
Content-Type: application/json

{
  "question": "Quels sont les risques majeurs sur notre supply chain ce mois-ci ?",
  "domain": "supply_chain",
  "min_score": 70,
  "language": "fr"
}
```

```json
{
  "answer": "J'ai analysé 4 sources de données. Trois signaux critiques ont été détectés...",
  "model": "llama-3.3-70b-versatile",
  "sources_used": ["cassandra", "postgresql", "sql_server"],
  "tokens_used": 412,
  "latency_ms": 980
}
```

### Endpoint NEXUS-AI — Transcription vocale (STT)

```http
POST /api/v1/ai/transcribe
Authorization: Bearer <token>
Content-Type: multipart/form-data

audio_file: <fichier .wav ou .mp3>
language: fr
```

### Endpoint NEXUS-AI — Synthèse vocale (TTS)

```http
POST /api/v1/ai/speak
Authorization: Bearer <token>
Content-Type: application/json

{
  "text": "Alerte critique détectée sur le fournisseur C. Action requise sous 48 heures.",
  "voice": "fr_speaker_0",
  "format": "mp3"
}
```

Retourne un fichier audio binaire (MP3/WAV) prêt à être lu dans l'interface.

---

## 12. Roadmap

### v1.0 — MVP (M1–M4)
- [x] Architecture fédérée 6 bases opérationnelle
- [x] Ingestion Kafka + Spark batch
- [x] Decision Scoring Engine v1 (règles + ML simple)
- [x] Dashboard web de base
- [x] Alertes push WebSocket
- [x] **NEXUS-AI v1 : recommandations textuelles (Llama 3.3 70B / Groq)**
- [x] **NEXUS-AI v1 : mode vocal STT (Whisper / Groq) + TTS (Bark)**

### v1.5 — Intelligence augmentée (M5–M8)
- [ ] NEXUS-AI v2 : mémoire conversationnelle (historique des sessions)
- [ ] NEXUS-AI v2 : Q&A multi-tour sur les données fédérées
- [ ] Moteur "What-If" avec simulation Monte-Carlo
- [ ] Application mobile React Native (avec bouton vocal intégré)
- [ ] Connecteurs supplémentaires (Snowflake, BigQuery, DynamoDB)
- [ ] Marketplace de modèles ML métier

### v2.0 — Enterprise (M9–M12)
- [ ] Multi-tenant avec isolation des données par organisation
- [ ] Déploiement on-premise + cloud hybrid
- [ ] Conformité RGPD : anonymisation automatique + droit à l'oubli cross-bases
- [ ] API de plugins pour extensions tierces
- [ ] Upgrade LLM optionnel vers modèle propriétaire (GPT-4o, Claude) si budget disponible
- [ ] Certification SOC 2 Type II

---

## 13. Contribuer

Les contributions sont les bienvenues ! Avant de soumettre une PR :

1. Lire [CONTRIBUTING.md](./docs/CONTRIBUTING.md)
2. Respecter le style de code (Black + isort pour Python, ESLint + Prettier pour JS)
3. Toute nouvelle fonctionnalité doit inclure des tests unitaires et d'intégration
4. Pour les nouvelles fonctionnalités majeures, ouvrir d'abord une issue de discussion

```bash
# Lancer les tests
make test

# Lancer les linters
make lint

# Générer la documentation API
make docs
```

---

## 14. Licence

Ce projet est sous licence **Apache 2.0** — voir [LICENSE](./LICENSE) pour les détails.

---

<div align="center">

**NEXUS-360°** — *Quand chaque donnée devient une décision. Quand chaque décision trouve sa voix.*

Conçu pour les entreprises qui refusent de choisir entre rapidité, profondeur analytique et accessibilité décisionnelle.

</div>