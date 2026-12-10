# 👜 Grain & Anse — domaine pilote PySpark

> **Bloc-notes du projet** : tout ce qu'il faut pour reprendre le travail sans chercher ailleurs.
> Les données sont **fictives** et générées par `jobs_spark/00_generer_donnees.py`.

---

## 1. Contexte métier

**Grain & Anse** est une chaîne de **6 boutiques de sacs de marque** (Abidjan, Bouaké, San-Pédro) et d'une **boutique en ligne**. Elle vend **8 marques** en 3 gammes : accessible, premium, luxe. Les données couvrent **janvier 2025 → novembre 2026**.

| | |
|---|---|
| **Demandeuse** | Directrice commerciale |
| **Utilisateurs** | Directrice commerciale, contrôle de gestion, responsables de boutique |
| **Besoin 1** | Savoir quels magasins, marques et gammes font le chiffre d'affaires, et comment il évolue mois par mois |
| **Besoin 2** | Repérer les ventes suspectes (prix anormaux, remises excessives) avant la clôture mensuelle |

Ma reformulation et mes décisions sont dans [`docs/journal.md`](docs/journal.md).

---

## 2. Données

```bash
python jobs_spark/00_generer_donnees.py     # depuis la racine du dépôt -> data/raw/*.csv
```

| Table | Grain annoncé | Clé | Lignes |
|---|---|---|---|
| `marques` | 1 marque | `marque_id` | 8 |
| `produits` | 1 modèle de sac | `produit_id` → `marque_id` | 103 |
| `magasins` | 1 point de vente | `magasin_id` | 7 |
| `clients` | 1 client fidélité | `client_id` | 8 000 |
| `ventes` | 1 vente | `vente_id` → `magasin_id`, `produit_id`, `client_id` | 50 200 |

> ⚠️ Les données contiennent des **défauts volontaires**. « Annoncé » ne veut pas dire « vrai ».

---

## 3. Plan des séances

| Séance | Objectif | Code | Énoncé | Corrigé | Statut |
|---|---|---|---|---|---|
| PS-01 | Explorer et profiler les données brutes, Spark UI | `jobs_spark/01_explorer_ventes.py` | [énoncé](docs/ps01-seance-explorer-ventes.md) | [corrigé](docs/ps01-corrige.md) | 🟡 en cours |
| PS-02 | Couche silver : nettoyer, quarantaine, Parquet | `jobs_spark/02_silver_ventes.py` | — | — | ⚪ à venir |
| PS-03 | Couche gold : chiffre d'affaires par mois, magasin, gamme | `jobs_spark/03_gold_indicateurs.py` | — | — | ⚪ à venir |
| PS-04 | Ventes suspectes : prix anormaux, remises | `jobs_spark/04_anomalies.py` | — | — | ⚪ à venir |
| PS-05 | Orchestrer les 4 jobs avec un DAG Airflow | `dags/dag_pilote_sacs.py` | — | — | ⚪ à venir |

---

## 4. Où est quoi

| Quoi | Où | Pourquoi là |
|---|---|---|
| Générateur de données | `jobs_spark/00_generer_donnees.py` | |
| Jobs PySpark | `jobs_spark/` (racine du dépôt) | Le `Dockerfile` copie ce dossier dans l'image Spark |
| DAG Airflow | `dags/` (racine du dépôt) | git-sync ne lit que ce dossier, comme au travail |
| Données brutes | `data/raw/` | Non versionnées : on les régénère |
| Énoncés, corrigés, journal | `projets/001-grain-et-anse/docs/` | Ce bloc-notes |

---

## 5. Commandes utiles

Première fois sur une machine : `git clone`, création du `venv` et installation → voir [`instruction.txt`](../../instruction.txt), étapes 1 à 4.

```bash
git pull                                       # récupérer les dernières modifications
venv\Scripts\activate                          # Windows (Linux/macOS : source venv/bin/activate)
python jobs_spark/00_generer_donnees.py        # régénérer les données
python jobs_spark/01_explorer_ventes.py        # lancer un job
```

Pendant qu'un job tourne, la **Spark UI** est sur http://localhost:4040.

---

## 6. Règles du projet

1. **Profiler avant de transformer** : dimensions → schéma → valeurs manquantes → clé → valeurs distinctes.
2. Pour chaque défaut, trancher : **erreur de donnée**, **anomalie à vérifier** ou **événement métier normal**.
3. Ne jamais supprimer ni corriger une valeur sans écrire **pourquoi** et **ce que ça change**.
4. Séparer les données brutes (`data/raw`), nettoyées (silver) et les résultats (gold).
