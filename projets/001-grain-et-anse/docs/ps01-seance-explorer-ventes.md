# Séance PS-01 — Explorer les ventes de Grain & Anse · ~45 min

**Domaine :** 1. Data Engineering (PySpark) ← étapes 1 et 2 de la méthode (problème métier, comprendre les données)
**Compétence :** profiler des tables avec PySpark (dimensions, schéma, valeurs manquantes, clé, valeurs distinctes) et voir **transformations vs actions** dans la Spark UI
**Outils :** dépôt `Gitea-lab` (venv + `pyspark` 4.0.1, Java 17+). Rien d'autre à installer.
**Fil rouge :** domaine pilote **Grain & Anse** (boutique de sacs de marque). Séances PS-01 → PS-05, jusqu'au DAG Airflow.

---

## 1. Le problème métier (5 min) · *à toi*

**Contexte (fictif)** : **Grain & Anse** est une chaîne de **6 boutiques de sacs** (Abidjan, Bouaké, San-Pédro) et d'une **boutique en ligne**, qui vend **8 marques** en 3 gammes (accessible, premium, luxe). Les données vont de janvier 2025 à novembre 2026.

La **directrice commerciale** veut :
- savoir quels **magasins, marques et gammes** font le chiffre d'affaires, et comment il **évolue mois par mois** ;
- repérer les **ventes suspectes** (prix anormaux, remises excessives) **avant la clôture mensuelle**.

Utilisateurs des résultats : directrice commerciale, contrôle de gestion, responsables de boutique.

**À écrire** dans `projets/001-grain-et-anse/docs/journal.md`, section « Problème métier » :
1. La question principale, en une phrase.
2. Deux décisions que les résultats vont éclairer.
3. Ta définition d'une « vente suspecte », **avant** d'avoir vu les données.

> Garde ta réponse 3 : on la comparera à ce que montrent les données en séance PS-04.

---

## 2. Préparer les données (5 min)

**Première fois** (le dépôt n'est pas encore sur ta machine) :

```bash
git clone https://github.com/Kaynor-Data/Gitea-lab.git
cd Gitea-lab
python -m venv venv                # Linux/macOS : python3 -m venv venv
venv\Scripts\activate              # Linux/macOS : source venv/bin/activate
pip install -r requirements.txt
```

**Les fois suivantes** (dépôt déjà cloné) :

```bash
cd Gitea-lab
git pull                           # récupère les dernières modifications
venv\Scripts\activate              # Linux/macOS : source venv/bin/activate
pip install -r requirements.txt    # utile seulement si requirements.txt a changé
```

**Puis, dans les deux cas :**

```bash
python jobs_spark/00_generer_donnees.py
```

> `git clone` copie le dépôt **une seule fois**. `git pull` **met à jour** une copie qui existe déjà. Un deuxième `git clone` au même endroit échoue avec *« destination path already exists »*.
> Détail de chaque commande : `instruction.txt` à la racine du dépôt.

**Attendu :** 5 fichiers dans `data/raw/`, dont `ventes.csv` avec **50 200 lignes**.

Le fournisseur des données annonce :

| Table | Grain annoncé | Clé |
|---|---|---|
| `marques` | 1 ligne = 1 marque | `marque_id` |
| `produits` | 1 ligne = 1 modèle de sac | `produit_id` → `marque_id` |
| `magasins` | 1 ligne = 1 point de vente | `magasin_id` |
| `clients` | 1 ligne = 1 client fidélité | `client_id` |
| `ventes` | 1 ligne = 1 vente | `vente_id` → `magasin_id`, `produit_id`, `client_id` |

> ⚠️ « Annoncé » ne veut pas dire « vrai » : c'est ce que tu vas vérifier.
> Ne lis pas la fonction `ajouter_defauts()` du générateur : le but est de trouver les défauts toi-même.

---

## 3. Écrire `jobs_spark/01_explorer_ventes.py` (25 min) · *à toi*

Squelette à compléter :

```python
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("seance01-explorer-ventes")
         .master("local[*]")
         .getOrCreate())

TABLES = ["marques", "produits", "magasins", "clients", "ventes"]

# A. Lire les 5 CSV (avec en-tête + types devinés) dans un dictionnaire {nom: DataFrame}
df = ...

# B. Pour chaque table : nombre de lignes et nombre de colonnes

ventes = df["ventes"]

# C. Afficher le schéma de ventes

# D. Compter les valeurs manquantes de CHAQUE colonne de ventes, en UNE seule requête
#    indices : F.col(c).isNull().cast("int"), F.sum(...), une liste en compréhension dans select()

# E. Comparer le nombre de lignes et le nombre de vente_id distincts

# F. Pour magasin_id, devise, mode_paiement, quantite, remise_pct :
#    nombre de lignes par valeur (groupBy + count), trié par valeur

# G. Transformations vs actions (voir section 4)
ventes_eur = ventes.filter(F.col("devise") == "EUR")
input("Pause 1 : regarde l'onglet Jobs de la Spark UI, puis Entrée...")
print("Ventes en EUR :", ventes_eur.count())
input("Pause 2 : regarde à nouveau l'onglet Jobs, puis Entrée pour terminer...")
spark.stop()
```

Lancement depuis la racine du dépôt : `python jobs_spark/01_explorer_ventes.py`

**Points de contrôle :** `ventes` = 50 200 lignes × 11 colonnes · `produits` = 103 · `clients` = 8 000.

> Sous Windows, un avertissement sur `winutils` ou `HADOOP_HOME` peut s'afficher : il est sans gravité pour **lire** des fichiers.

---

## 4. Lire la Spark UI (7 min)

Pendant les pauses, ouvre **http://localhost:4040**. La Spark UI n'existe que tant que le script tourne : c'est pour ça qu'il y a des `input()`.

1. **Pause 1, onglet Jobs.** Repère les jobs dont la description commence par `csv`. Combien par fichier ? À quoi sert chacun ?
2. La ligne `ventes.filter(...)` a-t-elle créé un job ?
3. **Pause 2.** Combien de nouveaux jobs le `count()` a-t-il lancé ? Clique sur l'un d'eux, puis sur **DAG Visualization** : combien de stages ?

---

## 5. Interpréter (5 min) · *le vrai exercice*

Réponds dans le journal, 2 à 3 lignes par question. Pour chacune, dis s'il s'agit d'une **erreur de donnée**, d'une **anomalie à vérifier** ou d'un **événement métier normal**.

1. Quel type Spark a reçu `date_vente` ? Pourquoi pas `date` ? *(Indice : affiche quelques ventes de `MAG05`.)*
2. Combien de lignes en trop par rapport aux `vente_id` distincts ? Que vérifierais-tu **avant** de les supprimer ?
3. `client_id` est vide sur plus de 12 000 lignes. Erreur ou normal ? *(Indice : compare les boutiques et `WEB01`.)*
4. Quels codes de `magasin_id` n'existent pas dans `magasins.csv` ? Sont-ils tous du même type d'erreur ?
5. `quantite` vaut parfois `-1`, parfois `0`. Quelle question poserais-tu à la directrice ?

---

## 6. Résultat attendu

- `jobs_spark/01_explorer_ventes.py` **committé et poussé** (`git add` → `git commit` → `git push`).
- `projets/001-grain-et-anse/docs/journal.md` rempli : problème métier, Spark UI, 5 réponses.

**Corrigé :** [`ps01-corrige.md`](ps01-corrige.md), à ouvrir **après** avoir essayé. Si tu bloques, envoie ton code et le message d'erreur.

---

## 7. Synthèse (à lire à la fin)

**La notion :** on **profile avant de transformer**. Pour toute table : dimensions, schéma, valeurs manquantes, unicité de la clé, valeurs distinctes des colonnes catégorielles. Dans Spark, les **transformations** (`filter`, `select`, `groupBy`) construisent un plan ; seule une **action** (`count`, `show`, écriture) lance des jobs.

**Règles à retenir :**
> 1. Un type `string` là où on attend une date ou un nombre = un **problème de format** quelque part.
> 2. Une valeur manquante n'est pas forcément une erreur : il faut savoir **ce qu'elle signifie**.
> 3. On ne supprime jamais un doublon avant de savoir **d'où il vient**.
> 4. `inferSchema` relit tout le fichier : pratique pour explorer, mais en production on donne un **schéma explicite**.

**Transposition :**
- **Migration de base de données** (ex. Oracle → PostgreSQL) : même profilage table par table (lignes source / cible, valeurs nulles, unicité de la clé primaire).
- **Données douanières** : dates au format local, devises, codes bureau mal saisis… ce sont les mêmes familles de défauts.

**Prochaine séance (PS-02) :** la couche **silver**. Schéma explicite, dates unifiées, codes magasin normalisés, doublons traités, lignes rejetées mises en **quarantaine**, écriture en **Parquet**.
