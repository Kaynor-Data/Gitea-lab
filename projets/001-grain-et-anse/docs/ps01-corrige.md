# Corrigé — Séance PS-01 · explorer les ventes de Grain & Anse

> À lire **après** avoir essayé. Tous les chiffres ci-dessous ont été obtenus en exécutant ce script sur les données du générateur (graine 42, 50 000 ventes).

---

## 1. Le script complet

```python
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("seance01-explorer-ventes")
         .master("local[*]")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

TABLES = ["marques", "produits", "magasins", "clients", "ventes"]

# A. Lecture : un dictionnaire {nom: DataFrame}
df = {t: spark.read.csv(f"data/raw/{t}.csv", header=True, inferSchema=True) for t in TABLES}

# B. Dimensions
for t in TABLES:
    print(f"{t:<10} {df[t].count():>7} lignes  {len(df[t].columns):>2} colonnes")

ventes = df["ventes"]

# C. Schéma
ventes.printSchema()

# D. Valeurs manquantes : UNE requête, une colonne de résultat par colonne de ventes
ventes.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ventes.columns]) \
      .show(vertical=True)

# E. Unicité de la clé
nb_lignes = ventes.count()
nb_ids = ventes.select("vente_id").distinct().count()
print(f"{nb_lignes} lignes, {nb_ids} vente_id distincts -> {nb_lignes - nb_ids} en trop")

# F. Valeurs distinctes des colonnes catégorielles
for c in ["magasin_id", "devise", "mode_paiement", "quantite", "remise_pct"]:
    ventes.groupBy(c).count().orderBy(c).show(truncate=False)

# G. Transformations vs actions
ventes_eur = ventes.filter(F.col("devise") == "EUR")     # transformation : aucun job
input("Pause 1 : regarde l'onglet Jobs de la Spark UI, puis Entrée...")
print("Ventes en EUR :", ventes_eur.count())              # action : lance des jobs
input("Pause 2 : regarde à nouveau l'onglet Jobs, puis Entrée pour terminer...")
spark.stop()
```

**Points clés du code :**
- **D** : `F.col(c).isNull()` renvoie vrai/faux. `.cast("int")` le transforme en 1/0, et `F.sum` compte les 1. La liste en compréhension crée **une colonne par colonne de la table**, et Spark fait tout en **une seule lecture**. Une boucle `for c in colonnes: ventes.filter(F.col(c).isNull()).count()` relirait 11 fois le fichier.
- **E** : `distinct()` sur `vente_id` seul vérifie la **clé**. `ventes.distinct()` sur toutes les colonnes dirait en plus si les doublons sont des **copies exactes**.
- `show(vertical=True)` : pratique quand il y a beaucoup de colonnes et une seule ligne de résultat.

---

## 2. Résultats attendus

**Dimensions**

| Table | Lignes | Colonnes |
|---|---|---|
| marques | 8 | 4 |
| produits | 103 | 6 |
| magasins | 7 | 5 |
| clients | 8 000 | 4 |
| ventes | **50 200** | 11 |

**Schéma de `ventes`** : `date_vente` est en **string** ; `quantite` et `remise_pct` en integer ; `prix_unitaire` en double ; le reste en string.

**Valeurs manquantes** : `client_id` = **12 502** · `prix_unitaire` = **151** · toutes les autres colonnes = 0.

**Clé** : 50 200 lignes, **50 000** `vente_id` distincts → **200 en trop**.

**Valeurs distinctes**

| `magasin_id` | lignes |
|---|---|
| ` mag02` | 29 |
| MAG01 | 11 160 |
| MAG02 | 9 169 |
| MAG03 | 7 698 |
| MAG04 | 6 004 |
| MAG05 | 5 228 |
| MAG06 | 2 097 |
| **MAG99** | 14 |
| WEB01 | 8 801 |

- `devise` : XOF 47 174 · EUR 3 026
- `mode_paiement` : Mobile Money 19 195 · Carte 16 520 · Espèces 14 485
- `quantite` : **-1 → 501** · **0 → 20** · 1 → 44 745 · 2 → 3 920 · 3 → 1 014
- `remise_pct` : 0 → 37 266 · 10 → 6 193 · 20 → 3 815 · 30 → 2 926
- Ventes en EUR : **3 026**

---

## 3. Spark UI

| Question | Réponse | Pourquoi |
|---|---|---|
| Jobs `csv` par fichier | **2 par fichier**, soit 10 pour les 5 | Le 1er lit la **première ligne** (noms des colonnes). Le 2e **parcourt tout le fichier** pour deviner les types (`inferSchema`). Sans `inferSchema`, il n'y en a qu'un. |
| `filter(...)` crée un job ? | **Non** | C'est une **transformation** : Spark ajoute une étape au plan, sans rien lire. |
| `count()` | **2 jobs** ici (1 ou 2 selon la version) | Le comptage se fait en 2 temps : chaque partition compte ses lignes, puis Spark **additionne** les comptes. Avec l'exécution adaptative (AQE), ces 2 temps peuvent apparaître en 2 jobs. Dans *DAG Visualization*, le passage entre les deux est un **échange (shuffle)**. |

> À retenir : **plus de jobs ≠ plus de travail utile**. `inferSchema` double la lecture de chaque fichier. Sur 50 000 lignes, c'est invisible. Sur 500 millions, c'est une lecture complète en trop. On l'évitera dès la séance PS-02 avec un **schéma explicite**.

---

## 4. Réponses aux questions

**1. `date_vente` en string.**
La boutique **MAG05 (Bouaké)** écrit ses dates au format `jj/mm/aaaa` pendant toute l'année 2025 (**2 629 lignes**). En 2026, elle passe à `aaaa-mm-jj`. Avec deux formats dans la même colonne, Spark ne peut pas deviner un type date et garde du texte. On l'a vérifié : sans ces lignes, la colonne est bien lue en `date`.
→ **Erreur de format** (pas une erreur de valeur : la date est juste écrite autrement). Conséquence : impossible de filtrer ou de regrouper par mois tant qu'on n'a pas unifié. En séance PS-02 : `F.coalesce(F.to_date(c, "yyyy-MM-dd"), F.to_date(c, "dd/MM/yyyy"))`.

**2. 200 lignes en trop.**
Les 200 `vente_id` répétés le sont **exactement 2 fois**, et `ventes.distinct().count()` donne 50 000. Ce sont donc des **copies exactes**, typiques d'un fichier de caisse **importé deux fois**.
À vérifier **avant** de supprimer : que les lignes sont identiques sur **toutes** les colonnes (c'est le cas). Si deux lignes avaient le même `vente_id` avec un montant différent, ce ne serait plus un doublon mais un **conflit** à investiguer.
→ **Erreur de donnée**, corrigible sans risque ici, en gardant une trace du nombre de lignes retirées.

**3. 12 502 `client_id` vides.**
Ils sont tous **en boutique** (environ 30 % des ventes de chaque magasin) et il n'y en a **aucun sur WEB01**. Sur le site, un compte est obligatoire. En boutique, un client sans carte fidélité reste anonyme.
→ **Événement métier normal**, pas une erreur. Conséquence : une analyse « par client » ne porte que sur les clients identifiés. Il faut le préciser dans les limites de l'analyse.

**4. Codes magasin inconnus.** Ce sont deux erreurs **de nature différente** :
- ` mag02` (29 lignes) : espace + minuscules. C'est très probablement **MAG02**. → **erreur de format**, normalisable avec `upper(trim(...))`.
- `MAG99` (14 lignes) : code qui n'existe pas. Caisse de test ? Erreur de paramétrage ? → **anomalie à vérifier** avec le métier. On ne devine pas, on met en quarantaine.

**5. Quantités -1 et 0.**
- `-1` (501 lignes) : ressemble à des **retours** de produits. Question à poser : *« Les retours sont-ils enregistrés comme des ventes à quantité négative ? Faut-il les déduire du chiffre d'affaires du mois de la vente ou du mois du retour ? »* → probablement un **événement métier**, à confirmer.
- `0` (20 lignes) : une vente de zéro article n'a pas de sens → **erreur de saisie**.

---

## 5. Ce que tu n'as peut-être pas encore vu

Ce sont des pistes pour les prochaines séances, pas des erreurs de ta part.
- `produit_id = P999` (**10 lignes**) n'existe pas dans `produits.csv`. Pour le trouver, il faut une jointure `left_anti`.
- Prix en XOF : **minimum 10**, médiane ≈ 49 500, **maximum 108 000 000**. Un sac à 10 F CFA et un autre à 108 millions… À regarder en séance PS-04, avec la médiane et la MAD **par produit**.
- Les 3 026 ventes en EUR viennent **toutes** du site web : c'est cohérent avec des clients de la diaspora. Il faudra **convertir en XOF** avant de calculer le chiffre d'affaires.

---

## 6. Capitalisation

| | |
|---|---|
| **Compétence technique** | Lire des CSV en PySpark ; profiler une table en une requête ; lire la Spark UI |
| **Notion** | Évaluation paresseuse : les transformations construisent un plan, les actions lancent des jobs |
| **Principe métier** | Distinguer erreur de format, anomalie à vérifier et événement métier (retour, client anonyme) |
| **Difficulté** | Ne pas « corriger » trop vite : `MAG99` et les quantités -1 demandent une réponse du métier |
| **Réutilisable** | La grille « dimensions → schéma → nulls → clé → valeurs distinctes » s'applique à n'importe quelle table, dans n'importe quel outil (SQL, pandas, PySpark) |
