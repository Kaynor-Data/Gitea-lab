# Journal — Grain & Anse

> Mes réponses, mes observations et ce que j'apprends, séance par séance.

## Suivi

| Date | Séance | Compétence | Statut | À retenir |
|---|---|---|---|---|
| 2026-12-10 | PS-01 | Profiler 5 tables en PySpark + Spark UI (transformations vs actions) | 🟡 en cours | |

---

## PS-01 — Explorer les ventes

### Problème métier
1. **Question principale** (une phrase) :
2. **Deux décisions** que les résultats vont éclairer :
   -
   -
3. **Ma définition d'une « vente suspecte »** (avant d'avoir vu les données) :

### Spark UI
- Jobs `csv` par fichier, et à quoi ils servent :
- `filter(...)` a-t-il créé un job ? Pourquoi ?
- `count()` : nombre de jobs et de stages :

### Interprétation
*Pour chaque point : erreur de donnée, anomalie à vérifier ou événement métier ?*

1. Type de `date_vente` :
2. Lignes en trop par rapport aux `vente_id` :
3. `client_id` vide :
4. Codes `magasin_id` inconnus :
5. Quantités `-1` et `0` :

### Ce que j'ai appris / difficultés
-
