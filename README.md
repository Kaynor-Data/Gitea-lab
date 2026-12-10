# Gitea-lab

Laboratoire d'apprentissage de **Gitea**, une forge Git auto-hébergée et légère (dépôts, issues, pull requests, CI/CD, registre de paquets).

> 🚀 **Démarrage rapide** : toutes les commandes (environnement virtuel, Docker, Git) sont dans [`instruction.txt`](instruction.txt).

---

## 🎯 Objectifs

1. Installer Gitea en local avec Docker Compose et PostgreSQL
2. Utiliser Gitea comme un « GitHub privé » (dépôts, SSH, PR)
3. Mettre en place une CI/CD avec **Gitea Actions**
4. Publier une image Docker dans le **registre de paquets** Gitea
5. Déployer Gitea sur **Kubernetes** avec Helm
6. Héberger des **DAGs Airflow** dans Gitea et les synchroniser avec `git-sync`

---

## 👜 Domaine pilote : Grain & Anse (boutique de sacs de marque)

Pour pratiquer PySpark de bout en bout, le lab utilise des **données fictives** : **Grain & Anse**, une chaîne de 6 boutiques + 1 boutique en ligne, 8 marques, janvier 2025 → novembre 2026.

📒 **Bloc-notes du projet** (contexte, données, plan, énoncés, corrigés, journal) : [`projets/001-grain-et-anse/`](projets/001-grain-et-anse/)

```bash
python jobs_spark/00_generer_donnees.py      # crée data/raw/*.csv (50 000 ventes)
```

| Séance | Objectif | Fichier produit |
|---|---|---|
| PS-01 | Explorer et profiler les données brutes, lire la Spark UI | `jobs_spark/01_explorer_ventes.py` |
| PS-02 | Couche silver : nettoyer, quarantaine, Parquet | `jobs_spark/02_silver_ventes.py` |
| PS-03 | Couche gold : chiffre d'affaires par mois, magasin, gamme | `jobs_spark/03_gold_indicateurs.py` |
| PS-04 | Ventes suspectes : prix anormaux, remises | `jobs_spark/04_anomalies.py` |
| PS-05 | Orchestrer les 4 jobs avec un DAG Airflow | `dags/dag_pilote_sacs.py` |

> Les données contiennent volontairement des défauts réalistes, à découvrir pendant les séances.

---

## 🧰 Prérequis

| Outil | Usage |
|---|---|
| Docker + Docker Compose | Étapes 1 à 4 |
| Git + clé SSH | Étape 2 |
| kubectl + Helm | Étape 5 |
| Cluster Kubernetes (kubeadm, kind, k3s…) | Étapes 5 et 6 |

---

## 📁 Structure du dépôt

```
Gitea-lab/
├── README.md
├── instruction.txt               # commandes pas à pas (venv, Docker, Git)
├── requirements.txt              # dépendances Python de l'environnement virtuel
├── LICENSE                       # licence MIT
├── .gitignore                    # fichiers à ne pas versionner (secrets, données, caches)
├── .dockerignore                 # fichiers exclus du build de l'image
├── Dockerfile                    # image Spark contenant jobs_spark/ (étapes 4 et 6)
├── data/raw/                     # CSV générés (non versionnés)
├── jobs_spark/
│   ├── 00_generer_donnees.py     # données fictives : ventes de sacs de marque
│   └── demo_job.py               # job PySpark de démonstration
├── dags/
│   └── dag_demo_spark.py         # DAG Airflow qui lance demo_job.py (étape 6)
├── projets/
│   └── 001-grain-et-anse/        # bloc-notes du domaine pilote (README + docs/)
├── docker/
│   └── docker-compose.yml        # Gitea + PostgreSQL (+ runner)
├── workflows/
│   └── ci-demo.yml               # exemple de workflow Gitea Actions
├── k8s/
│   └── values.yaml               # valeurs Helm personnalisées
└── docs/
    └── journal.md                # notes et problèmes rencontrés
```

> Les dossiers `docker/`, `workflows/`, `k8s/` et `docs/` se remplissent au fil des étapes.

---

## 🪜 Étapes

### Étape 1 — Gitea + PostgreSQL avec Docker Compose

`docker/docker-compose.yml` :

```yaml
services:
  gitea:
    image: gitea/gitea:1.26          # fixer une version stable
    container_name: gitea
    environment:
      - USER_UID=1000
      - USER_GID=1000
      - GITEA__database__DB_TYPE=postgres
      - GITEA__database__HOST=db:5432
      - GITEA__database__NAME=gitea
      - GITEA__database__USER=gitea
      - GITEA__database__PASSWD=gitea
    volumes:
      - ./data/gitea:/data
    ports:
      - "3000:3000"   # interface web
      - "2222:22"     # SSH
    depends_on:
      - db
    restart: unless-stopped

  db:
    image: postgres:16
    container_name: gitea-db
    environment:
      - POSTGRES_USER=gitea
      - POSTGRES_PASSWORD=gitea
      - POSTGRES_DB=gitea
    volumes:
      - ./data/postgres:/var/lib/postgresql/data
    restart: unless-stopped
```

```bash
cd docker
docker compose up -d
```

➡️ Ouvrir http://localhost:3000 et terminer l'assistant d'installation (créer le compte administrateur).

**Projet à faire** : vérifier dans DBeaver que les tables Gitea sont bien créées dans la base `gitea`.

---

### Étape 2 — Premier dépôt et accès SSH

1. Créer un dépôt `demo` depuis l'interface web
2. Ajouter sa clé publique : *Paramètres → Clés SSH/GPG*
3. Cloner et pousser :

```bash
git clone ssh://git@localhost:2222/<utilisateur>/demo.git
cd demo
echo "# demo" > README.md
git add . && git commit -m "premier commit"
git push origin main
```

**Projet à faire** : créer une branche, ouvrir une pull request, la relire et la fusionner.

---

### Étape 3 — CI/CD avec Gitea Actions

1. Récupérer un jeton d'enregistrement : *Administration du site → Actions → Runners → Créer un runner*
2. Ajouter le runner au `docker-compose.yml` :

```yaml
  runner:
    image: gitea/act_runner:latest
    container_name: gitea-runner
    environment:
      - GITEA_INSTANCE_URL=http://gitea:3000
      - GITEA_RUNNER_REGISTRATION_TOKEN=<jeton>
      - GITEA_RUNNER_NAME=runner-local
    volumes:
      - ./data/runner:/data
      - /var/run/docker.sock:/var/run/docker.sock
    depends_on:
      - gitea
    restart: unless-stopped
```

3. Dans le dépôt `demo`, créer `.gitea/workflows/ci-demo.yml` :

```yaml
name: ci-demo
on: [push]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - run: python -c "print('CI Gitea OK')"
```

**Projet à faire** : un workflow qui lance `pytest` sur un petit script Python de nettoyage de données.

---

### Étape 4 — Registre de paquets (image Docker)

Le `Dockerfile` à la racine construit une image Spark qui contient les scripts de `jobs_spark/` et les pilotes JDBC PostgreSQL et Oracle.

```bash
# 1. Construire et tester l'image en local
docker build -t spark-jobs:0.1 .
docker run --rm spark-jobs:0.1 /opt/spark/bin/spark-submit /opt/spark/app/demo_job.py

# 2. La pousser dans le registre Gitea
docker login localhost:3000
docker tag spark-jobs:0.1 localhost:3000/<utilisateur>/spark-jobs:0.1
docker push localhost:3000/<utilisateur>/spark-jobs:0.1
```

> ⚠️ Sans HTTPS, déclarer `localhost:3000` dans `insecure-registries` (`/etc/docker/daemon.json`).

**Projet à faire** : construire et pousser l'image automatiquement depuis un workflow Gitea Actions.

---

### Étape 5 — Déploiement sur Kubernetes (Helm)

```bash
helm repo add gitea-charts https://dl.gitea.com/charts/
helm repo update
helm install gitea gitea-charts/gitea \
  -n gitea --create-namespace \
  -f k8s/values.yaml
```

> ⚠️ Le chart crée des PVC : il faut une **StorageClass** par défaut dans le cluster (ex. `local-path`, Longhorn).

```bash
kubectl get pods -n gitea
kubectl port-forward svc/gitea-http 3000:3000 -n gitea
```

**Projet à faire** : exposer Gitea via un Ingress ou un NodePort et documenter l'accès.

---

### Étape 6 — DAGs Airflow hébergés dans Gitea (git-sync)

**Principe** : Gitea est la *source de vérité* du code. Un conteneur `git-sync` (dans les pods dag-processor ou scheduler, worker et triggerer d'Airflow) recopie le dépôt toutes les quelques secondes : un `git push` suffit pour qu'un DAG apparaisse dans Airflow.

```
Développeur ──git push──▶ Gitea (dags/ + jobs_spark/)
                               │
                          git-sync (sidecar)
                               ▼
                     Airflow (lit uniquement dags/)
                               │  SparkKubernetesOperator
                               ▼
          Pod Spark (image Docker qui CONTIENT les scripts de jobs_spark/)
```

1. Créer un dépôt `airflow` dans Gitea avec deux dossiers : `dags/` et `jobs_spark/`
2. Créer un jeton d'accès Gitea (*Paramètres → Applications*) puis le secret Kubernetes :

```bash
kubectl create secret generic gitea-git-credentials -n airflow \
  --from-literal=GIT_SYNC_USERNAME=<utilisateur> \
  --from-literal=GIT_SYNC_PASSWORD=<jeton> \
  --from-literal=GITSYNC_USERNAME=<utilisateur> \
  --from-literal=GITSYNC_PASSWORD=<jeton>
```

3. Activer git-sync dans les valeurs Helm d'Airflow :

```yaml
dags:
  gitSync:
    enabled: true
    repo: http://gitea-http.gitea.svc.cluster.local:3000/<utilisateur>/airflow.git
    branch: main
    subPath: dags
    credentialsSecret: gitea-git-credentials
```

> ⚠️ Les scripts de `jobs_spark/` ne sont **pas** lus par git-sync : ils sont copiés dans l'image Spark lancée par le DAG. Après une modification : reconstruire l'image, la pousser dans le registre, puis mettre à jour son tag dans le DAG.

**Projets à faire** :
- pousser un DAG dans `dags/` et vérifier qu'il apparaît dans Airflow sans redémarrage
- écrire un workflow Gitea Actions qui reconstruit et pousse l'image Spark à chaque modification de `jobs_spark/`

---

## ✅ Suivi

- [ ] Étape 1 — Gitea + PostgreSQL en Docker
- [ ] Étape 2 — Dépôt, SSH, pull request
- [ ] Étape 3 — Gitea Actions + runner
- [ ] Étape 4 — Registre de paquets
- [ ] Étape 5 — Déploiement Kubernetes (Helm)
- [ ] Étape 6 — DAGs Airflow via git-sync

---

## 📚 Ressources

- Documentation officielle : https://docs.gitea.com
- Chart Helm : https://gitea.com/gitea/helm-gitea
- Gitea Actions : https://docs.gitea.com/usage/actions/overview
