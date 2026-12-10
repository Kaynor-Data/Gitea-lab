"""
Génère des données FICTIVES de ventes de « Grain & Anse », une chaîne de boutiques
de sacs de marque (Côte d'Ivoire). Bloc-notes du projet : projets/001-grain-et-anse/

Sortie : data/raw/  (dossier ignoré par Git)
    marques.csv    8 marques (inventées)
    produits.csv   ~100 modèles avec leur prix catalogue en XOF
    magasins.csv   6 boutiques + la boutique en ligne
    clients.csv    8 000 clients (sans nom : uniquement des attributs)
    ventes.csv     les lignes de vente (table de faits)

Usage :
    python jobs_spark/00_generer_donnees.py                  # 50 000 ventes (défaut)
    python jobs_spark/00_generer_donnees.py --ventes 500000  # pour tester des volumes plus gros

Les données sont reproductibles (graine fixe) et ne demandent aucune librairie externe.

⚠️ Comme de vraies données de caisse, elles contiennent des DÉFAUTS volontaires.
   Le but des séances est de les découvrir toi-même : ne lis pas la fonction
   ajouter_defauts() (en bas du fichier) avant la fin de la séance 02.
"""
import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

TAUX_EUR_XOF = 655.957          # parité fixe euro / franc CFA
DEBUT, FIN = date(2025, 1, 1), date(2026, 11, 30)

MARQUES = [
    # marque_id, marque, pays_origine, gamme
    ("M01", "Maison Kaëla", "Côte d'Ivoire", "premium"),
    ("M02", "Atelier N'Zi", "Côte d'Ivoire", "accessible"),
    ("M03", "Lagune Cuir", "Côte d'Ivoire", "accessible"),
    ("M04", "Comoé Design", "Côte d'Ivoire", "premium"),
    ("M05", "Vesperine Paris", "France", "luxe"),
    ("M06", "Norvalle London", "Royaume-Uni", "luxe"),
    ("M07", "Castelvero Milano", "Italie", "luxe"),
    ("M08", "Dakar Weave", "Sénégal", "accessible"),
]
PRIX_PAR_GAMME = {"accessible": (15_000, 60_000), "premium": (60_000, 200_000), "luxe": (350_000, 1_500_000)}
POIDS_GAMME = {"accessible": 55, "premium": 30, "luxe": 15}

CATEGORIES = ["Sac à main", "Sac à dos", "Pochette", "Cabas", "Bandoulière", "Portefeuille"]
NOMS_MODELES = ["Akwaba", "Ébène", "Kora", "Sanwi", "Lumière", "Riviera", "Plateau", "Soleil",
                "Ivoire", "Savane", "Nuit", "Lagon", "Baobab", "Assinie", "Perle"]
MATIERES = ["Cuir", "Cuir verni", "Toile enduite", "Wax", "Raphia", "Daim"]

MAGASINS = [
    # magasin_id, nom, ville, type, date_ouverture, poids dans les ventes
    ("MAG01", "Cocody Riviera", "Abidjan", "boutique", date(2023, 3, 1), 22),
    ("MAG02", "Plateau", "Abidjan", "boutique", date(2022, 6, 1), 18),
    ("MAG03", "Marcory Zone 4", "Abidjan", "boutique", date(2023, 9, 15), 15),
    ("MAG04", "Yopougon", "Abidjan", "boutique", date(2024, 1, 10), 12),
    ("MAG05", "Bouaké Centre", "Bouaké", "boutique", date(2021, 11, 1), 10),
    ("MAG06", "San-Pédro", "San-Pédro", "boutique", date(2025, 9, 1), 6),
    ("WEB01", "Boutique en ligne", "", "en_ligne", date(2022, 1, 1), 17),
]
# Fermeture pour travaux (aucune vente pendant cette période)
FERMETURES = {"MAG04": (date(2026, 3, 2), date(2026, 3, 22))}

VILLES_CLIENTS = [("Abidjan", 62), ("Bouaké", 8), ("San-Pédro", 4), ("Yamoussoukro", 5), ("Korhogo", 3),
                  ("Daloa", 3), ("Paris", 8), ("Lyon", 3), ("Bruxelles", 4)]
VILLES_EUROPE = {"Paris", "Lyon", "Bruxelles"}
CANAUX = [("boutique", 45), ("site web", 20), ("réseaux sociaux", 25), ("parrainage", 10)]


def choix_pondere(rng, couples):
    valeurs, poids = zip(*couples)
    return rng.choices(valeurs, weights=poids, k=1)[0]


def arrondi(prix, pas=500):
    return int(round(prix / pas) * pas)


# ----------------------------------------------------------------------------- référentiels
def generer_produits(rng):
    produits, num = [], 1
    for marque_id, _, _, gamme in MARQUES:
        noms = rng.sample(NOMS_MODELES, k=rng.randint(12, 15))
        for nom in noms:
            categorie = rng.choice(CATEGORIES)
            bas, haut = PRIX_PAR_GAMME[gamme]
            prix = arrondi(rng.uniform(bas, haut) * (0.4 if categorie == "Portefeuille" else 1))
            produits.append({"produit_id": f"P{num:03d}", "marque_id": marque_id,
                             "modele": f"{categorie} {nom}", "categorie": categorie,
                             "matiere": rng.choice(MATIERES), "prix_catalogue_xof": prix})
            num += 1
    return produits


def generer_clients(rng, nb=8000):
    clients = []
    for i in range(1, nb + 1):
        inscription = date(2021, 1, 1) + timedelta(days=rng.randint(0, (FIN - date(2021, 1, 1)).days))
        clients.append({"client_id": f"C{i:05d}", "ville": choix_pondere(rng, VILLES_CLIENTS),
                        "date_inscription": inscription.isoformat(),
                        "canal_acquisition": choix_pondere(rng, CANAUX)})
    return clients


# ----------------------------------------------------------------------------- saisonnalité
def poids_du_jour(j):
    p = 1.0
    if j.weekday() == 5:                               # samedi
        p *= 1.6
    elif j.weekday() == 6:                             # dimanche
        p *= 0.7
    if j.month == 12:                                  # fêtes de fin d'année
        p *= 1.7 if j.day >= 10 else 1.2
    if j.month == 2 and 7 <= j.day <= 14:              # Saint-Valentin
        p *= 1.5
    if (j.month == 5 and j.day >= 20) or (j.month == 6 and j.day <= 2):   # fête des mères
        p *= 1.4
    if j.month == 11 and j.day >= 24:                  # Black Friday
        p *= 2.5
    if j.month in (1, 7) and j.day <= 15:              # soldes
        p *= 1.3
    if j.year == 2026:                                 # croissance annuelle
        p *= 1.15
    return p


def remise_du_jour(rng, j):
    if j.month == 11 and j.day >= 24:
        return choix_pondere(rng, [(0, 40), (20, 20), (30, 40)])
    if j.month in (1, 7) and j.day <= 15:
        return choix_pondere(rng, [(0, 55), (10, 20), (20, 15), (30, 10)])
    return choix_pondere(rng, [(0, 80), (10, 12), (20, 6), (30, 2)])


# ----------------------------------------------------------------------------- ventes
def generer_ventes(rng, nb, produits, clients):
    jours = [DEBUT + timedelta(days=k) for k in range((FIN - DEBUT).days + 1)]
    jours_tires = sorted(rng.choices(jours, weights=[poids_du_jour(j) for j in jours], k=nb))
    gamme = {m[0]: m[3] for m in MARQUES}
    prod_par_gamme = {g: [p for p in produits if gamme[p["marque_id"]] == g] for g in PRIX_PAR_GAMME}
    clients_europe = [c for c in clients if c["ville"] in VILLES_EUROPE]
    clients_ci = [c for c in clients if c["ville"] not in VILLES_EUROPE]
    vendeurs = {m[0]: [f"VD{m[0][-2:]}{k}" for k in range(1, rng.randint(3, 5) + 1)]
                for m in MAGASINS if m[3] == "boutique"}

    ventes = []
    for num, j in enumerate(jours_tires, 1):
        ouverts = [m for m in MAGASINS if m[4] <= j
                   and not (m[0] in FERMETURES and FERMETURES[m[0]][0] <= j <= FERMETURES[m[0]][1])]
        mag = rng.choices(ouverts, weights=[m[5] for m in ouverts], k=1)[0]
        mag_id, en_ligne = mag[0], mag[3] == "en_ligne"

        # les produits de luxe se vendent surtout à Cocody, au Plateau et en ligne
        poids_g = dict(POIDS_GAMME)
        if mag_id not in ("MAG01", "MAG02", "WEB01"):
            poids_g["luxe"] = 3
        g = choix_pondere(rng, list(poids_g.items()))
        produit = rng.choice(prod_par_gamme[g])

        prix = produit["prix_catalogue_xof"]
        if g == "luxe" and j >= date(2026, 1, 1):      # hausse des prix du luxe au 1er janvier 2026
            prix = arrondi(prix * 1.08)
        remise = remise_du_jour(rng, j)
        prix_unitaire = arrondi(prix * (1 - remise / 100), pas=5)

        if en_ligne:
            client = rng.choice(clients_europe) if rng.random() < 0.35 else rng.choice(clients_ci)
            client_id, vendeur = client["client_id"], "WEB"
            if client["ville"] in VILLES_EUROPE:
                devise, prix_unitaire = "EUR", round(prix_unitaire / TAUX_EUR_XOF, 2)
                paiement = "Carte"
            else:
                devise, paiement = "XOF", choix_pondere(rng, [("Carte", 55), ("Mobile Money", 45)])
        else:
            # en boutique, 30 % des clients ne donnent pas de compte fidélité
            client_id = rng.choice(clients_ci)["client_id"] if rng.random() < 0.7 else ""
            vendeur = rng.choice(vendeurs[mag_id])
            devise = "XOF"
            paiement = choix_pondere(rng, [("Espèces", 35), ("Carte", 25), ("Mobile Money", 40)])

        ventes.append({"vente_id": f"V{num:07d}", "date_vente": j.isoformat(), "magasin_id": mag_id,
                       "vendeur_id": vendeur, "client_id": client_id, "produit_id": produit["produit_id"],
                       "quantite": choix_pondere(rng, [(1, 90), (2, 8), (3, 2)]),
                       "prix_unitaire": prix_unitaire, "devise": devise, "remise_pct": remise,
                       "mode_paiement": paiement})
    return ventes


# ----------------------------------------------------------------------------- écriture
def ecrire_csv(chemin, lignes):
    with open(chemin, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(lignes[0].keys()))
        w.writeheader()
        w.writerows(lignes)
    print(f"  {chemin}  ({len(lignes):,} lignes)".replace(",", " "))


def main():
    p = argparse.ArgumentParser(description="Données fictives : ventes de sacs de marque")
    p.add_argument("--ventes", type=int, default=50_000, help="nombre de lignes de vente (défaut 50 000)")
    p.add_argument("--graine", type=int, default=42, help="graine aléatoire (même graine = mêmes données)")
    p.add_argument("--sortie", default="data/raw", help="dossier de sortie")
    a = p.parse_args()

    rng = random.Random(a.graine)
    sortie = Path(a.sortie)
    sortie.mkdir(parents=True, exist_ok=True)

    produits = generer_produits(rng)
    clients = generer_clients(rng)
    ventes = generer_ventes(rng, a.ventes, produits, clients)
    ventes = ajouter_defauts(rng, ventes)

    print(f"Écriture dans {sortie}/ :")
    ecrire_csv(sortie / "marques.csv", [dict(zip(["marque_id", "marque", "pays_origine", "gamme"], m))
                                        for m in MARQUES])
    ecrire_csv(sortie / "produits.csv", produits)
    ecrire_csv(sortie / "magasins.csv", [{"magasin_id": m[0], "nom": m[1], "ville": m[2], "type": m[3],
                                          "date_ouverture": m[4].isoformat()} for m in MAGASINS])
    ecrire_csv(sortie / "clients.csv", clients)
    ecrire_csv(sortie / "ventes.csv", ventes)


# =============================================================================================
# ⚠️ SPOILER — ne pas lire avant la fin de la séance 02
# =============================================================================================
def ajouter_defauts(rng, ventes):
    """Reproduit des défauts que l'on rencontre dans de vraies données de caisse."""
    n = len(ventes)

    def tirer(proportion, mini, filtre=lambda v: True):
        candidates = [v for v in ventes if filtre(v)]
        return rng.sample(candidates, k=min(len(candidates), max(mini, int(n * proportion))))

    # 1. La caisse de Bouaké (ancien logiciel) écrit les dates au format jj/mm/aaaa jusqu'à fin 2025
    for v in ventes:
        if v["magasin_id"] == "MAG05" and v["date_vente"] < "2026-01-01":
            a, m, j = v["date_vente"].split("-")
            v["date_vente"] = f"{j}/{m}/{a}"

    # 2. Prix saisi en euros mais étiqueté XOF (erreur de conversion)
    for v in tirer(0.0012, 30, lambda v: v["devise"] == "XOF" and v["magasin_id"] != "WEB01"):
        v["prix_unitaire"] = round(v["prix_unitaire"] / TAUX_EUR_XOF, 2)

    # 3. Prix saisi avec deux zéros de trop
    for v in tirer(0.0002, 8, lambda v: v["devise"] == "XOF"):
        v["prix_unitaire"] = v["prix_unitaire"] * 100

    # 4. Prix manquant
    for v in tirer(0.003, 50):
        v["prix_unitaire"] = ""

    # 5. Retours produits (événement métier normal) et quantités nulles (erreur de saisie)
    for v in tirer(0.01, 100, lambda v: v["magasin_id"] != "WEB01"):
        v["quantite"] = -1
    for v in tirer(0.0004, 15):
        v["quantite"] = 0

    # 6. Codes magasin mal saisis : minuscules / espaces, ou magasin de test inexistant
    for v in tirer(0.0006, 25, lambda v: v["magasin_id"] == "MAG02"):
        v["magasin_id"] = " mag02"
    for v in tirer(0.0003, 12):
        v["magasin_id"] = "MAG99"

    # 7. Produit inconnu du référentiel
    for v in tirer(0.0002, 10):
        v["produit_id"] = "P999"

    # 8. Un vendeur de Marcory applique très souvent la remise maximale (à vérifier avec le métier)
    for v in ventes:
        if v["vendeur_id"] == "VD031" and v["remise_pct"] == 0 and rng.random() < 0.35:
            v["remise_pct"] = 30
            v["prix_unitaire"] = arrondi(v["prix_unitaire"] * 0.7, pas=5) if v["prix_unitaire"] != "" else ""

    # 9. Fichier de caisse importé deux fois : lignes en double (même vente_id)
    doublons = [dict(v) for v in tirer(0.004, 40)]
    ventes = ventes + doublons
    ventes.sort(key=lambda v: v["vente_id"])
    return ventes


if __name__ == "__main__":
    main()
