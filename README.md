# Amazon Reviews Analytics — Groupe 2

## Projet Big Data avec PySpark

**Master 2 Informatique ISIL — Année universitaire 2026–2027**

| Information | Description |
|---|---|
| Groupe | Groupe 2 |
| Sujet | Amazon Reviews |
| Domaine | Customer Satisfaction Intelligence |
| Catégorie étudiée | Electronics |
| Environnement | Google Colab |
| Technologies | Python, Apache Spark, PySpark, Spark SQL, Pandas, Matplotlib |

### Membres du groupe

| N° | Nom et prénom |
|---:|---|
| 1 | DJOUAHRA Madjda |
| 2 | NECHAF Nosseiba |
| 3 | BACHIR Hafsa Lina |
| 4 | DEJJAZ Arwa |

---

# 1. Présentation du projet

Ce projet consiste à analyser les avis des clients Amazon à partir du dataset public **Amazon Reviews 2023**, en utilisant Apache Spark et PySpark.

L'étude porte sur la catégorie **Electronics**. Elle vise à explorer les avis, mesurer la satisfaction des clients, identifier les produits les plus commentés et repérer les produits présentant un taux élevé d'avis négatifs.

Le notebook est organisé autour de neuf tâches :

1. Chargement et exploration des données.
2. Filtrage et exploration avancée.
3. Agrégations multidimensionnelles.
4. Jointures et enrichissement des données.
5. Analyse avec Spark SQL.
6. Analyse temporelle et visualisations.
7. Fonctions de fenêtre (*Window Functions*).
8. Expérimentation des performances avec PySpark.
9. Analyse ciblée de la satisfaction client.

# 2. Source et description des données

**Dataset :** [Amazon Reviews 2023](https://amazon-reviews-2023.github.io/)

**Source des fichiers :** dépôt Hugging Face `McAuley-Lab/Amazon-Reviews-2023`.

Fichiers utilisés dans Google Colab :

- `Electronics_sample.jsonl` : échantillon des 100 000 premiers avis de la catégorie Electronics.
- `meta_Electronics_sample.jsonl` : métadonnées des produits correspondant aux identifiants présents dans l'échantillon.
- `meta_Electronics_clean.jsonl` : fichier de métadonnées après normalisation des clés.

## 2.1 Périmètre de l'étude

| Indicateur | Résultat |
|---|---:|
| Catégorie | Electronics |
| Date de téléchargement relevée | 21/12/2026 |
| Taille du fichier d'avis | 67,2 Mo |
| Taille du fichier de métadonnées | 270,3 Mo |
| Avis téléchargés initialement | 100 000 |
| Avis après suppression des doublons | 99 988 |
| Doublons supprimés | 12 |
| Identifiants produits distincts | 59 429 |
| Métadonnées récupérées | 59 429 |
| Première date d'avis | 2000-10-07 |
| Dernière date d'avis | 2023-03-18 |

L'échantillon correspond aux 100 000 premiers avis du fichier source et n'est pas un échantillon aléatoire. Les résultats décrivent donc cet échantillon et ne doivent pas être généralisés automatiquement à tous les avis de la catégorie Electronics.

Les métadonnées correspondantes ont été récupérées en parcourant le fichier source. Environ 1,6 million de lignes ont été parcourues pour retrouver les 59 429 produits recherchés.

# 3. Environnement technique

Environnement relevé dans le notebook :

| Composant | Version / information |
|---|---|
| Python | 3.13.18 |
| Apache Spark / PySpark | 4.2.1 |
| Java | 21.0.13.1 |
| Système | Linux |
| Processeurs disponibles | 2 |
| Mémoire RAM | 12 Go |
| Environnement d'exécution | Google Colab |
| Master Spark utilisé pour les tests | `local[*]` |

Les bibliothèques utilisées comprennent notamment PySpark, Pandas, Matplotlib, Seaborn et PyArrow.

# 4. Résumé des résultats

Après suppression de 12 doublons exacts, l'étude conserve **99 988 avis**. La note moyenne est de **4,26/5** et la médiane est de **5**. Les avis positifs (note supérieure ou égale à 4) représentent **80,56 %** des avis ; les avis négatifs (note inférieure ou égale à 2) représentent **12,31 %**.

L'enrichissement avec les métadonnées a permis de conserver les 99 988 avis. Les analyses temporelles portent sur 250 mois observés. Les expériences de performance montrent notamment un temps moyen de lecture inférieur pour Parquet par rapport à JSON dans l'environnement testé.

---

# 5. Réalisation des tâches

## Task 1 — Chargement et exploration des données

Le fichier JSONL a été téléchargé depuis Hugging Face puis chargé avec PySpark. Le notebook vérifie le schéma, le volume, les valeurs nulles, les doublons, les notes, les identifiants et les dates.

Opérations réalisées :

- Lecture du fichier JSONL avec Spark.
- Affichage du schéma et des premières lignes.
- Comptage des lignes et des colonnes.
- Vérification des valeurs nulles.
- Détection des doublons exacts.
- Vérification des notes et des identifiants.
- Conversion du timestamp en date.
- Suppression des doublons.
- Export du DataFrame nettoyé au format Parquet.

### Résultats

| Indicateur | Résultat |
|---|---:|
| Lignes initiales | 100 000 |
| Colonnes initiales | 10 |
| Valeurs nulles détectées dans les 10 colonnes | 0 |
| Doublons exacts | 12 |
| Lignes après nettoyage | 99 988 |
| Notes incohérentes ou nulles | 0 |
| Lignes avec identifiants contrôlés manquants | 0 |
| Période des avis | 2000-10-07 au 2023-03-18 |

Les 12 doublons exacts ont été supprimés avec `dropDuplicates()`.

**Conclusion :** le nettoyage a conservé 99 988 avis après suppression des doublons, sans valeur nulle détectée dans les colonnes contrôlées au chargement.

## Task 2 — Filtrage et exploration avancée

Des filtres ont été appliqués pour isoler plusieurs catégories d'avis :

- Avis positifs : note supérieure ou égale à 4.
- Avis négatifs : note inférieure ou égale à 2.
- Avis ayant au moins 10 votes utiles.
- Avis publiés entre 2020 et 2023.
- Produits les plus et les moins commentés.
- Avis incomplets selon le titre ou le texte.

### Résultats

| Indicateur | Nombre |
|---|---:|
| Avis positifs | 80 550 |
| Avis négatifs | 12 307 |
| Avis avec au moins 10 votes utiles | 2 585 |
| Avis entre 2020 et 2023 | 42 930 |
| Produits distincts | 59 429 |
| Avis incomplets détectés | 21 |

Les 21 avis incomplets correspondent à des commentaires vides ou ne contenant que des espaces ; ils ont été conservés dans le DataFrame nettoyé.

### Dix produits les plus commentés

| Produit (`parent_asin`) | Nombre d'avis |
|---|---:|
| B075X8471B | 326 |
| B01K8B8YA8 | 295 |
| B07GZFM1ZM | 271 |
| B010BWYDYA | 214 |
| B07H65KP63 | 203 |
| B0791TX5P5 | 202 |
| B07KTYJ769 | 160 |
| B07S764D9V | 158 |
| B0BW4PFM58 | 120 |
| B01MTF2Z37 | 110 |

**Conclusion :** les filtres permettent d'isoler les avis selon leur note, leur date et leurs votes utiles, ainsi que d'identifier les produits les plus commentés.

## Task 3 — Agrégations multidimensionnelles

Les agrégations ont été réalisées avec les fonctions PySpark `groupBy()`, `agg()`, `count()`, `avg()`, `percentile_approx()`, `sum()` et `when()`.

Les indicateurs calculés comprennent le nombre d'avis par produit, la note moyenne, les quartiles, la médiane et les proportions d'avis positifs, négatifs et neutres.

### Résultats globaux

| Indicateur | Résultat |
|---|---:|
| Nombre total d'avis | 99 988 |
| Note moyenne | 4,26/5 |
| Médiane | 5 |
| Avis positifs (note ≥ 4) | 80,56 % |
| Avis négatifs (note ≤ 2) | 12,31 % |
| Avis neutres (note = 3) | 7,13 % |

### Produits les plus appréciés

Seuil appliqué : au moins 20 avis par produit. Classement par pourcentage d'avis positifs, puis par nombre d'avis.

| Produit | Nombre d'avis | Avis positifs |
|---|---:|---:|
| B07PDHSLM6 | 33 | 100,00 % |
| B07W36WN5X | 31 | 100,00 % |
| B09TWVB2TH | 25 | 100,00 % |
| B09Z3BM734 | 25 | 100,00 % |
| B074CPK9SB | 24 | 100,00 % |

### Produits présentant les taux négatifs les plus élevés

Seuil appliqué : au moins 20 avis par produit.

| Produit | Nombre d'avis | Taux négatif |
|---|---:|---:|
| B0BM2YG2K7 | 29 | 44,83 % |
| B0BZJZKYST | 25 | 44,00 % |
| B09G3MBH6V | 28 | 35,71 % |
| B0C1J4XGB1 | 21 | 33,33 % |
| B08F6GPRH6 | 53 | 32,08 % |

**Conclusion :** les agrégations montrent une satisfaction globale majoritairement positive, tout en faisant ressortir certains produits dont le taux d'avis négatifs est élevé.

## Task 4 — Jointures et enrichissement des données

Les avis ont été enrichis avec les métadonnées des produits à l'aide de la clé `parent_asin`.

Opérations réalisées :

- Extraction des identifiants produits distincts.
- Parcours du fichier de métadonnées pour retrouver les produits recherchés.
- Normalisation des clés du fichier de métadonnées.
- Vérification des clés dupliquées.
- Sélection des colonnes utiles.
- Jointure `INNER`.
- Jointure `LEFT ANTI` pour identifier les avis sans métadonnées.

Les métadonnées retenues comprennent `product_title`, `price`, `average_rating`, `rating_number` et `main_category`.

### Résultats

| Indicateur | Résultat |
|---|---:|
| Avis avant jointure | 99 988 |
| Métadonnées sélectionnées | 59 429 |
| Identifiants produits distincts | 59 429 |
| Clés dupliquées dans les métadonnées | 0 |
| Lignes après jointure INNER | 99 988 |
| Avis sans métadonnées (LEFT ANTI) | 0 |

**Conclusion :** la jointure a enrichi les avis avec les informations des produits sans perte de lignes dans l'échantillon traité.

## Task 5 — Spark SQL

Une vue temporaire `amazon_reviews` a été créée à partir du DataFrame enrichi. Le notebook utilise Spark SQL pour effectuer plusieurs analyses :

1. Classement des produits les mieux notés, avec au moins 20 avis.
2. Classement des produits selon leur taux d'avis négatifs, avec au moins 20 avis.
3. Analyse du nombre d'avis, de la note moyenne et des taux positifs et négatifs par catégorie principale.
4. Requête utilisant une CTE (`WITH`) et une sous-requête pour sélectionner les produits dont la note moyenne dépasse la moyenne des produits retenus.

### Exemple de résultat — Produits les mieux notés

| Produit | Nombre d'avis | Note moyenne |
|---|---:|---:|
| B09Z3BM734 | 25 | 4,96 |
| B0BHZ1GDVT | 28 | 4,93 |
| B0B6QHB66K | 23 | 4,91 |
| B006GWO5WK | 43 | 4,84 |
| B0792K2BK6 | 31 | 4,84 |

### Vérification SQL / DataFrame

La première requête SQL a été comparée à son équivalent DataFrame.

**Résultat affiché dans le notebook :** `Résultats identiques : True`.

**Conclusion :** Spark SQL permet de réaliser les mêmes analyses que l'API DataFrame avec une syntaxe déclarative. La comparaison confirme l'identité des résultats pour le classement testé.

## Task 6 — Analyse temporelle et visualisations

Les avis ont été regroupés par mois à partir de la colonne `review_date`. Les indicateurs calculés sont :

- Le nombre d'avis par mois.
- La note moyenne mensuelle.
- Le taux d'avis négatifs mensuel.

### Résultats

| Indicateur | Résultat |
|---|---:|
| Nombre de mois analysés | 250 |
| Seuil appliqué au graphique des avis négatifs | 20 avis par mois |
| Mois conservés après filtrage | 179 |

Deux visualisations sont produites avec Matplotlib :

1. Évolution mensuelle du nombre d'avis et de la note moyenne.
2. Évolution mensuelle du taux d'avis négatifs, en conservant les mois ayant au moins 20 avis.

Les graphiques sont enregistrés dans le notebook sous le dossier `/content/output/figures/`.

**Conclusion :** l'analyse temporelle permet d'observer les variations mensuelles du volume d'avis et de la satisfaction. Le filtrage des mois à faible volume limite l'interprétation de taux calculés sur peu d'observations.

## Task 7 — Fonctions de fenêtre (*Window Functions*)

Le notebook utilise les fonctions de fenêtre suivantes :

- `rank()` : classement global des produits ayant au moins 20 avis.
- `partitionBy("main_category")` : classement des produits à l'intérieur de chaque catégorie.
- `lag()` : comparaison de la note moyenne d'un mois avec celle du mois observé précédemment.
- `rowsBetween(-2, 0)` avec `avg()` : calcul d'une moyenne mobile sur trois périodes observées.

### Exemple de classement global

| Rang | Produit | Nombre d'avis | Note moyenne |
|---:|---|---:|---:|
| 1 | B09Z3BM734 | 25 | 4,96 |
| 2 | B0BHZ1GDVT | 28 | 4,93 |
| 3 | B0B6QHB66K | 23 | 4,91 |
| 4 | B006GWO5WK | 43 | 4,84 |
| 4 | B0792K2BK6 | 31 | 4,84 |

Deux produits partagent le rang 4 en raison de l'utilisation de `rank()`.

**Conclusion :** les fonctions de fenêtre permettent de réaliser des classements et de comparer les périodes tout en conservant les résultats détaillés.

## Task 8 — Expérimentation des performances avec PySpark

Les expériences ont été réalisées dans Google Colab avec le même échantillon nettoyé de 99 988 avis.

### 8.1 Comparaison JSON et Parquet

Trois exécutions ont été effectuées pour chaque format.

| Format | Exécution 1 | Exécution 2 | Exécution 3 | Temps moyen |
|---|---:|---:|---:|---:|
| JSON | 1,56 s | 1,43 s | 1,47 s | 1,49 s |
| Parquet | — | — | — | 0,26 s |

Le temps moyen Parquet est celui affiché dans le notebook. Les trois temps individuels Parquet ne sont pas affichés dans la sortie sauvegardée.

Dans cette expérimentation, la lecture Parquet est plus rapide que la lecture JSON.

### 8.2 Partitionnement

Le notebook réalise deux écritures Parquet partitionnées :

- Partitionnement par année (`year`).
- Partitionnement par mois (`year_month`).

Les schémas des fichiers partitionnés sont ensuite vérifiés. Le notebook ne présente pas de tableau de comparaison chronométrée entre ces deux stratégies.

### 8.3 Mise en cache

Le DataFrame nettoyé est mis en cache avec `cache()`, puis deux comptages sont chronométrés.

| Mesure | Temps |
|---|---:|
| Premier calcul | 1,64 s |
| Deuxième calcul | 1,97 s |

Dans cette exécution, le deuxième calcul n'est pas plus rapide que le premier. Ces mesures ne permettent donc pas de conclure à un gain de temps lié au cache pour cet essai.

### 8.4 Comparaison `local[1]` et `local[*]`

Trois exécutions ont été réalisées pour chaque mode, avec 99 988 lignes lues.

| Mode | Exécution 1 | Exécution 2 | Exécution 3 | Temps moyen |
|---|---:|---:|---:|---:|
| `local[1]` | 3,77 s | 3,39 s | 2,41 s | 3,19 s |
| `local[*]` | 1,67 s | 1,71 s | 1,70 s | 1,69 s |

Dans cet environnement Colab, `local[*]` obtient un temps moyen inférieur à `local[1]`.

### 8.5 Inférence du schéma et schéma explicite

Le notebook compare la lecture avec inférence automatique du schéma et la lecture avec un schéma explicite.

| Méthode | Temps moyen |
|---|---:|
| Inférence automatique | 2,29 s |
| Schéma explicite | 0,72 s |

Le schéma explicite présente un temps moyen inférieur dans cette expérimentation.

### 8.6 Analyse des plans et stratégies de jointure

La méthode `explain("formatted")` est utilisée pour examiner les plans physiques. Les plans observés comprennent notamment `Scan JSON`, `Filter`, `HashAggregate`, `Exchange`, `SortMergeJoin` et `BroadcastHashJoin`.

Le notebook construit une jointure classique avec le broadcast automatique désactivé, puis une jointure avec `broadcast()` explicite. Les deux résultats affichent 99 988 lignes. Les plans physiques sont sauvegardés dans :

- `plan_sortmergejoin.png`
- `plan_broadcastjoin.png`

Les sorties sauvegardées ne permettent pas de présenter une comparaison complète et vérifiable des temps moyens des deux stratégies. Aucun gain chronométrique chiffré n'est donc annoncé ici.

### Limites des expérimentations

Les temps peuvent varier selon les ressources disponibles dans Google Colab, l'état du cache, les optimisations Spark et les conditions d'exécution. Les résultats sont propres à l'échantillon et à l'environnement utilisés.

**Conclusion :** les tests montrent un temps moyen de lecture inférieur pour Parquet, un avantage de `local[*]` par rapport à `local[1]` et un temps inférieur avec schéma explicite. Les résultats du cache et les temps de jointure ne permettent pas d'affirmer un gain dans les mesures sauvegardées.

## Task 9 — Analyse ciblée : Customer Satisfaction Intelligence

Cette tâche utilise les avis enrichis et les données de satisfaction pour repérer des produits présentant des taux d'avis négatifs élevés et examiner les avis négatifs jugés utiles.

### 9.1 Produits présentant les taux négatifs les plus élevés

Le calcul est réalisé sur les produits ayant au moins 20 avis. Un avis est considéré comme négatif lorsque sa note est inférieure ou égale à 2.

| Produit | Nombre d'avis | Avis négatifs | Taux négatif |
|---|---:|---:|---:|
| B0BM2YG2K7 | 29 | 13 | 44,83 % |
| B0BZJZKYST | 25 | 11 | 44,00 % |
| B09G3MBH6V | 28 | 10 | 35,71 % |
| B0C1J4XGB1 | 21 | 7 | 33,33 % |
| B08F6GPRH6 | 53 | 17 | 32,08 % |

Ces résultats signalent des produits qui pourraient faire l'objet d'une analyse complémentaire. Ils ne suffisent pas à établir la cause de l'insatisfaction.

### 9.2 Évolution mensuelle du taux d'avis négatifs

Le notebook calcule, pour chaque mois, le nombre total d'avis, le nombre d'avis négatifs et le taux négatif. Une vue filtrée conserve les mois ayant au moins 20 avis.

### 9.3 Avis négatifs ayant au moins 10 votes utiles

Le notebook sélectionne les avis dont la note est inférieure ou égale à 2 et qui possèdent au moins 10 votes utiles. Ils sont triés par nombre de votes utiles décroissant.

Exemples présents dans la sortie du notebook :

| Produit | Note | Votes utiles | Date |
|---|---:|---:|---|
| B08C4K4SMW | 1 | 956 | 2020-10-16 |
| B07H65KP63 | 1 | 809 | 2019-12-21 |
| B07BX4X77P | 2 | 288 | 2012-01-27 |
| B004Z50L6E | 2 | 248 | 2011-07-07 |
| B00TZAO9D0 | 1 | 233 | 2015-04-20 |

Les votes utiles indiquent que certains avis ont été jugés utiles par d'autres utilisateurs. Ils ne prouvent ni l'exactitude du commentaire ni une relation de causalité avec la satisfaction.

**Conclusion :** cette analyse permet de repérer les produits ayant un taux négatif élevé et d'isoler des avis négatifs ayant reçu de nombreux votes utiles, afin de guider une investigation complémentaire.

---

# 6. Limites générales du projet

- L'étude utilise les 100 000 premiers avis du fichier source et non l'intégralité du dataset Amazon Reviews 2023.
- L'échantillon n'est pas aléatoire et peut ne pas être représentatif de toute la catégorie Electronics.
- L'analyse porte uniquement sur la catégorie Electronics.
- Certains produits disposent de peu d'avis ; leurs indicateurs peuvent être sensibles à quelques évaluations.
- Les périodes temporelles ne contiennent pas toutes le même nombre d'avis.
- Les votes utiles ne constituent pas une mesure objective de la qualité d'un commentaire.
- Les temps d'exécution dépendent des ressources et des conditions de Google Colab.
- Les données ne permettent pas, à elles seules, d'identifier les causes réelles de l'insatisfaction.

# 7. Organisation du dépôt GitHub

Le dépôt doit contenir le notebook et les fichiers réellement déposés sur GitHub. Exemple d'organisation possible :

```text
BigData_M2_Groupe02_AmazonReviews/
│
├── README.md
├── .gitignore
│
├── notebooks/
│   └── Amazon_Reviews_Group2.ipynb
│
├── src/
│   └── analysis.py
│
└── output/
    ├── figures/
    │   ├── g1.png
    │   └── g2.png
    ├── logs/
    └── screenshots/
```

Les noms et chemins doivent être adaptés à l'organisation réelle du dépôt GitHub.

Les fichiers JSONL et les données Parquet générés pendant l'exécution sont conservés dans Google Colab et ne sont pas inclus dans le dépôt.

# 8. Contributions individuelles

Répartition des tâches indiquée pour le travail du groupe :

| Membre | Responsabilités |
|---|---|
| DJOUAHRA Madjda | Tasks 1 à 3 : chargement, qualité, filtrage et agrégations |
| NECHAF Nosseiba | Tasks 6 et 7 : visualisations et fonctions de fenêtre |
| BACHIR Hafsa Lina | Tasks 4 et 5 : jointures et Spark SQL |
| DEJJAZ Arwa | Tasks 8 et 9 : expérimentations de performance et analyse ciblée de la satisfaction |

# 9. Installation et exécution

Le projet a été réalisé dans **Google Colab**. Pour reproduire l'exécution dans un environnement Python compatible, les bibliothèques utilisées peuvent être installées avec :

```bash
pip install pyspark pandas matplotlib seaborn pyarrow
```

Il faut ensuite :

1. Démarrer un environnement Spark compatible.
2. Télécharger ou placer les fichiers JSONL dans l'environnement.
3. Adapter les chemins des fichiers dans le notebook.
4. Exécuter les cellules dans l'ordre.

Le notebook principal est `Amazon_Reviews_Group2.ipynb`.

Les données brutes et les fichiers Parquet ne sont pas inclus dans le dépôt GitHub.

# 10. Conclusion générale

Ce projet a permis de mettre en pratique les principales fonctionnalités d'Apache Spark et de PySpark pour le traitement et l'analyse d'un échantillon d'avis clients Amazon.

Les neuf tâches du notebook couvrent le chargement et le nettoyage des données, le filtrage, les agrégations, les jointures, Spark SQL, l'analyse temporelle, les fonctions de fenêtre, les expérimentations de performance et l'analyse ciblée de la satisfaction client.

Les résultats montrent une satisfaction globalement positive dans l'échantillon étudié, tout en mettant en évidence certains produits ayant des taux d'avis négatifs élevés. Les expérimentations techniques illustrent également l'intérêt de comparer les formats de stockage, les modes d'exécution et les stratégies de lecture dans un environnement Spark.

Cette étude constitue une démarche exploratoire d'aide à la décision pour identifier les produits nécessitant une investigation complémentaire, tout en tenant compte des limites de l'échantillon et de l'environnement d'exécution.
