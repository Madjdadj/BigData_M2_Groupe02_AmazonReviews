# Amazon Reviews Analytics — Groupe 2

## Projet Big Data avec PySpark

**Master 2 Informatique ISIL  — Année universitaire 2026–2027**

| Information | Description |
|---|---|
| Groupe | G2 |
| Sujet | Amazon Reviews |
| Domaine | Customer Satisfaction Intelligence |
| Catégorie étudiée | Electronics |
| Environnement | Google Colab |
| Technologies | Python, Apache Spark, PySpark, Spark SQL, Pandas, Matplotlib |

### Membres du groupe

| N° | Nom et prénom |
|---|---|
| 1 | DJOUAHRA Madjda |
| 2 | NECHAF Nosseiba |
| 3 | BACHIR Hafsa Lina |
| 4 | DEJJAZ Arwa |

---

# 1. Présentation du projet

Ce projet consiste à analyser les avis des clients Amazon à partir du dataset public **Amazon Reviews 2023**, en utilisant Apache Spark et PySpark.

L'objectif est d'exploiter les avis de la catégorie Electronics afin de comprendre la satisfaction des clients, d'identifier les produits les mieux évalués et ceux qui présentent des signes d'insatisfaction.

Le projet comprend neuf tâches :

1. Chargement, exploration et qualité des données.
2. Sélection, filtrage et tri avancés.
3. Agrégations multidimensionnelles.
4. Jointures et enrichissement des données.
5. Analyse avec Spark SQL.
6. Analyse temporelle et visualisations.
7. Fonctions de fenêtre (Window Functions).
8. Étude expérimentale des performances.
9. Analyse spécialisée de la satisfaction client.

# 2. Source et description des données

**Source :** [Amazon Reviews 2023 Dataset](https://amazon-reviews-2023.github.io/)

**Fichiers utilisés :**
- `Electronics_sample.jsonl` : 100 000 premiers avis de la catégorie Electronics.
- `meta_Electronics_sample.jsonl` : métadonnées des produits présents dans l'échantillon.

Les fichiers sources proviennent de Hugging Face (`McAuley-Lab/Amazon-Reviews-2023`).

Les données sont au format JSONL et contiennent notamment les identifiants des produits, les notes, les commentaires, les dates, les votes utiles et les informations descriptives des produits.

## 2.1 Périmètre de l'étude

| Indicateur | Résultat |
|---|---:|
| Catégorie | Electronics |
| Date de téléchargement | 21/12/2026 |
| Taille de `Electronics_sample.jsonl` (partie utilisée) | 67,2 Mo |
| Taille de `meta_Electronics_sample.jsonl` (partie utilisée) | 270,3 Mo |
| Avis téléchargés initialement | 100 000 |
| Avis après nettoyage | 99 988 |
| Doublons supprimés | 12 |
| Produits distincts | 59 429 |
| Métadonnées récupérées | 59 429 |
| Première date d'avis | 2000-10-07 |
| Dernière date d'avis | 2023-03-18 |

Un échantillon de 100 000 avis a été extrait afin de disposer d'un périmètre adapté aux ressources de Google Colab et de réaliser les expérimentations de traitement distribué.

Cet échantillon correspond aux 100 000 premiers avis du fichier source. Il n'est pas tiré au hasard et peut donc ne pas être représentatif de l'ensemble de la catégorie.

Les métadonnées ont été récupérées en parcourant le fichier source (environ 1,6 million de lignes parcourues) et en conservant les produits correspondant aux identifiants présents dans l'échantillon d'avis.

# 3. Environnement technique

L'environnement relevé dans le notebook est le suivant :

| Composant | Version |
|---|---|
| Python | 3.13.18 |
| Apache Spark / PySpark | 4.2.1 |
| Java | 21.0.13.1 |
| Pandas | 2.2.3 |
| Matplotlib | 3.10.0 |
| Seaborn | 0.13.2 |
| PyArrow | 23.0.1 |
| Système | Linux |
| Processeurs disponibles | 2 |
| RAM | 12 Go |
| Environnement | Google Colab |

# 4. Résumé exécutif

L'étude porte sur 99 988 avis clients de la catégorie Electronics, après suppression de 12 doublons exacts. La note moyenne globale est de 4,26/5 et la médiane est de 5. Les avis positifs représentent 80,56 % des observations, contre 12,31 % d'avis négatifs et 7,13 % d'avis neutres. Les données ont été enrichies avec 59 429 métadonnées produits, sans perte d'avis lors de la jointure INNER. Les analyses temporelles et les fonctions de fenêtre ont permis d'étudier les variations de satisfaction et de classer les produits. L'analyse spécialisée a identifié 68 périodes de dégradation selon les critères définis et cinq produits présentant au moins deux transitions annuelles consécutives de dégradation. Enfin, les expériences de performance ont mis en évidence l'intérêt du format Parquet, de la mise en cache et du Broadcast Join dans l'environnement utilisé.

---

# 5. Réalisation des tâches

## Task 1 — Chargement, exploration et qualité des données

Les données ont été téléchargées depuis le dataset Amazon Reviews 2023 et chargées avec PySpark (schéma inféré automatiquement, puis vérifié avec `printSchema()`).

Les opérations réalisées :

- Lecture du fichier JSONL.
- Affichage du nombre de lignes et de colonnes.
- Vérification des types de données.
- Détection des valeurs nulles.
- Détection des doublons exacts.
- Vérification des notes et des dates.
- Détection des titres et commentaires vides.
- Nettoyage des doublons.
- Export des données nettoyées au format Parquet.

### Résultats

| Indicateur | Résultat |
|---|---:|
| Nombre de lignes initiales | 100 000 |
| Nombre de colonnes | 10 |
| Valeurs nulles détectées | 0 |
| Doublons exacts | 12 |
| Lignes après nettoyage | 99 988 |
| Titres vides | 0 |
| Commentaires vides ou ne contenant que des espaces | 21 |
| Notes hors intervalle [1,5] | 0 |
| Valeurs incohérentes contrôlées | 0 |
| Identifiants manquants contrôlés | 0 |

Les 12 doublons exacts ont été supprimés avec `dropDuplicates()`.

Les 21 commentaires vides (après suppression des espaces) ont été conservés, car les notes associées restent exploitables pour l'analyse de satisfaction.

La période couverte par les avis s'étend du 7 octobre 2000 au 18 mars 2023.

**Conclusion :** le nettoyage a permis de conserver 99 988 avis exploitables, sans supprimer les commentaires vides dont les notes restent utiles.

## Task 2 — Sélection, filtrage et tri avancés

Plusieurs filtres ont été appliqués pour répondre à des questions métier :

- Avis positifs : note supérieure ou égale à 4.
- Avis négatifs : note inférieure ou égale à 2.
- Avis ayant au moins 10 votes utiles.
- Avis publiés entre 2020 et 2023.
- Produits les plus et les moins commentés.
- Identification des avis incomplets.

### Résultats

| Indicateur | Nombre |
|---|---:|
| Avis positifs | 80 550 |
| Avis négatifs | 12 307 |
| Avis avec au moins 10 votes utiles | 2 585 |
| Avis entre 2020 et 2023 | 42 930 |
| Produits distincts | 59 429 |
| Avis incomplets (texte vide après suppression des espaces) | 21 |

### Produits les plus commentés

| Produit | Nombre d'avis |
|---|---:|
| B075X8471B | 326 |
| B01K8B8YA8 | 295 |
| B07GZFM1ZM | 271 |
| B010BWYDYA | 214 |
| B07H65KP63 | 203 |

Le produit B075X8471B est le plus commenté dans l'échantillon, avec 326 avis. À l'inverse, de nombreux produits n'ont reçu qu'un seul avis.

**Conclusion :** les filtres permettent d'isoler différents groupes d'avis et d'identifier les produits qui concentrent le plus de commentaires.

## Task 3 — Agrégations multidimensionnelles

Les agrégations ont été réalisées avec les fonctions PySpark suivantes : `groupBy()`, `agg()`, `count()`, `avg()`, `sum()`, `when()` et `percentile_approx()`.

Les indicateurs calculés comprennent : le nombre d'avis par produit, la note moyenne, la médiane, les quartiles Q1 et Q3, et les pourcentages d'avis positifs, négatifs et neutres.

### Résultats globaux

| Indicateur | Résultat |
|---|---:|
| Nombre total d'avis | 99 988 |
| Note moyenne | 4,26/5 |
| Médiane | 5 |
| Avis positifs | 80,56 % |
| Avis négatifs | 12,31 % |
| Avis neutres | 7,13 % |

Les catégories sont définies ainsi :

- Positifs : note supérieure ou égale à 4.
- Négatifs : note inférieure ou égale à 2.
- Neutres : note égale à 3.

Les pourcentages sont calculés en divisant le nombre d'avis de chaque catégorie par le nombre total d'avis du groupe concerné.

### Produits les plus appréciés

Seuil minimal : 20 avis par produit. Tri par pourcentage d'avis positifs, puis par nombre d'avis.

| Produit | Nombre d'avis | % positifs |
|---|---:|---:|
| B07PDHSLM6 | 33 | 100,00 % |
| B07W36WN5X | 31 | 100,00 % |
| B09TWVB2TH | 25 | 100,00 % |
| B09Z3BM734 | 25 | 100,00 % |
| B074CPK9SB | 24 | 100,00 % |

Le classement par note moyenne est présenté dans la Task 5 (requête 1) et la Task 7.

### Produits présentant les taux négatifs les plus élevés

| Produit | Nombre d'avis | Taux négatif |
|---|---:|---:|
| B0BM2YG2K7 | 29 | 44,83 % |
| B0BZJZKYST | 25 | 44,00 % |
| B09G3MBH6V | 28 | 35,71 % |
| B0C1J4XGB1 | 21 | 33,33 % |
| B08F6GPRH6 | 53 | 32,08 % |

**Conclusion :** les agrégations montrent une satisfaction globale élevée, mais certains produits présentent des taux d'avis négatifs importants et méritent une analyse complémentaire.

## Task 4 — Jointures et enrichissement des données

Les avis ont été enrichis à partir des métadonnées des produits en utilisant la clé `parent_asin`.

Les opérations réalisées :

- Extraction des identifiants produits distincts.
- Récupération des métadonnées correspondantes.
- Nettoyage des clés et des noms de colonnes.
- Vérification des doublons dans les métadonnées.
- Sélection des colonnes utiles.
- Réalisation d'une jointure INNER.
- Réalisation d'une jointure LEFT ANTI.

### Résultats

| Jointure | Type | Lignes en entrée | Lignes en sortie | Non-appariées |
|---|---|---:|---:|---:|
| Avis ↔ métadonnées | INNER | 99 988 | 99 988 | 0 |
| Avis sans métadonnées | LEFT ANTI | 99 988 | 0 | 0 |

Autres contrôles : 59 429 identifiants produits distincts, 59 429 métadonnées récupérées, 0 clé dupliquée dans les métadonnées. La clé `parent_asin` est donc unique côté métadonnées (relation plusieurs-à-un : plusieurs avis pour un produit).

Les métadonnées sélectionnées comprennent notamment `product_title`, `price`, `average_rating`, `rating_number` et `main_category`.

La jointure INNER n'a entraîné aucune perte d'avis. La jointure LEFT ANTI a permis de vérifier qu'aucun avis ne restait sans correspondance dans les métadonnées sélectionnées.

**Conclusion :** l'enrichissement a permis d'ajouter des informations descriptives sur les produits tout en conservant les 99 988 avis.

## Task 5 — Spark SQL

Une vue temporaire nommée `amazon_reviews` a été créée à partir du DataFrame enrichi. Quatre requêtes SQL ont été réalisées.

### Requête 1 — Produits les mieux notés

Cette requête utilise `GROUP BY`, `HAVING`, `ORDER BY` et `LIMIT` pour identifier les produits ayant au moins 20 avis et les meilleures notes moyennes.

| Produit | Nombre d'avis | Note moyenne |
|---|---:|---:|
| B09Z3BM734 | 25 | 4,96 |
| B0BHZ1GDVT | 28 | 4,93 |
| B0B6QHB66K | 23 | 4,91 |
| B006GWO5WK | 43 | 4,84 |
| B0792K2BK6 | 31 | 4,84 |

### Requête 2 — Produits présentant les taux négatifs les plus élevés

Cette requête calcule le pourcentage d'avis négatifs par produit, en retenant les produits ayant au moins 20 avis. Les résultats sont identiques à ceux du tableau de la Task 3 (B0BM2YG2K7 : 44,83 %, B0BZJZKYST : 44,00 %, etc.).

### Requête 3 — Analyse par catégorie

Cette requête calcule le nombre d'avis, la note moyenne et les taux positifs et négatifs par catégorie principale (`main_category`). Les catégories les plus représentées sont « All Electronics » (28 780 avis, note moyenne 4,26) et « Computers » (25 564 avis, note moyenne 4,26). Les catégories avec très peu d'avis (1 ou 2) affichent des notes extrêmes peu interprétables. De plus, 1 544 avis ont une catégorie principale manquante (`NULL`).

### Requête 4 — CTE et sous-requête

Cette requête utilise une CTE (`WITH`) pour calculer les statistiques par produit (au moins 20 avis), puis une sous-requête pour ne garder que les produits dont la note moyenne dépasse la moyenne de l'ensemble des produits retenus.

```sql
WITH product_stats AS (
    SELECT parent_asin,
           COUNT(*) AS nb_reviews,
           AVG(rating) AS avg_rating
    FROM amazon_reviews
    GROUP BY parent_asin
    HAVING COUNT(*) >= 20
)
SELECT parent_asin, nb_reviews, ROUND(avg_rating, 2) AS avg_rating
FROM product_stats
WHERE avg_rating > (SELECT AVG(avg_rating) FROM product_stats)
ORDER BY avg_rating DESC
LIMIT 10
```

**Résultat :**

| Produit | Nombre d'avis | Note moyenne |
|---|---:|---:|
| B09Z3BM734 | 25 | 4,96 |
| B0BHZ1GDVT | 28 | 4,93 |
| B0B6QHB66K | 23 | 4,91 |
| B006GWO5WK | 43 | 4,84 |
| B0792K2BK6 | 31 | 4,84 |
| B007T356BO | 36 | 4,83 |
| B08DLSLCF3 | 38 | 4,82 |
| B07PDHSLM6 | 33 | 4,82 |
| B09TWVB2TH | 25 | 4,80 |
| B074CPK9SB | 24 | 4,79 |

Les dix premiers produits sont identiques à ceux de la requête 1, ce qui est cohérent : les produits les mieux notés dépassent largement la moyenne des produits retenus.

### Vérification SQL / DataFrame

La première requête SQL a été comparée à son équivalent DataFrame. **Résultat :** `Résultats identiques : True`. Les deux approches produisent donc le même classement des produits.

**Conclusion :** Spark SQL permet d'exprimer les analyses métier avec une syntaxe déclarative et de vérifier la cohérence des résultats avec l'API DataFrame.

## Task 6 — Analyse temporelle et visualisations

Les avis ont été regroupés par mois à partir de la colonne `review_date`. Les indicateurs calculés sont le nombre d'avis par mois, la note moyenne mensuelle et le taux d'avis négatifs mensuel.

### Résultats

| Indicateur | Résultat |
|---|---:|
| Nombre de mois analysés | 250 |
| Seuil minimal pour l'analyse filtrée | 20 avis par mois |
| Mois conservés après filtrage | 179 |

### Graphique 1 — Évolution mensuelle du nombre d'avis et de la note moyenne

![Évolution des avis](output/figures/g1.png)

**Interprétation :** le volume d'avis reste très faible (moins de 50 avis par mois) jusqu'en 2010, puis augmente fortement à partir de 2012 pour dépasser 1 000 avis par mois à partir de 2019. Le pic mensuel est observé vers début 2020 (environ 1 750 avis). Le nombre d'avis baisse ensuite par moments, puis remonte, et le dernier point (mars 2023) est nettement plus bas, car le mois est incomplet (les données s'arrêtent le 18 mars 2023). La note moyenne est très instable avant 2010, avec des valeurs allant d'environ 2,3 à 5, car elle est calculée sur très peu d'avis. Elle se stabilise ensuite autour de 4,2 à 4,5 à mesure que le volume augmente.

### Graphique 2 — Évolution mensuelle du taux d'avis négatifs

![Taux d'avis négatifs](output/figures/g2.png)

Ce graphique conserve uniquement les mois ayant au moins 20 avis afin de limiter l'interprétation de taux calculés sur de très faibles volumes.

**Interprétation :** avant 2012, le taux d'avis négatifs varie fortement d'un mois à l'autre (de moins de 5 % à environ 28 %), car les mois retenus comptent encore peu d'avis. À partir de 2012, il se stabilise entre 9 % et 16 % environ, autour de 12 %, ce qui est proche du taux global de 12,31 %. On observe une légère hausse entre 2020 et 2022 (autour de 12 % à 15 %), sans rupture marquée. Aucune dégradation brutale de la satisfaction globale n'apparaît au niveau mensuel : les dégradations repérées en Task 9 concernent des produits précis, pas l'ensemble de l'échantillon.

Les graphiques sont générés avec Matplotlib.

**Conclusion :** l'analyse temporelle permet d'étudier les variations de l'activité et de la satisfaction mensuelle. Le filtrage des mois améliore la prudence de l'interprétation.

## Task 7 — Fonctions de fenêtre (Window Functions)

Les fonctions de fenêtre permettent d'effectuer des calculs en conservant le détail des lignes.

| Analyse | Fonction(s) utilisée(s) | Résultat principal |
|---|---|---|
| Classement global et par catégorie | `rank()`, `partitionBy("main_category")` | Classement des produits ayant au moins 20 avis |
| Variation entre périodes | `lag()` | Colonne `variation` : différence de note moyenne avec la période précédente |
| Moyenne mobile | `avg()` avec `rowsBetween(-2, 0)` | Lissage de la note moyenne sur trois périodes observées |

### 7.1 Classement global des produits

| Rang | Produit | Nombre d'avis | Note moyenne |
|---:|---|---:|---:|
| 1 | B09Z3BM734 | 25 | 4,96 |
| 2 | B0BHZ1GDVT | 28 | 4,93 |
| 3 | B0B6QHB66K | 23 | 4,91 |
| 4 | B006GWO5WK | 43 | 4,84 |
| 4 | B0792K2BK6 | 31 | 4,84 |

Deux produits ont le même rang 4, car `rank()` attribue le même rang aux ex æquo.

### 7.2 Évolution mensuelle

La fonction `lag()` compare la note moyenne d'un mois avec celle de la période observée précédente. La colonne `variation` représente la différence entre les deux notes moyennes.

### 7.3 Moyenne mobile

Une moyenne mobile sur trois périodes observées a été calculée avec `rowsBetween(-2, 0)` (la ligne courante et les deux précédentes). Elle lisse les variations des notes moyennes.

### 7.4 Classement par catégorie

Les produits sont classés par `main_category`, en conservant ceux qui possèdent au moins 20 avis.

**Conclusion :** les fonctions de fenêtre permettent d'effectuer des classements et des analyses temporelles sans réduire le DataFrame à une seule ligne par groupe.

## Task 8 — Étude expérimentale des performances

Les expériences ont été réalisées dans Google Colab avec PySpark 4.2.1, sur le même échantillon nettoyé de 99 988 avis. Machine : 2 processeurs, 12 Go de RAM, Java 21.0.13.1, Python 3.13.18.

### 8.1 Comparaison JSON et Parquet

Trois exécutions ont été réalisées pour chaque format.

| Format | Exécution 1 | Exécution 2 | Exécution 3 | Temps moyen |
|---|---:|---:|---:|---:|
| JSON | 4,02 s | 2,07 s | 1,42 s | 2,50 s |
| Parquet | 1,02 s | 0,35 s | 0,31 s | 0,56 s |

Les deux formats contiennent les mêmes 99 988 lignes. Dans cette expérimentation, Parquet présente un temps moyen inférieur à JSON.

### 8.2 Comparaison du partitionnement

Une agrégation par note a été testée avec deux et quatre partitions.

| Nombre de partitions | Exécution 1 | Exécution 2 | Exécution 3 | Temps moyen |
|---|---:|---:|---:|---:|
| 2 | 2,06 s | 2,43 s | 2,25 s | 2,25 s |
| 4 | 2,38 s | 3,78 s | 2,24 s | 2,80 s |

Dans cet environnement, deux partitions ont obtenu un meilleur temps moyen pour cette opération.

### 8.3 Comparaison avec et sans cache

Une première exécution a été réalisée pour charger les données en cache, puis une deuxième exécution a été mesurée.

| Exécution | Temps |
|---|---:|
| Premier calcul | 13,60 s |
| Deuxième calcul | 1,99 s |

La deuxième exécution est plus rapide après la mise en cache. Cette mesure comprend toutefois le coût de chargement initial dans la première exécution.

### 8.4 Analyse du plan d'exécution

La méthode `explain("formatted")` a été utilisée pour analyser le plan physique. Les opérateurs observés comprennent :

- `Scan JSON` : lecture des données.
- `Filter` : filtrage des lignes.
- `HashAggregate` : agrégation.
- `Exchange` : échange de données entre partitions (shuffle).
- `AdaptiveSparkPlan` : optimisation adaptative de Spark.

Les captures sont dans `output/screenshots/` et les sorties complètes dans `output/logs/`.

### 8.5 Comparaison des stratégies de jointure

Une première comparaison, avec les réglages par défaut, a donné :

| Stratégie annoncée | Nombre de lignes | Temps |
|---|---:|---:|
| Jointure classique | 99 988 | 4,54 s |
| Broadcast Join | 99 988 | 4,91 s |

L'inspection des plans physiques a montré que Spark utilisait `BroadcastHashJoin` dans les deux cas : cette première mesure ne comparait donc pas réellement une jointure classique à une jointure Broadcast.

Nouvelle mesure : pour la jointure classique, le broadcast automatique est désactivé (`spark.sql.autoBroadcastJoinThreshold = -1`) et l'exécution adaptative (AQE) aussi ; pour l'autre, `broadcast()` est appliqué explicitement. Le cache est vidé avant chaque exécution.

| Stratégie | Plan observé | Exécution 1 | Exécution 2 | Exécution 3 | Temps moyen |
|---|---|---:|---:|---:|---:|
| Jointure classique | SortMergeJoin | 19,99 s | 15,00 s | 14,18 s | 16,39 s |
| Broadcast Join | BroadcastHashJoin | 4,25 s | 6,07 s | 3,45 s | 4,59 s |

**Interprétation :** le plan de la jointure classique contient `SortMergeJoin`, avec un `Exchange` (shuffle) et un `Sort` sur chacune des deux tables. Le plan Broadcast contient `BroadcastHashJoin` : les 59 429 lignes de métadonnées sont envoyées à tous les exécuteurs, ce qui évite de redistribuer et de trier les 99 988 avis. Dans cette expérience, le Broadcast est environ 3,6 fois plus rapide (4,59 s contre 16,39 s en moyenne). La comparaison n'est toutefois pas parfaitement isolée : l'exécution adaptative (AQE) était désactivée pour la jointure classique et activée pour le Broadcast, et une partie de l'écart peut venir de ce réglage.

### Limites de l'expérimentation

Les mesures peuvent varier selon les ressources disponibles, l'état du cache, les optimisations de Spark et l'environnement Google Colab. Les résultats ne doivent pas être considérés comme universels.

**Conclusion :** dans le contexte testé, le format Parquet est plus rapide que JSON, la mise en cache accélère les calculs répétés, et deux partitions donnent un meilleur temps moyen que quatre sur cette opération. Le Broadcast Join est nettement plus rapide que la jointure SortMergeJoin lorsque la table de métadonnées est petite par rapport à celle des avis. Ces conclusions restent limitées à un échantillon de 99 988 avis et à l'environnement Colab utilisé.

## Task 9 — Analyse spécialisée : Customer Satisfaction Intelligence

L'objectif est de repérer les produits dont la satisfaction se dégrade dans le temps et d'étudier l'influence du volume d'avis et des votes utiles sur la stabilité des indicateurs.

### 9.1 Évolution annuelle de la satisfaction par produit

Les avis ont été regroupés par produit et par année. Les indicateurs calculés sont le nombre d'avis, la note moyenne annuelle, le nombre et le taux d'avis négatifs, le total et la moyenne des votes utiles.

Un seuil minimal de 5 avis par produit et par année a été utilisé pour l'analyse exploratoire.

### 9.2 Détection des périodes de dégradation

La fonction `lag()` permet de comparer les indicateurs d'une période avec ceux de la période observée précédente.

Une période est considérée comme une dégradation lorsque la note moyenne diminue et que le taux d'avis négatifs augmente.

Avec au moins 10 avis dans chacune des deux périodes comparées, 68 périodes de dégradation ont été détectées.

| Produit | Période | Note précédente | Note actuelle | Taux négatif précédent | Taux négatif actuel |
|---|---|---:|---:|---:|---:|
| B0043T7FXE | 2019–2020 | 4,45 | 3,45 | 9,09 % | 45,45 % |
| B08XNCHTCY | 2021–2022 | 4,54 | 3,36 | 7,14 % | 35,71 % |
| B0BS2TMK39 | 2019–2020 | 3,67 | 3,13 | 16,67 % | 40,00 % |
| B07N86MCD2 | 2019–2020 | 4,29 | 3,52 | 14,29 % | 33,33 % |
| B08F6GPRH6 | 2020–2021 | 4,00 | 3,39 | 16,67 % | 34,78 % |

Ces résultats représentent des transitions entre périodes observées et ne prouvent pas, à eux seuls, une dégradation continue.

### 9.3 Détection des dégradations persistantes

Une analyse complémentaire a recherché les produits présentant au moins deux transitions annuelles consécutives de dégradation. Le notebook indique **5 produits distincts** répondant à ce critère : B00OQVZDJM, B075X8471B, B07KTYJ769, B07S764D9V et B08XPWDSWW.

Le produit B075X8471B présente deux transitions successives :

| Période | Note précédente | Note actuelle | Taux négatif précédent | Taux négatif actuel |
|---|---:|---:|---:|---:|
| 2017–2018 | 4,50 | 4,49 | 7,56 % | 8,11 % |
| 2018–2019 | 4,49 | 3,89 | 8,11 % | 22,22 % |

Cette évolution constitue un signal de dégradation sur plusieurs périodes observées.

### 9.4 Influence du volume d'avis

Les produits ont été répartis en trois catégories selon leur nombre total d'avis : faible (moins de 5), moyen (de 5 à 19) et élevé (au moins 20).

| Catégorie | Nombre de produits | Moyenne d'avis | Note moyenne | Taux négatif moyen |
|---|---:|---:|---:|---:|
| Faible | 56 995 | 1,30 | 4,22 | 12,98 % |
| Moyen | 2 229 | 7,78 | 4,30 | 11,83 % |
| Élevé | 205 | 42,20 | 4,33 | 11,76 % |

Les produits ayant un volume élevé d'avis présentent une note moyenne légèrement supérieure et un taux négatif moyen légèrement inférieur. Les indicateurs calculés sur un faible volume d'avis sont plus sensibles aux variations individuelles.

Les moyennes présentées donnent le même poids à chaque produit et ne sont pas pondérées par le nombre d'avis.

### 9.5 Influence des votes utiles

| Catégorie | Nombre d'avis | Note moyenne | Taux d'avis négatifs | Moyenne des votes utiles |
|---|---:|---:|---:|---:|
| Aucun vote utile | 74 397 | 4,35 | 10,42 % | 0 |
| 1 à 5 votes | 21 240 | 3,98 | 18,23 % | 1,78 |
| Plus de 5 votes | 4 351 | 4,10 | 15,74 % | 27,97 |

Les avis ayant entre 1 et 5 votes utiles présentent le taux d'avis négatifs le plus élevé.

Les votes utiles peuvent aider à identifier les commentaires jugés pertinents par les utilisateurs. Cependant, ils ne constituent pas une preuve de l'exactitude des avis et ne démontrent pas de relation de causalité avec la satisfaction.

### 9.6 Conclusion métier

L'analyse spécialisée a permis de repérer des produits présentant des signes d'insatisfaction à partir de l'évolution de leurs notes moyennes et de leurs taux d'avis négatifs.

Les produits présentant une dégradation sur plusieurs périodes méritent une attention particulière. L'entreprise pourrait examiner les commentaires associés afin d'identifier les causes possibles de l'insatisfaction.

Le volume d'avis doit être pris en compte avant toute décision, car les indicateurs calculés sur un faible nombre d'observations peuvent varier fortement.

**Limites :** l'étude est limitée à un échantillon de 100 000 avis de la catégorie Electronics. Les périodes comparées ne sont pas disponibles pour tous les produits. Les associations entre votes utiles et notes ne démontrent pas de causalité.

---

# 6. Limites générales du projet

- L'étude utilise les 100 000 premiers avis du fichier source (échantillon non aléatoire) et non l'intégralité du dataset Amazon Reviews 2023.
- L'analyse porte uniquement sur la catégorie Electronics.
- Certains produits disposent de très peu d'avis (de nombreux produits n'en ont qu'un seul).
- Les périodes temporelles disponibles varient selon les produits, et le dernier mois (mars 2023) est incomplet.
- 1 544 avis ont une catégorie principale manquante (`NULL`) dans les métadonnées.
- Les seuils choisis (20 avis par produit, 20 avis par mois, 5 et 10 avis par période) influencent les résultats.
- Les votes utiles ne constituent pas une mesure objective de la qualité d'un commentaire.
- Les temps d'exécution dépendent des ressources de Google Colab et de l'état du cache.
- Les données ne permettent pas de conclure sur les causes réelles de l'insatisfaction.

# 7. Organisation du dépôt GitHub

```text
BigData_M2_Groupe03_AmazonReviews/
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
    ├── screenshots/
    └── logs/
```

Les fichiers de données brutes et préparées ne sont pas déposés sur GitHub. Les fichiers JSONL, Parquet et les données volumineuses sont conservés dans Google Colab.

# 8. Contributions individuelles

| Membre | Responsabilités | Commits | Contribution précise |
|---|---|---:|---|
| DJOUAHRA Madjda | Tasks 1–3 : chargement, qualité, filtrage et agrégations | … | Chargement et nettoyage des données, export Parquet, filtres et agrégations |
| NECHAF Nosseiba | Tasks 6–7 : visualisations et fonctions de fenêtre | … | Graphiques mensuels, classements, variation avec `lag()` et moyenne mobile |
| BACHIR Hafsa Lina | Tasks 4–5 : jointures et Spark SQL | … | Jointures avec les métadonnées, requêtes SQL et comparaison avec DataFrame |
| DEJJAZ Arwa | Tasks 8–9 : performances et analyse spécialisée | … | Tests de performance et analyse de la satisfaction client |

# 9. Installation et exécution

Installer les bibliothèques nécessaires :

```bash
pip install pyspark pandas matplotlib seaborn pyarrow
```

Lancer Jupyter Notebook :

```bash
jupyter notebook
```

Ouvrir le notebook :

```text
notebooks/Amazon_Reviews_Group2.ipynb
```

Les chemins des fichiers de données doivent être adaptés à l'environnement d'exécution. Les fichiers de données ne sont pas inclus dans le dépôt GitHub.

# 10. Conclusion générale

Ce projet a permis de mettre en pratique les principales fonctionnalités d'Apache Spark et de PySpark pour le traitement et l'analyse de données volumineuses.

Les neuf tâches ont couvert le chargement, le nettoyage, le filtrage, les agrégations, les jointures, Spark SQL, les visualisations, les fonctions de fenêtre, les expérimentations de performance et l'analyse spécialisée de la satisfaction client.

Les résultats montrent une satisfaction globalement élevée dans l'échantillon étudié, tout en révélant certains produits présentant des signes d'insatisfaction et des dégradations sur plusieurs périodes.

L'analyse du volume d'avis et des votes utiles souligne l'importance du contexte avant d'interpréter les indicateurs.

Ce travail constitue une démarche d'aide à la décision pour surveiller la satisfaction client et identifier les produits nécessitant une investigation complémentaire.
