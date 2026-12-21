# amazon-reviews-group-3
# Amazon Reviews Analytics — Group 3

## Projet Big Data avec PySpark

**Master 2 Informatique — Année universitaire 2026–2027**

| Information | Description |
|---|---|
| Groupe | G3,DJOUAHRA MADJDA , BACHIR HAFSA LINA, NECHAF NOSSIEBA , DEJJAZ ARWA | 
| Sujet | Amazon Reviews |
| Domaine | Customer Satisfaction Intelligence |
| Catégorie étudiée | Electronics |
| Environnement | Google Colab |
| Technologies | Python, Apache Spark, PySpark, Spark SQL, Pandas, Matplotlib |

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
- `Electronics.jsonl` : avis des clients.
- `meta_Electronics.jsonl` : métadonnées des produits.

Les données sont au format JSONL et contiennent notamment les identifiants des produits, les notes, les commentaires, les dates, les votes utiles et les informations descriptives des produits.

## 2.1 Périmètre de l'étude

| Indicateur | Résultat |
|---|---:|
| Catégorie | Electronics |
| Avis téléchargés initialement | 100 000 |
| Avis après nettoyage | 99 988 |
| Doublons supprimés | 12 |
| Produits distincts | 59 429 |
| Métadonnées récupérées | 59 429 |
| Première date d'avis | 2000-10-07 |
| Dernière date d'avis | 2023-03-18 |

Un échantillon de 100 000 avis a été extrait afin de disposer d'un périmètre adapté aux ressources de Google Colab et de réaliser les expérimentations de traitement distribué.

Les métadonnées ont été récupérées en parcourant le fichier source et en conservant les produits correspondant aux identifiants présents dans l'échantillon d'avis.

**Informations à compléter :** date exacte du téléchargement et taille des fichiers utilisés.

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
| Environnement | Google Colab |

# 4. Résumé exécutif

L'étude porte sur 99 988 avis clients de la catégorie Electronics, après suppression de 12 doublons exacts. La note moyenne globale est de 4,26/5 et la médiane est de 5. Les avis positifs représentent 80,56 % des observations, contre 12,31 % d'avis négatifs et 7,13 % d'avis neutres. Les données ont été enrichies avec 59 429 métadonnées produits, sans perte d'avis lors de la jointure INNER. Les analyses temporelles et les fonctions de fenêtre ont permis d'étudier les variations de satisfaction et de classer les produits. L'analyse spécialisée a identifié 68 périodes de dégradation selon les critères définis et cinq produits présentant au moins deux transitions annuelles consécutives de dégradation. Enfin, les expériences de performance ont permis de comparer plusieurs configurations et de mettre en évidence l'intérêt du format Parquet dans l'environnement utilisé.

---

# 5. Réalisation des tâches

## Task 1 — Chargement, exploration et qualité des données

Les données ont été téléchargées depuis le dataset Amazon Reviews 2023 et chargées avec PySpark à l'aide d'un schéma explicite.

Les opérations réalisées :

- Lecture du fichier JSONL.
- Définition du schéma des colonnes.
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
| Commentaires vides | 21 |
| Notes hors intervalle [1,5] | 0 |
| Valeurs incohérentes contrôlées | 0 |
| Identifiants manquants contrôlés | 0 |

Les 12 doublons exacts ont été supprimés avec `dropDuplicates()`.

Les 21 commentaires vides ont été conservés, car les notes associées restent exploitables pour l'analyse de satisfaction.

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
| Avis incomplets | 21 |

### Produits les plus commentés

| Produit | Nombre d'avis |
|---|---:|
| B075X8471B | 326 |
| B01K8B8YA8 | 295 |
| B07GZFM1ZM | 271 |
| B010BWYDYA | 214 |
| B07H65KP63 | 203 |

Le produit B075X8471B est le plus commenté dans l'échantillon, avec 326 avis.

**Conclusion :** les filtres permettent d'isoler différents groupes d'avis et d'identifier les produits qui concentrent le plus de commentaires.

## Task 3 — Agrégations multidimensionnelles

Les agrégations ont été réalisées avec les fonctions PySpark suivantes :

- `groupBy()`
- `agg()`
- `count()`
- `avg()`
- `sum()`
- `when()`
- `percentile_approx()`

Les indicateurs calculés comprennent :

- Le nombre d'avis par produit.
- La note moyenne.
- La médiane.
- Les quartiles Q1 et Q3.
- Le pourcentage d'avis positifs.
- Le pourcentage d'avis négatifs.
- Le pourcentage d'avis neutres.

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

### Produits les mieux évalués

Les produits sont également comparés en tenant compte d'un seuil minimal de 20 avis.

| Produit | Nombre d'avis | Note moyenne |
|---|---:|---:|
| B09Z3BM734 | 25 | 4,96 |
| B0BHZ1GDVT | 28 | 4,93 |
| B0B6QHB66K | 23 | 4,91 |
| B006GWO5WK | 43 | 4,84 |
| B0792K2BK6 | 31 | 4,84 |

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

| Indicateur | Résultat |
|---|---:|
| Identifiants produits distincts | 59 429 |
| Métadonnées récupérées | 59 429 |
| Clés dupliquées | 0 |
| Avis avant jointure | 99 988 |
| Avis après jointure INNER | 99 988 |
| Avis sans métadonnées | 0 |

Les métadonnées sélectionnées comprennent notamment :

- `product_title`
- `price`
- `average_rating`
- `rating_number`
- `main_category`

La jointure INNER n'a entraîné aucune perte d'avis. La jointure LEFT ANTI a permis de vérifier qu'aucun avis ne restait sans correspondance dans les métadonnées sélectionnées.

**Conclusion :** l'enrichissement a permis d'ajouter des informations descriptives sur les produits tout en conservant les 99 988 avis.

## Task 5 — Spark SQL

Une vue temporaire nommée `amazon_reviews` a été créée à partir du DataFrame enrichi.

Trois requêtes SQL ont été réalisées.

### Requête 1 — Produits les mieux notés

Cette requête utilise `GROUP BY`, `HAVING`, `ORDER BY` et `LIMIT` pour identifier les produits ayant au moins 20 avis et les meilleures notes moyennes.

### Requête 2 — Produits présentant les taux négatifs les plus élevés

Cette requête calcule le pourcentage d'avis négatifs par produit, en retenant les produits ayant au moins 20 avis.

### Requête 3 — Analyse par catégorie

Cette requête calcule le nombre d'avis, la note moyenne et les taux positifs et négatifs par catégorie.

### Vérification SQL / DataFrame

La première requête SQL a été comparée à son équivalent DataFrame.

**Résultat :** `Résultats identiques : True`.

Les deux approches produisent donc le même classement des produits.

**Conclusion :** Spark SQL permet d'exprimer les analyses métier avec une syntaxe déclarative et de vérifier la cohérence des résultats avec l'API DataFrame.

**Point à compléter :** la consigne du professeur demande également au moins une sous-requête ou une CTE. Une requête utilisant explicitement `WITH` ou une sous-requête doit encore être ajoutée pour satisfaire entièrement ce point.

## Task 6 — Analyse temporelle et visualisations

Les avis ont été regroupés par mois à partir de la colonne `review_date`.

Les indicateurs calculés sont :

- Le nombre d'avis par mois.
- La note moyenne mensuelle.
- Le taux d'avis négatifs mensuel.

### Résultats

| Indicateur | Résultat |
|---|---:|
| Nombre de mois analysés | 250 |
| Seuil minimal pour l'analyse filtrée | 20 avis par mois |
| Mois conservés après filtrage | 179 |

### Graphique 1 — Évolution mensuelle du nombre d'avis et de la note moyenne

Ce graphique permet d'observer l'évolution du volume des avis et de la satisfaction moyenne au cours du temps.

### Graphique 2 — Évolution mensuelle du taux d'avis négatifs

Le deuxième graphique conserve uniquement les mois ayant au moins 20 avis afin de limiter l'interprétation de taux calculés sur de très faibles volumes.

Les graphiques sont générés avec Matplotlib.

**Conclusion :** l'analyse temporelle permet d'étudier les variations de l'activité et de la satisfaction mensuelle. Le filtrage des mois améliore la prudence de l'interprétation.

## Task 7 — Fonctions de fenêtre (Window Functions)

Les fonctions de fenêtre permettent d'effectuer des calculs en conservant le détail des lignes.

Les fonctions utilisées comprennent :

- `rank()` : classement des produits.
- `lag()` : comparaison avec la période précédente.
- `avg()` avec `rowsBetween()` : calcul d'une moyenne mobile.
- `partitionBy()` : classement à l'intérieur de chaque catégorie.

### 7.1 Classement global des produits

Les produits ayant au moins 20 avis sont classés selon leur note moyenne.

| Rang | Produit | Nombre d'avis | Note moyenne |
|---:|---|---:|---:|
| 1 | B09Z3BM734 | 25 | 4,96 |
| 2 | B0BHZ1GDVT | 28 | 4,93 |
| 3 | B0B6QHB66K | 23 | 4,91 |
| 4 | B006GWO5WK | 43 | 4,84 |
| 4 | B0792K2BK6 | 31 | 4,84 |

### 7.2 Évolution mensuelle

La fonction `lag()` permet de comparer la note moyenne d'un mois avec celle de la période observée précédente.

Une colonne `variation` représente la différence entre les deux notes moyennes.

### 7.3 Moyenne mobile

Une moyenne mobile sur trois périodes observées a été calculée avec `rowsBetween(-2, 0)`.

Elle permet de lisser les variations des notes moyennes.

### 7.4 Classement par catégorie

Les produits sont classés par `main_category`, en conservant ceux qui possèdent au moins 20 avis.

**Conclusion :** les fonctions de fenêtre permettent d'effectuer des classements et des analyses temporelles sans réduire le DataFrame à une seule ligne par groupe.

## Task 8 — Étude expérimentale des performances

Les expériences ont été réalisées dans Google Colab avec PySpark 4.2.1, sur le même échantillon nettoyé de 99 988 avis.

### 8.1 Comparaison JSON et Parquet

Trois exécutions ont été réalisées pour chaque format.

| Format | Exécution 1 | Exécution 2 | Exécution 3 | Temps moyen |
|---|---:|---:|---:|---:|
| JSON | 4,02 s | 2,07 s | 1,42 s | 2,50 s |
| Parquet | 1,02 s | 0,35 s | 0,31 s | 0,56 s |

Les deux formats contiennent les mêmes 99 988 lignes.

Dans cette expérimentation, Parquet présente un temps moyen inférieur à JSON.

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

La méthode `explain("formatted")` a été utilisée pour analyser le plan physique.

Les opérateurs observés comprennent :

- `Scan JSON` : lecture des données.
- `Filter` : filtrage des lignes.
- `HashAggregate` : agrégation.
- `Exchange` : échange de données entre partitions (shuffle).
- `AdaptiveSparkPlan` : optimisation adaptative de Spark.

### 8.5 Comparaison des stratégies de jointure

Une première comparaison a donné :

| Stratégie annoncée | Nombre de lignes | Temps |
|---|---:|---:|
| Jointure classique | 99 988 | 4,54 s |
| Broadcast Join | 99 988 | 4,91 s |

L'inspection des deux plans physiques a cependant montré que Spark utilisait `BroadcastHashJoin` dans les deux cas.

Cette expérience ne permet donc pas de comparer réellement une jointure classique à une jointure Broadcast.

Une nouvelle mesure avec le Broadcast automatique désactivé pour la jointure classique est nécessaire pour valider cette comparaison.

### Limites de l'expérimentation

Les mesures peuvent varier selon les ressources disponibles, l'état du cache, les optimisations de Spark et l'environnement Google Colab.

Les résultats ne doivent pas être considérés comme universels.

**Conclusion :** les expériences montrent notamment l'intérêt de Parquet et du cache dans le contexte testé, mais certaines comparaisons doivent être complétées pour respecter entièrement le protocole expérimental demandé.

## Task 9 — Analyse spécialisée : Customer Satisfaction Intelligence

L'objectif est de repérer les produits dont la satisfaction se dégrade dans le temps et d'étudier l'influence du volume d'avis et des votes utiles sur la stabilité des indicateurs.

### 9.1 Évolution annuelle de la satisfaction par produit

Les avis ont été regroupés par produit et par année.

Les indicateurs calculés sont :

- Nombre d'avis.
- Note moyenne annuelle.
- Nombre d'avis négatifs.
- Taux d'avis négatifs.
- Total des votes utiles.
- Moyenne des votes utiles.

Un seuil minimal de 5 avis par produit et par année a été utilisé pour l'analyse exploratoire.

### 9.2 Détection des périodes de dégradation

La fonction `lag()` permet de comparer les indicateurs d'une période avec ceux de la période observée précédente.

Une période est considérée comme une dégradation lorsque :

- La note moyenne diminue.
- Le taux d'avis négatifs augmente.

Avec au moins 10 avis dans chacune des deux périodes comparées, 68 périodes de dégradation ont été détectées.

Exemples :

| Produit | Période | Note précédente | Note actuelle | Taux négatif précédent | Taux négatif actuel |
|---|---|---:|---:|---:|---:|
| B0043T7FXE | 2019–2020 | 4,45 | 3,45 | 9,09 % | 45,45 % |
| B08XNCHTCY | 2021–2022 | 4,54 | 3,36 | 7,14 % | 35,71 % |
| B0BS2TMK39 | 2019–2020 | 3,67 | 3,13 | 16,67 % | 40,00 % |
| B07N86MCD2 | 2019–2020 | 4,29 | 3,52 | 14,29 % | 33,33 % |
| B08F6GPRH6 | 2020–2021 | 4,00 | 3,39 | 16,67 % | 34,78 % |

Ces résultats représentent des transitions entre périodes observées et ne prouvent pas, à eux seuls, une dégradation continue.

### 9.3 Détection des dégradations persistantes

Une analyse complémentaire a recherché les produits présentant au moins deux transitions annuelles consécutives de dégradation.

Le résultat du notebook indique **5 produits distincts** répondant à ce critère.

Les produits concernés sont :

- B00OQVZDJM
- B075X8471B
- B07KTYJ769
- B07S764D9V
- B08XPWDSWW

Le produit B075X8471B présente notamment deux transitions successives :

| Période | Note précédente | Note actuelle | Taux négatif précédent | Taux négatif actuel |
|---|---:|---:|---:|---:|
| 2017–2018 | 4,50 | 4,49 | 7,56 % | 8,11 % |
| 2018–2019 | 4,49 | 3,89 | 8,11 % | 22,22 % |

Cette évolution constitue un signal de dégradation sur plusieurs périodes observées.

### 9.4 Influence du volume d'avis

Les produits ont été répartis en trois catégories selon leur nombre total d'avis :

- Faible : moins de 5 avis.
- Moyen : de 5 à 19 avis.
- Élevé : au moins 20 avis.

Résultats :

| Catégorie | Nombre de produits | Moyenne d'avis | Note moyenne | Taux négatif moyen |
|---|---:|---:|---:|---:|
| Faible | 56 995 | 1,30 | 4,22 | 12,98 % |
| Moyen | 2 229 | 7,78 | 4,30 | 11,83 % |
| Élevé | 205 | 42,20 | 4,33 | 11,76 % |

Les produits ayant un volume élevé d'avis présentent une note moyenne légèrement supérieure et un taux négatif moyen légèrement inférieur.

Les indicateurs calculés sur un faible volume d'avis sont plus sensibles aux variations individuelles.

Les moyennes présentées donnent le même poids à chaque produit et ne sont pas pondérées par le nombre d'avis.

### 9.5 Influence des votes utiles

Les avis ont été regroupés selon leur nombre de votes utiles.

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

Les votes utiles constituent un indicateur complémentaire pour identifier les avis qui attirent l'attention des autres utilisateurs.

Cette démarche peut aider une plateforme de commerce électronique à surveiller la satisfaction client, à détecter les produits nécessitant une investigation et à orienter ses actions d'amélioration.

**Limites :** l'étude est limitée à un échantillon de 100 000 avis de la catégorie Electronics. Les périodes comparées ne sont pas disponibles pour tous les produits. Les associations entre votes utiles et notes ne démontrent pas de causalité.

---

# 6. Limites générales du projet

Les principales limites sont les suivantes :

- L'étude utilise un échantillon de 100 000 avis et non l'intégralité du dataset Amazon Reviews 2023.
- L'analyse porte uniquement sur la catégorie Electronics.
- Certains produits disposent de très peu d'avis.
- Les périodes temporelles disponibles varient selon les produits.
- Les votes utiles ne constituent pas une mesure objective de la qualité d'un commentaire.
- Les temps d'exécution dépendent des ressources de Google Colab et de l'état du cache.
- Certaines comparaisons de performance nécessitent des expérimentations supplémentaires.

# 7. Organisation du dépôt GitHub

La structure prévue du dépôt est la suivante :

```text
amazon-reviews-group-3/
│
├── README.md
├── .gitignore
│
├── notebooks/
│   └── Amazon_Reviews_Group3.ipynb
│
├── src/
│   └── analysis.py
│
└── output/
    ├── figures/
    ├── screenshots/
    └── logs/
```

Les fichiers de données brutes et préparées ne doivent pas être déposés sur GitHub.

Les fichiers JSONL, Parquet et les données volumineuses sont conservés localement ou dans Google Colab.

# 8. Contributions individuelles

À compléter avec les noms et les contributions réelles des membres du groupe.

| Membre | Responsabilités |
|---|---|
| Membre A | Tasks 1–3 : chargement, qualité, filtrage et agrégations |
| Membre B | Tasks 4–5 : jointures et Spark SQL |
| Membre C | Tasks 6–7 : visualisations et fonctions de fenêtre |
| Membre D | Task 8 et contribution au Task 9 |

La répartition doit refléter le travail réellement effectué par chaque membre.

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
notebooks/Amazon_Reviews_Group3.ipynb
```

Les chemins des fichiers de données doivent être adaptés à l'environnement d'exécution.

Les fichiers de données ne sont pas inclus dans le dépôt GitHub.

# 10. Conclusion générale

Ce projet a permis de mettre en pratique les principales fonctionnalités d'Apache Spark et de PySpark pour le traitement et l'analyse de données volumineuses.

Les neuf tâches ont couvert le chargement, le nettoyage, le filtrage, les agrégations, les jointures, Spark SQL, les visualisations, les fonctions de fenêtre, les expérimentations de performance et l'analyse spécialisée de la satisfaction client.

Les résultats montrent une satisfaction globalement élevée dans l'échantillon étudié, tout en révélant certains produits présentant des signes d'insatisfaction et des dégradations sur plusieurs périodes.

L'analyse du volume d'avis et des votes utiles souligne l'importance du contexte avant d'interpréter les indicateurs.
## Visualisations

### Graphique 1 — Évolution mensuelle des avis
![Évolution des avis](output/figures/g1.png)

### Graphique 2 — Taux d'avis négatifs
![Taux d'avis négatifs](output/figures/g2.png)
Ce travail constitue une démarche d'aide à la décision pour surveiller la satisfaction client et identifier les produits nécessitant une investigation complémentaire.
