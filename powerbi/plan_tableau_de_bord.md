# Plan du tableau de bord Power BI


## Écran 1 : Vue Globale (Le Constat)

Objectif : Répondre instantanément à la question : "Où en sommes-nous par rapport à la parité réelle ?"  
Bandeau de KPIs (Haut) :  
Cartes : Total Declarations, Part_Voix_Femmes%, Ecart_Parite_Demographique.  
Note : Utilisez une mise en forme conditionnelle sur l'écart démographique (Rouge si < -5%, Vert si proche de 0).  
Visuel Central (Gauche) - Jauge de Parité :  
Graphique : Jauge (Gauge chart) basée sur Part_Voix_Femmes%.  
Cible : 51,7 % (Réalité de la population française).  
Visuel de Répartition (Droite) - TV vs Radio :  
Graphique : Barres groupées comparant le Taux_Expression_Femmes par type de média.  
Filtres (Slicers) : Année, Groupe de média (Public/Privé).  

## Écran 2 : Analyse Thématique & Visibilité (Le "Où" et "Qui")

Objectif : Identifier les bastions masculins et le "paradoxe de l'expertise".  
Analyse par Genre de Programme (Principal) :  
Graphique : Barres horizontales triées par Part_Voix_Femmes% selon les thématiques (Sport, Info, Fiction).  
Observation attendue : Une sous-représentation marquée dans le sport (souvent < 20%).  
Focus Visibilité Stratégique (Bas Gauche) :  
Graphique : Barres empilées comparant Taux_Expression_Femmes_PrimeTime vs Hors Prime.  
Indicateur associé : Affichez l' Indice_Visibilite_Prime en info-bulle (Tooltip).  
Analyse des Rôles (Bas Droite) :  
Graphique : Treemap ou Anneau montrant la répartition des femmes selon la "qualité" du rôle (Expertes, Journalistes, Invitées).  
Note : C'est ici que vous illustrez que les femmes sont plus présentes comme journalistes (47%) que comme expertes (20%).  

## Écran 3 : Dynamique & Évolution (Le "Vers où")

Objectif : Mesurer l'efficacité des politiques de parité dans le temps et identifier les progressions.  
Courbe de Tendance (Haut) :  
Graphique : Courbe (Line chart) montrant l'évolution de la Part_Voix_Femmes% sur les 5 dernières années, avec une ligne constante à 51,7% en référence.  
Comparaison des Croissances (Bas Gauche) :  
Graphique : Barres groupées comparant Evolution_Parole_Femmes% vs Évolution Hommes par chaîne.  
Leaderboard des Chaînes (Bas Droite) :  
Tableau : Liste des chaînes classées par Progression_Relative_Genre.  
Objectif : Mettre en avant les médias qui font un effort réel de rattrapage vers la parité.  
Filtre Temporel : Curseur (Slider) pour sélectionner la plage d'années.
