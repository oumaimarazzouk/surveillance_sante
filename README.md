Systeme IoT de Surveillance de la Sante a Distance
Description du projet
Ce projet consiste a concevoir et developper un systeme IoT de surveillance de la sante a distance. Il permet de surveiller en temps reel les parametres vitaux des patients, de les analyser, de detecter des anomalies, de stocker les donnees et de les visualiser via un tableau de bord interactif.
Les donnees de sante sont generees par des capteurs simules, transmises via le protocole MQTT, analysees par des scripts Python, stockees dans une base de donnees SQLite et affichees sur un dashboard Node-RED.

Objectifs du projet
* Simuler des capteurs medicaux IoT 
* Collecter des donnees de sante en temps reel 
* Analyser les parametres vitaux des patients 
* Detecter des situations anormales et generer des alertes 
* Stocker les donnees pour une analyse historique 
* Visualiser les donnees via un tableau de bord Node-RED 
* Faciliter l’aide a la decision medicale 

Parametres de sante surveilles
* Frequence cardiaque (bpm) 
* Temperature corporelle (C) 
* Saturation en oxygene SpO2 (%) 
* Etat general du patient (normal, fievre, critique) 

Architecture generale du systeme
Capteurs simules (Python) → Transmission des donnees via MQTT (broker public) → Analyse et detection des anomalies (Python) → Stockage des donnees (SQLite) → Visualisation et supervision (Node-RED Dashboard)

Technologies utilisees
* Python 3 
* MQTT (broker public HiveMQ) 
* Node-RED 
* Node-RED Dashboard 
* SQLite 
* Git et GitHub 

Simulation des capteurs
Le fichier simulateur.py simule des capteurs de sante (approche equivalente a Tinkercad).
Fonctionnalites :
* Generation de valeurs pseudo-reelles a l’aide du module random 
* Simulation de plusieurs patients 
* Publication periodique des donnees sur des topics MQTT 
* Donnees generees :
    * Frequence cardiaque 
    * Temperature corporelle 
    * SpO2 
Aucun materiel reel n’est requis. Le simulateur reproduit le comportement logique de capteurs medicaux.

Analyse des donnees
Le fichier analyseur.py :
* S’abonne aux topics MQTT 
* Recoit les donnees des capteurs 
* Analyse les valeurs recues 
* Detecte les anomalies (valeurs hors seuils) 
* Determine l’etat du patient 
* Genere des alertes si necessaire 

Gestion de la base de donnees
Le fichier de gestion de la base de donnees permet :
* La creation automatique de la base SQLite 
* Le stockage des mesures de sante 
* Le stockage des alertes generees 
* L’analyse statistique par patient 
* L’export des donnees en format CSV 
Deux tables principales sont utilisees :
* measurements : mesures de sante 
* alerts : alertes detectees 
La base de donnees permet une analyse historique des donnees.

Visualisation avec Node-RED
Le tableau de bord Node-RED permet :
* L’affichage en temps reel des parametres vitaux 
* La visualisation par patient 
* L’affichage de l’etat du patient 
* Une interface claire et intuitive pour la supervision 
Node-RED joue le role de couche de presentation du systeme.

Structure du projet
surveillance_sante/
│
├── simulateur.py          # Simulation des capteurs IoT
├── analyseur.py           # Analyse des donnees MQTT
├── database_manager.py    # Gestion de la base SQLite
├── health_data.db         # Base de donnees SQLite
├── node_red_flows.json    # Flows Node-RED
├── README.md              # Documentation du projet
└── .gitignore             # Fichiers ignores par Git

Installation et execution
Prerequis
* Python 3 installe 
* Node-RED installe 
* Connexion Internet (pour le broker MQTT) 
Installation des dependances Python
pip install paho-mqtt
Execution du simulateur
python simulateur.py
Execution de l’analyseur
python analyseur.py
Acces au dashboard Node-RED
http://localhost:1880/ui

Broker MQTT utilise
* Broker public : broker.hivemq.com 
* Port : 1883 
* Topics utilises :
    * health/+/all 
    * health/alerts/# 

Stockage et export des donnees
* Les donnees sont stockees dans health_data.db 
* Export possible en CSV pour analyse externe 
* Analyse par patient sur une periode donnee 

Limites du projet
* Capteurs non reels (simulation logicielle) 
* Broker MQTT public (non securise) 
* Donnees non medicales (projet academique) 

Ameliorations possibles
* Integration de capteurs reels 
* Securisation MQTT (TLS, authentification) 
* Ajout de machine learning pour prediction 
* Application web ou mobile 
* Gestion des utilisateurs et roles 
* Hebergement cloud 

Auteur
Projet realise dans le cadre d’un projet universitaire en Internet des Objets (IoT).

Licence
Ce projet est a but educatif.
