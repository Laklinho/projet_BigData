# Registre des traitements

Document pédagogique : les déclarants sont fictifs. Il montre ce qu'un responsable de traitement
devrait remplir (RGPD, article 30, et loi marocaine 09-08).

| Rubrique | Contenu |
|---|---|
| Traitement | Déclaration d'incidents routiers par des usagers |
| Finalité | Localiser les incidents et en tenir compte dans la prévision du trafic |
| Base légale proposée | Mission d'intérêt public (RGPD, article 6.1.e), à confirmer par le responsable |
| Personnes concernées | Usagers qui déclarent un incident |
| Données | Nom, numéro de téléphone |
| Destinataires | Application métier seulement. Les tableaux de bord n'y ont pas accès |
| Conservation | 90 jours, puis effacement automatique |
| Transfert hors du pays | Aucun. Open-Meteo reçoit seulement les coordonnées de la ville |

## Où se trouvent les données personnelles

| Endroit | Nom | Téléphone | Effacement |
|---|---|---|---|
| PostgreSQL (source) | en clair | en clair | 90 jours, par l'application (`simulateur.py`) |
| Kafka | absent | empreinte salée | 90 jours, rétention du topic |
| Bronze, Silver | absent | empreinte salée | 90 jours, `jobs/maintenance.py`, puis 7 jours de `VACUUM` |
| Quarantaine | absent | absent | 90 jours |
| Gold, Superset, Grafana | absent | absent | sans objet |

## Droits des personnes

- **Effacement :** `bash scripts/effacement.sh <numéro>`. La suppression passe par le CDC jusqu'à Silver.
- **Limite :** l'empreinte reste jusqu'à 90 jours dans Kafka et Bronze. Un hachage salé est un
  pseudonyme, pas une anonymisation : le sel doit rester secret.

## Mesures de sécurité

- Un rôle PostgreSQL par usage ; Superset et Grafana lisent la couche Gold avec un rôle en lecture seule.
- Secrets dans `.env`, exclu de Git ; ports ouverts sur la machine locale seulement.
- Reste à faire avant un usage réel : chiffrer et authentifier Kafka, protéger MLflow par mot de passe.
