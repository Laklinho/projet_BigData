#!/bin/bash
# Droit à l'effacement : supprime les déclarations liées à un numéro de téléphone.
# La suppression est capturée par Debezium puis appliquée à Silver par le flux.
# Usage : scripts/effacement.sh 0600123456
set -euo pipefail
[[ "${1:-}" =~ ^[0-9]{10}$ ]] || { echo "Usage : $0 0600123456"; exit 1; }
docker compose exec -T postgres psql -U postgres -d trafic \
  -c "DELETE FROM trafic.incidents WHERE declarant_telephone = '$1' RETURNING incident_id, type_incident, debut;"
