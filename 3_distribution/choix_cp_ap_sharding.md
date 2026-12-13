# Choix CP/AP, writeConcern, sharding (notes d'organisation)

## Collections
| Collection | Niveau | writeConcern | Raison (a completer par l'equipe) |
|---|---|---|---|
| stations_meta | Important | majority | |
| alertes_log | Critique | majority | |
| payloads_bruts (option) | Faible | 1 | |

## Lectures
| Usage | Choix | readPreference |
|---|---|---|
| Affichage dashboard | AP | secondary / nearest |
| Verification d'une alerte | CP | primary |
| Statistiques mensuelles | AP | secondary |

## Panne du primaire (preuves a capturer)
- [ ] Avant : rs.status(), PRIMARY identifie, comptes des 3 membres
- [ ] Arret du primaire : election d'un nouveau PRIMARY
- [ ] Ecriture pendant la panne (writeConcern majority)
- [ ] Retour de l'ancien primaire en SECONDARY, comptes identiques

## Plan de sharding (sur papier)
- Collection visee : alertes_log
- Cle proposee : station_id (hashed)
- Requete ciblee (1 shard) : alertes d'une station donnee
- Requete diffusee (tous les shards) : alertes par ville et par mois
- Limite a declarer : 24 stations = peu de valeurs distinctes de cle ;
  pertinent seulement si le nombre de stations grandit fortement.
