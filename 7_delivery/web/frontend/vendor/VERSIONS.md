# Bibliothèques frontend vendorisées

Copies locales pour que le dashboard fonctionne sans CDN (démo hors
ligne). Seules les tuiles OpenStreetMap exigent encore internet ; sans
elles, les cercles des villes et le classement restent affichés.

| Fichier | Bibliothèque | Version | Licence |
|---|---|---|---|
| `react.production.min.js` | React | 18.3.1 | MIT (`LICENSE-react.txt`) |
| `react-dom.production.min.js` | ReactDOM | 18.3.1 | MIT (`LICENSE-react.txt`) |
| `babel.min.js` | Babel standalone | 7.26.4 | MIT (`LICENSE-babel.txt`) |
| `chart.umd.min.js` | Chart.js | 4.4.1 | MIT (`LICENSE-chartjs.md`) |
| `leaflet.js`, `leaflet.css`, `images/` | Leaflet | 1.9.4 | BSD-2-Clause (`LICENSE-leaflet.txt`) |

Servis par FastAPI sous `/static/vendor/...` (montage `StaticFiles`
existant dans `7_delivery/web/api.py`). Police : pile système, aucune
police distante.
