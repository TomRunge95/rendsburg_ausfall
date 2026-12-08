# DB Fahrplan Alert 🚆⚠️

![R](https://img.shields.io/badge/R-4.0+-blue.svg)

Dieses R-Skript überwacht den Fahrplan der Deutschen Bahn für einen bestimmten Bahnhof und sendet Telegram-Benachrichtigungen bei **Verspätungen ≥ 15 Minuten** oder **Zugausfällen**.

---

## Features

- ✅ Abruf von geplanten Fahrplänen via DB-Plan API
- ✅ Abruf von Echtzeit-Änderungen via FCHG API
- ✅ Berechnung von Verspätungen und Erkennung von Zugausfällen
- ✅ Benachrichtigung per Telegram
- ✅ Keine Wiederholung bereits gemeldeter unveränderter Meldungen
- ✅ Meldet nur Züge, deren relevante Abfahrts- oder Ankunftszeit noch nicht vorbei ist

---

## Benachrichtigungslogik

Das Skript speichert den zuletzt gemeldeten Status in `.cache/alert_state.rds`.
Eine Telegram-Nachricht wird nur gesendet, wenn eine Meldung neu ist oder sich relevant geändert hat, zum Beispiel:

- ein Zug fällt neu aus
- eine Verspätung überschreitet erstmals die 15-Minuten-Grenze
- die neue Abfahrts- oder Ankunftszeit ändert sich
- aus einer Verspätung wird ein Ausfall

Bereits abgefahrene oder angekommene Züge werden nicht mehr gemeldet. Bei Verspätungen zählt dafür die aktualisierte Echtzeit-Uhrzeit, falls die DB sie liefert.

Für GitHub Actions wird `.cache` im Workflow per `actions/cache` wiederhergestellt und nach jedem Lauf neu gespeichert.

---

## Voraussetzungen

- **R** ≥ 4.0
- R-Pakete installieren:

  ```r
  install.packages(c("dplyr", "lubridate", "httr", "xml2", "purrr", "stringr", "tibble"))
  ```

## Konfiguration und lokaler Start

Das Skript ist auf Rendsburg zugeschnitten. In `app.R` sind die EVA-Nummer
(`evaNo`), die DB-Client-ID (`client_id`) und die Bahnhofstexte hinterlegt.
Für eigene DB-Zugangsdaten muss `client_id` angepasst werden; für einen anderen
Bahnhof zusätzlich die EVA-Nummer und die Texte.

Die folgenden Umgebungsvariablen werden benötigt:

| Variable | Bedeutung |
| --- | --- |
| `DB_API` | API-Schlüssel für die DB-Timetables-Abfragen |
| `TELEGRAM_BOT` | Token des Telegram-Bots |
| `TELEGRAM_CHAT_ID` | ID des Zielchats |
| `ALERT_STATE_FILE` | Optionaler Pfad für den Meldungsstatus; Standard: `.cache/alert_state.rds` |

Die Zugangsdaten können lokal in einer `.Renviron` im Projektordner stehen.
Diese Datei ist in `.gitignore` ausgeschlossen und darf nicht eingecheckt werden.

```text
DB_API=YOUR_DB_API_KEY
TELEGRAM_BOT=YOUR_BOT_TOKEN
TELEGRAM_CHAT_ID=YOUR_CHAT_ID
```

Im Repository-Verzeichnis starten:

```bash
Rscript app.R
```

Ein Lauf prüft den Fahrplan der aktuellen und der beiden folgenden Stunden.
Bei neuen relevanten Meldungen sendet er Nachrichten an den konfigurierten
Telegram-Chat. Für regelmäßige Prüfungen muss das Skript wiederholt ausgeführt werden.

## GitHub Actions

Der Workflow `.github/workflows/r.yml` erwartet die Repository-Secrets
`DB_API`, `TELEGRAM_BOT` und `TELEGRAM_CHAT_ID`.
Er sieht Prüfungen von 08:07 bis 21:37 Uhr im Abstand von 30 Minuten sowie
um 22:07 Uhr vor, jeweils in `Europe/Berlin`. Ein zusätzlicher Zeitschritt
im Workflow berücksichtigt Sommer- und Winterzeit. Der Workflow lässt sich
auch manuell über `workflow_dispatch` starten.

## Grenzen

- Das Projekt ist ein persönliches Automatisierungsskript für Rendsburg.
- Der Meldungsstatus wird erst nach Bestätigung aller Nachrichten gespeichert.
  Bei einem teilweise fehlgeschlagenen Versand können bereits bestätigte
  Teilnachrichten beim nächsten Lauf erneut gesendet werden.

## Tests

Der Test prüft erfolgreiche und fehlgeschlagene Telegram-Antworten sowie die
Speicherung des Versandstatus, ohne echte Nachrichten zu senden:

```bash
Rscript tests/test_delivery.R
```
