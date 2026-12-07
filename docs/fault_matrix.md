| Fault | Pipeline | Result on the fault day | Handled by | Crashed | Bad data kept | Crashed next day | Bad model in production |
|---|---|---|---|---|---|---|---|
| Source outage | defended | caught in 14s | Retries with exponential backoff | no | no | no | no |
| Source outage | undefended | pipeline crashed | - | **yes** | no | no | no |
| Late data | defended | caught in 21s | Sensor waits for the file | no | no | no | no |
| Late data | undefended | pipeline crashed | - | **yes** | no | no | no |
| Missing data | defended | caught in 46s | Sensor timeout, day skipped, champion keeps serving | no | no | no | no |
| Missing data | undefended | pipeline crashed | - | **yes** | no | no | no |
| Schema change | defended | caught in 2s | Schema check, batch quarantined | no | no | no | no |
| Schema change | undefended | pipeline crashed | - | **yes** | **yes** | no | no |
| Corrupted values | defended | caught in 2s | Range and null checks, batch quarantined | no | no | no | no |
| Corrupted values | undefended | missed | - | no | **yes** | **yes** | no |
| Stuck sensor | defended | caught in 2s | Frozen-sensor check, batch quarantined | no | no | no | no |
| Stuck sensor | undefended | missed | - | no | **yes** | no | no |
| Timezone bug in labels | defended | caught in 2s | Label sanity check against the champion, batch quarantined | no | no | no | no |
| Timezone bug in labels | undefended | missed | - | no | **yes** | no | no |
| Training bug | defended | caught in 9s | Promotion gate rejects the challenger | no | no | no | no |
| Training bug | undefended | missed | - | no | no | no | **yes** |
| Bad deployment | defended | caught in 6s | Live monitoring compares with the last good model and rolls back | no | no | no | no |
| Bad deployment | undefended | missed | - | no | no | no | **yes** |
