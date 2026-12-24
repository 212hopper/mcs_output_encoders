# MCS Output Encoders

Collects MCS devices, device groups, outputs, and MCM encoder outputs into the **TAG** SQL Server user database (`TAG.dbo`), login `tag_sql`. Do not use `master`. Do not use `sa`.

## Database

| Setting | Value |
| --- | --- |
| Host | `10.30.34.1,30001` (comma before port) |
| Database | `TAG` |
| Login | `tag_sql` |
| Password | `SQL_PASSWORD` env var (Portainer / local `.env`, not in git) |
| Encrypt | `Encrypt=yes;TrustServerCertificate=yes` |

Tables already live in `TAG.dbo`:

- `mcs_admin` — collector tokens
- `mcs_mcm_list` — MCM devices
- `mcs_device_groups` — device → group labels
- `mcs_output_list` — output labels
- `mcs_mcm_outputs` — encoder outputs per MCM

Named PKs and FKs are preserved. The process refuses system databases and login `sa`.

## Setup

### Docker Compose

1. Copy `.env.example` to `.env` and set passwords.
2. `docker-compose up -d`
3. `docker-compose logs -f mcs_output_encoders`

### Portainer

1. Create a stack from this Git repo.
2. Set environment variables (cut over from the old master dump):

| Variable | Example |
| --- | --- |
| `MCS_IP_PRIMARY` | MCS primary IP |
| `MCS_IP_SECONDARY` | MCS secondary IP |
| `MCS_PORT` | `443` |
| `MCS_USERNAME` | MCS user |
| `MCS_PASSWORD` | MCS password |
| `SQL_SERVER` | `10.30.34.1,30001` |
| `SQL_DATABASE` | `TAG` |
| `SQL_USERNAME` | `tag_sql` |
| `SQL_PASSWORD` | from secrets / `.env` |

Do **not** set `SQL_DATABASE=master`, `SQL_USERNAME=sa`, or the old host `10.145.148.30`.

## Network

The container needs to reach:

- MCS API (primary / secondary) on port 443
- TAG SQL Server at `10.30.34.1:30001`

## Troubleshooting

- Check logs: `docker logs mcs_output_encoders`
- Connection failures: confirm `SQL_SERVER`, `SQL_DATABASE=TAG`, `SQL_USERNAME=tag_sql`, and `SQL_PASSWORD`
- The script will exit if it lands in `master` or connects as `sa`
