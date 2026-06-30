# airflow-provider-yandex-realty

Apache Airflow provider for the Yandex Realty Partner API — collect call statistics from
Яндекс Недвижимость.

---

*Powered by [Claude Code](https://claude.ai/code)*

---

## Installation

```bash
pip install airflow-provider-yandex-realty
```

Requires Python 3.10+ and `apache-airflow>=2.9.1`.

## Connection

Create an Airflow connection of type **HTTP** (`conn_id = yandex_realty_default` by default).

- **Password** — the OAuth token, stored **without** the `OAuth ` prefix (the code adds it when
  building the `Authorization: OAuth {token}` header).
- **Extra** — partner key, agency id, and account(s).

### Multiple accounts

```json
{
  "x_authorization": "Vertis public-partner-...",
  "agency_id": "417938",
  "accounts": [
    {"client_id": "103575674"},
    {"client_id": "67890"}
  ]
}
```

### Single account

```json
{
  "x_authorization": "Vertis public-partner-...",
  "agency_id": "417938",
  "client_id": "103575674"
}
```

Use the `account_id` parameter on the operator to select which account to use
(in multi-account mode it equals the sanitized `client_id`).

## License

MIT
