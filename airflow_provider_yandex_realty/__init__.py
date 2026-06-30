try:
    from airflow_provider_yandex_realty._version import version as __version__
except ImportError:  # pragma: no cover - clean checkout without a build
    __version__ = "0.0.0"


def get_provider_info() -> dict:
    return {
        "package-name": "airflow-provider-yandex-realty",
        "name": "Yandex Realty",
        "description": "Airflow provider for Yandex Realty Partner API — collect call statistics",
        "versions": [__version__],
        "integrations": [
            {
                "integration-name": "Yandex Realty",
                "external-doc-url": "https://yandex.ru/dev/realty/",
                "tags": ["service"],
            },
        ],
        "operators": [
            {
                "integration-name": "Yandex Realty",
                "python-modules": ["airflow_provider_yandex_realty.operators.calls"],
            },
        ],
        "hooks": [
            {
                "integration-name": "Yandex Realty",
                "python-modules": ["airflow_provider_yandex_realty.hooks.yandex_realty"],
            },
        ],
    }
