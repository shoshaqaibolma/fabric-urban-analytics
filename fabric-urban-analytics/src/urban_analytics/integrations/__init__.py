"""External integrations that run *outside* Fabric (containers / VMs / CI):

* ``weather_sync`` - periodically copies the enriched weather mart into TimescaleDB (Grafana)
* ``dq_bot``       - Telegram bot that runs Great Expectations checks on demand and reports
Both read the lakehouse Delta tables directly from OneLake with :mod:`lake_reader`.
"""
