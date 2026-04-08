"""
keyvault_utils.py
-----------------
Thin wrapper around Databricks secret scopes backed by Azure Key Vault.
Centralises all secret retrieval so no secret ever appears in code or config.

Usage:
    from lakehouse_utils import KeyVaultUtils
    kv = KeyVaultUtils(scope="kv-scope-dev")
    conn_str = kv.get_secret("adls-connection-string")
"""

from __future__ import annotations

from typing import Optional
from functools import lru_cache


class KeyVaultUtils:
    """
    Wrapper for Databricks secret scope access.
    The scope is created once per environment and backed by Azure Key Vault
    (Dev scope, UAT scope, Prod scope as per architecture).
    """

    def __init__(self, scope: str, dbutils=None):
        """
        Args:
            scope   : Databricks secret scope name (e.g. 'kv-scope-dev')
            dbutils : Databricks dbutils object. If None, auto-resolved via
                      IPython (works in notebooks and DLT pipelines).
        """
        self.scope = scope
        self._dbutils = dbutils or self._resolve_dbutils()

    # ------------------------------------------------------------------
    # Secret retrieval
    # ------------------------------------------------------------------

    def get_secret(self, key: str) -> str:
        """
        Retrieve a secret value by key from the configured scope.
        Raises KeyError if the secret does not exist.
        """
        try:
            return self._dbutils.secrets.get(scope=self.scope, key=key)
        except Exception as e:
            raise KeyError(
                f"Secret '{key}' not found in scope '{self.scope}'. "
                f"Ensure it exists in Azure Key Vault. Original error: {e}"
            )

    def get_secret_or_default(self, key: str, default: Optional[str] = None) -> Optional[str]:
        """Return a secret value or a default if not found (non-raising)."""
        try:
            return self.get_secret(key)
        except KeyError:
            return default

    def list_secrets(self) -> list[str]:
        """Return all secret key names in the configured scope."""
        return [m.key for m in self._dbutils.secrets.list(self.scope)]

    # ------------------------------------------------------------------
    # Common convenience accessors
    # ------------------------------------------------------------------

    @property
    def adls_account_key(self) -> str:
        """Retrieve the ADLS Gen2 storage account key."""
        return self.get_secret("adls-account-key")

    @property
    def adls_connection_string(self) -> str:
        """Retrieve the ADLS Gen2 connection string."""
        return self.get_secret("adls-connection-string")

    @property
    def service_principal_client_id(self) -> str:
        return self.get_secret("sp-client-id")

    @property
    def service_principal_client_secret(self) -> str:
        return self.get_secret("sp-client-secret")

    @property
    def service_principal_tenant_id(self) -> str:
        return self.get_secret("sp-tenant-id")

    def get_spark_adls_config(self, storage_account: str) -> dict:
        """
        Return the Spark config dict required to authenticate with ADLS Gen2
        via a service principal. Apply to SparkSession or cluster config.

        Example:
            spark_conf = kv.get_spark_adls_config("mystorageaccount")
            for k, v in spark_conf.items():
                spark.conf.set(k, v)
        """
        prefix = f"fs.azure.account"
        tenant = self.service_principal_tenant_id
        client_id = self.service_principal_client_id
        client_secret = self.service_principal_client_secret
        endpoint = f"https://login.microsoftonline.com/{tenant}/oauth2/token"

        return {
            f"{prefix}.auth.type.{storage_account}.dfs.core.windows.net": "OAuth",
            f"{prefix}.oauth.provider.type.{storage_account}.dfs.core.windows.net":
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
            f"{prefix}.oauth2.client.id.{storage_account}.dfs.core.windows.net": client_id,
            f"{prefix}.oauth2.client.secret.{storage_account}.dfs.core.windows.net": client_secret,
            f"{prefix}.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net": endpoint,
        }

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_dbutils():
        """Auto-resolve dbutils in Databricks notebook/job context."""
        try:
            import IPython
            return IPython.get_ipython().user_ns.get("dbutils")
        except Exception:
            raise RuntimeError(
                "dbutils could not be resolved automatically. "
                "Pass dbutils explicitly: KeyVaultUtils(scope=..., dbutils=dbutils)"
            )
