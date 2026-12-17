"""Secret stores for the three clouds' vaults, reached with the platform's own identity (no stored credentials).

azure-kv://<vault-name>/<secret-name>[/<version>]
aws-sm://<region>/<secret-id>[#<json-key>]
gcp-sm://<project>/<secret>[/<version>]          (version defaults to latest)
"""
