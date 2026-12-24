"""Azure Blob journey through the official SDK. Called by ctl: azure_blob.py URL put|get|list|rm CONTAINER [NAME [TEXT]]"""

import sys

from azure.storage.blob import BlobServiceClient

url, action, container, *rest = sys.argv[1:]
# Azurite's published development key, not a secret.
KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
c = BlobServiceClient(f"{url}/devstoreaccount1", credential=KEY).get_container_client(
    container
)
if action == "put":
    if not c.exists():
        c.create_container()
    c.upload_blob(rest[0], rest[1].encode())
    print("uploaded", rest[0])
elif action == "get":
    print(c.download_blob(rest[0]).readall().decode())
elif action == "list":
    print([b.name for b in c.list_blobs()])
elif action == "rm":
    c.delete_container()
    print("deleted", container)
else:
    sys.exit(f"unknown action {action}")
