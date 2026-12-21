"""Create explicitly local, ignored Compose credentials without displaying them."""
from pathlib import Path
import secrets
import sys

root=Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / 'src'))
from orderflow.private_files import protect, write_private

target=root/'.env.docker'
if target.exists():
    protect(target)
    raise SystemExit('Existing .env.docker preserved.')
values={name:secrets.token_urlsafe(36) for name in ('POSTGRES_PASSWORD','APP_ROLE_PASSWORD','TRANSFORM_ROLE_PASSWORD','ODF_AUTH_SECRET')}
write_private(target, '\n'.join(k+'='+v for k,v in values.items())+'\n')
print('Created ignored local fixture credentials. Run: docker compose --env-file .env.docker up --build -d')

