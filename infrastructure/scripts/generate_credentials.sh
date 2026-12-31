(
  umask 077
  set -e
  set -C

  {
    echo "ENGINE_PASSWORD=$(openssl rand -hex 24)"
    echo "SYNC_PASSWORD=$(openssl rand -hex 24)"
    echo "LIVE_PASSWORD=$(openssl rand -hex 24)"
    echo "MDSE_HTTP_PORT=8080"
  } > .env
)