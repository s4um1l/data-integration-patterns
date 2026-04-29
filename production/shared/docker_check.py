"""Check if Docker is available and print a helpful error if not."""

import subprocess
import sys


def check_docker() -> bool:
    """Check if Docker and Docker Compose are available."""
    try:
        subprocess.run(
            ["docker", "info"],
            capture_output=True,
            check=True,
            timeout=10,
        )
    except (FileNotFoundError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        print("ERROR: Docker is not running or not installed.")
        print()
        print("This production demo requires Docker to run real infrastructure")
        print("(PostgreSQL, Kafka, Debezium, etc.).")
        print()
        print("Install Docker: https://docs.docker.com/get-docker/")
        print("Then: docker compose up -d")
        return False

    try:
        subprocess.run(
            ["docker", "compose", "version"],
            capture_output=True,
            check=True,
            timeout=10,
        )
    except (FileNotFoundError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        print("ERROR: Docker Compose V2 is required but not found.")
        print("Update Docker Desktop or install the compose plugin.")
        return False

    return True


if __name__ == "__main__":
    if check_docker():
        print("Docker is available.")
    else:
        sys.exit(1)
